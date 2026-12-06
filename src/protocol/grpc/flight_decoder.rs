//! Admission and ownership for decoded Flight buffers.
//!
//! Arrow's Flight stream does not expose a before-decode memory hook or its
//! retained dictionaries. Keep that small amount of stream state here and use
//! Arrow's IPC readers for all schema, array and dictionary semantics. The
//! encoded queue and decoded backing have separate reservations: retaining a
//! result must not prevent the multiplexed reader from making progress.

use std::io::Read;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_flight::FlightData;
use arrow_flight::error::FlightError;
use arrow_ipc::{CompressionType, MessageHeader};
use bytes::Bytes;
use datafusion::arrow::array::{ArrayData, ArrayRef, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DataFusionError, HashMap, HashSet, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};

use super::errors::map_flight_to_datafusion_error;

pub(super) struct FlightDecoder {
    schema: Option<SchemaRef>,
    // Arrow IPC's dictionary readers require this exact standard-library type.
    #[allow(clippy::disallowed_types)]
    dictionaries: std::collections::HashMap<i64, ArrayRef>,
    pool: Arc<dyn MemoryPool>,
}

impl FlightDecoder {
    pub(super) fn new(pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            schema: None,
            dictionaries: Default::default(),
            pool,
        }
    }

    pub(super) fn decode(&mut self, data: FlightData) -> Result<Option<RecordBatch>> {
        let message = arrow_ipc::root_as_message(&data.data_header)
            .map_err(|error| invalid(format!("invalid message: {error}")))?;
        match message.header_type() {
            MessageHeader::NONE => Ok(None),
            MessageHeader::Schema => {
                if self.schema.is_some() {
                    return Err(invalid("multiple schemas in one Flight partition"));
                }
                self.schema = Some(Arc::new(Schema::try_from(&data)?));
                Ok(None)
            }
            MessageHeader::RecordBatch | MessageHeader::DictionaryBatch => {
                let schema = self
                    .schema
                    .as_ref()
                    .ok_or_else(|| invalid("data received before schema"))?;
                let dictionary = message.header_as_dictionary_batch();
                let batch = if let Some(dictionary) = dictionary {
                    dictionary
                        .data()
                        .ok_or_else(|| invalid("missing dictionary data"))?
                } else {
                    message
                        .header_as_record_batch()
                        .ok_or_else(|| invalid("missing record batch"))?
                };
                let mut allowance = decode_allowance(&batch, &data.data_body)?;
                // Delta dictionaries concatenate the old and new values. Reserve
                // room for that allocation before Arrow performs the concat.
                if let Some(dictionary) = dictionary.filter(|dictionary| dictionary.isDelta()) {
                    let old = self
                        .dictionaries
                        .get(&dictionary.id())
                        .ok_or_else(|| invalid("delta dictionary has no previous values"))?;
                    allowance = add(allowance, twice(old.get_array_memory_size())?)?;
                }
                let memory = MemoryConsumer::new("WorkerFlightDecode").register(&self.pool);
                memory.try_grow(allowance)?;
                validate_compressed_buffers(&batch, &data.data_body)?;

                // Existing dictionary backing already owns its reservation. Do
                // not recharge it merely because another result references it.
                let mut borrowed = HashSet::new();
                for values in self.dictionaries.values() {
                    visit_buffers(&values.to_data(), &mut |buffer| {
                        borrowed.insert(buffer.data_ptr().as_ptr() as usize);
                    });
                }
                let body = Buffer::from(data.data_body);
                if let Some(dictionary) = dictionary {
                    arrow_ipc::reader::read_dictionary(
                        &body,
                        dictionary,
                        schema,
                        &mut self.dictionaries,
                        &message.version(),
                    )?;
                    let values = self
                        .dictionaries
                        .get(&dictionary.id())
                        .ok_or_else(|| invalid("dictionary decoder produced no values"))?;
                    let data = values.to_data();
                    let reservation =
                        retained_reservation(std::slice::from_ref(&data), &borrowed, memory)?;
                    let values = make_array(retain(data, &reservation, &borrowed)?);
                    self.dictionaries.insert(dictionary.id(), values);
                    Ok(None)
                } else {
                    let batch = arrow_ipc::reader::read_record_batch(
                        &body,
                        batch,
                        Arc::clone(schema),
                        &self.dictionaries,
                        None,
                        &message.version(),
                    )?;
                    let arrays: Vec<_> = batch
                        .columns()
                        .iter()
                        .map(|array| array.to_data())
                        .collect();
                    let reservation = retained_reservation(&arrays, &borrowed, memory)?;
                    let columns = arrays
                        .into_iter()
                        .map(|data| retain(data, &reservation, &borrowed).map(make_array))
                        .collect::<Result<Vec<_>>>()?;
                    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                    Ok(Some(RecordBatch::try_new_with_options(
                        batch.schema(),
                        columns,
                        &options,
                    )?))
                }
            }
            other => Err(invalid(format!("unexpected message type {other:?}"))),
        }
    }
}

fn invalid(message: impl std::fmt::Display) -> DataFusionError {
    map_flight_to_datafusion_error(FlightError::protocol(format!(
        "Invalid Flight IPC: {message}"
    )))
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| invalid("decode size overflow"))
}

fn twice(bytes: usize) -> Result<usize> {
    add(bytes, bytes)
}

fn aligned(bytes: usize) -> Result<usize> {
    Ok(add(bytes, 63)? & !63)
}

fn ipc_buffer<'a>(buffer: &arrow_ipc::Buffer, body: &'a [u8]) -> Result<&'a [u8]> {
    let start = usize::try_from(buffer.offset()).map_err(|_| invalid("negative buffer offset"))?;
    let length = usize::try_from(buffer.length()).map_err(|_| invalid("negative buffer length"))?;
    body.get(start..add(start, length)?)
        .ok_or_else(|| invalid("buffer range exceeds body"))
}

fn decoded_length(bytes: &[u8]) -> Result<Option<usize>> {
    let prefix = bytes
        .get(..8)
        .ok_or_else(|| invalid("short compression length prefix"))?;
    let size = i64::from_le_bytes(prefix.try_into().unwrap());
    match size {
        -1 => Ok(None),
        0.. => usize::try_from(size)
            .map(Some)
            .map_err(|_| invalid("decoded size overflow")),
        _ => Err(invalid("negative decoded length")),
    }
}

/// Admit the wire backing plus every potentially copied/decompressed buffer.
/// Compressed values can need both the decompressed Vec and an aligned copy.
/// Metadata gets a bounded per-node/per-buffer working allowance. This is not
/// a claim to account for every codec, transport or allocator allocation.
fn decode_allowance(batch: &arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<usize> {
    if batch.length() < 0 {
        return Err(invalid("negative record count"));
    }
    let buffers = batch.buffers().ok_or_else(|| invalid("missing buffers"))?;
    let nodes = batch
        .nodes()
        .ok_or_else(|| invalid("missing field nodes"))?;
    let mut total = body.len();
    for node in nodes {
        if node.length() < 0 || node.null_count() < 0 || node.null_count() > node.length() {
            return Err(invalid("invalid field node lengths"));
        }
        total = add(total, 512)?;
    }
    if let Some(compression) = batch.compression()
        && (compression.method() != arrow_ipc::BodyCompressionMethod::BUFFER
            || !matches!(
                compression.codec(),
                CompressionType::LZ4_FRAME | CompressionType::ZSTD
            ))
    {
        return Err(invalid("unsupported body compression"));
    }
    for buffer in buffers {
        let bytes = ipc_buffer(buffer, body)?;
        let extra = if bytes.is_empty() {
            0
        } else if batch.compression().is_some() {
            match decoded_length(bytes)? {
                Some(length) => twice(aligned(length)?)?,
                None => aligned(bytes.len() - 8)?,
            }
        } else {
            aligned(bytes.len())?
        };
        total = add(add(total, extra)?, 256)?;
    }
    if let Some(counts) = batch.variadicBufferCounts() {
        for count in counts {
            if count < 0 {
                return Err(invalid("negative variadic buffer count"));
            }
            total = add(total, 16)?;
        }
    }
    Ok(total)
}

/// Arrow 58's LZ4 reader grows a Vec until EOF before checking its declared
/// length. Validate the expansion through a bounded streaming reader first,
/// so a forged small prefix cannot make that later allocation unbounded.
/// Zstd's bulk API already takes the declared size as its output capacity.
fn validate_compressed_buffers(batch: &arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<()> {
    if batch
        .compression()
        .is_none_or(|value| value.codec() != CompressionType::LZ4_FRAME)
    {
        return Ok(());
    }
    for buffer in batch.buffers().ok_or_else(|| invalid("missing buffers"))? {
        let bytes = ipc_buffer(buffer, body)?;
        if bytes.is_empty() {
            continue;
        }
        if let Some(expected) = decoded_length(bytes)? {
            if expected == 0 {
                continue;
            }
            let limit =
                u64::try_from(add(expected, 1)?).map_err(|_| invalid("LZ4 size overflow"))?;
            let mut reader = lz4_flex::frame::FrameDecoder::new(&bytes[8..]).take(limit);
            let actual = std::io::copy(&mut reader, &mut std::io::sink())
                .map_err(|error| invalid(format!("invalid LZ4 data: {error}")))?;
            if actual != expected as u64 {
                return Err(invalid("LZ4 expansion differs from its declared length"));
            }
        }
    }
    Ok(())
}

fn visit_buffers(data: &ArrayData, visit: &mut impl FnMut(&Buffer)) {
    for buffer in data.buffers() {
        visit(buffer);
    }
    if let Some(nulls) = data.nulls() {
        visit(nulls.buffer());
    }
    for child in data.child_data() {
        visit_buffers(child, visit);
    }
}

fn retained_reservation(
    arrays: &[ArrayData],
    borrowed: &HashSet<usize>,
    memory: MemoryReservation,
) -> Result<Arc<MemoryReservation>> {
    let mut allocations = HashMap::new();
    for data in arrays {
        visit_buffers(data, &mut |buffer| {
            let address = buffer.data_ptr().as_ptr() as usize;
            if !borrowed.contains(&address) {
                allocations
                    .entry(address)
                    .and_modify(|size: &mut usize| {
                        *size = (*size).max(buffer.capacity());
                    })
                    .or_insert(buffer.capacity());
            }
        });
    }
    let bytes = allocations
        .values()
        .try_fold(0, |sum, &bytes| add(sum, bytes))?;
    if bytes > memory.size() {
        return Err(invalid("decoded backing exceeds its admitted allowance"));
    }
    Ok(Arc::new(memory.split(bytes)))
}

struct ChargedBuffer {
    buffer: Buffer,
    _memory: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for ChargedBuffer {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

fn retain(
    data: ArrayData,
    memory: &Arc<MemoryReservation>,
    borrowed: &HashSet<usize>,
) -> Result<ArrayData> {
    let wrap = |buffer: Buffer| {
        // An empty slice can still retain a nonempty backing allocation.
        if buffer.capacity() == 0 || borrowed.contains(&(buffer.data_ptr().as_ptr() as usize)) {
            return buffer;
        }
        let bytes = Bytes::from_owner(ChargedBuffer {
            buffer,
            _memory: Arc::clone(memory),
        });
        // SAFETY: this owner retains the original initialized buffer, its
        // pointer and alignment. Every Arrow clone/slice retains that owner.
        unsafe {
            Buffer::from_custom_allocation(
                NonNull::new(bytes.as_ptr().cast_mut()).expect("Arrow buffers are non-null"),
                bytes.len(),
                Arc::new(bytes),
            )
        }
    };
    let buffers = data.buffers().iter().cloned().map(wrap).collect();
    let nulls = data.nulls().map(|nulls| {
        NullBuffer::new(BooleanBuffer::new(
            wrap(nulls.buffer().clone()),
            nulls.offset(),
            nulls.len(),
        ))
    });
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(|child| retain(child, memory, borrowed))
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .buffers(buffers)
        .nulls(nulls)
        .child_data(children)
        .build()?)
}
