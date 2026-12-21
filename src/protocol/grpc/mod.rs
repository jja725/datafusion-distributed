mod channel_resolver;
mod errors;
mod flight_decoder;
mod generated;
mod metrics_proto;
mod observability;
mod spawn_select_all;
mod worker_client;
mod worker_service;

// TODO: this should not be exposed.
pub(crate) use channel_resolver::DEFAULT_CHANNEL_RESOLVER_PER_RUNTIME;
#[cfg(test)]
pub(crate) use spawn_select_all::spawn_select_all;

pub use channel_resolver::{BoxCloneSyncChannel, DefaultChannelResolver};
pub use generated::worker::worker_service_client::WorkerServiceClient;
pub use observability::{
    GetClusterWorkersRequest, GetClusterWorkersResponse, GetTaskProgressRequest,
    GetTaskProgressResponse, ObservabilityService, ObservabilityServiceClient,
    ObservabilityServiceImpl, ObservabilityServiceServer, PingRequest, PingResponse, TaskProgress,
    TaskStatus, WorkerMetrics,
};
pub use worker_client::create_worker_client;
