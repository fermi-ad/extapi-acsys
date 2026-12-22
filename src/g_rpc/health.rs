//! Common readiness check for gRPC endpoints without application-specific requests.

use rust_grpc_lib::tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus,
    health_client::HealthClient,
};

#[cfg(test)]
pub(super) mod tests;

pub(crate) async fn is_ready(host: &str) -> bool {
    let Ok(endpoint) = Endpoint::from_shared(host.to_owned()) else {
        return false;
    };
    let Ok(channel) = endpoint.connect().await else {
        return false;
    };
    channel_is_ready(channel).await
}

pub(super) async fn channel_is_ready(channel: Channel) -> bool {
    match HealthClient::new(channel)
        .check(HealthCheckRequest::default())
        .await
    {
        Ok(reply) => reply.into_inner().status == ServingStatus::Serving as i32,
        // An UNIMPLEMENTED reply proves HTTP/2 reachability even when the
        // server doesn't implement the standard gRPC health service.
        Err(status) => status.code() == Code::Unimplemented,
    }
}
