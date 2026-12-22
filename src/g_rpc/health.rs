//! Common readiness check for gRPC endpoints without application-specific requests.

use rust_grpc_lib::{
    pool::get_channel,
    tonic::{Code, transport::Channel},
};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus,
    health_client::HealthClient,
};

#[cfg(test)]
pub(crate) mod tests;

pub(crate) async fn is_ready(host: &str) -> bool {
    let Ok(channel) = get_channel(host) else {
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
        // Auth denials likewise prove reachability, not application health.
        Err(status) => matches!(
            status.code(),
            Code::Unimplemented
                | Code::Unauthenticated
                | Code::PermissionDenied
        ),
    }
}
