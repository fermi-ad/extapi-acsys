//! Common readiness check for gRPC endpoints without application-specific requests.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use http_body_util::BodyExt;
use rust_grpc_lib::{
    pool::get_channel,
    tonic::{Code, Status, body::Body, transport::Channel},
};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus,
    health_client::HealthClient,
};
use tower::ServiceExt;

#[cfg(test)]
pub(crate) mod tests;

pub(crate) async fn is_ready(host: &str) -> bool {
    let Ok(channel) = get_channel(host) else {
        return false;
    };
    channel_is_ready(channel).await
}

pub(super) async fn channel_is_ready(channel: Channel) -> bool {
    // Observe grpc-status before Tonic can infer an equivalent code from HTTP alone.
    let has_grpc_status = Arc::new(AtomicBool::new(false));
    let observed = has_grpc_status.clone();
    let service =
        channel.map_response(move |response: http::Response<Body>| {
            if response.headers().contains_key(Status::GRPC_STATUS) {
                observed.store(true, Ordering::Relaxed);
            }
            response.map(|body| {
                Body::new(body.map_frame(move |frame| {
                    if frame.trailers_ref().is_some_and(|trailers| {
                        trailers.contains_key(Status::GRPC_STATUS)
                    }) {
                        observed.store(true, Ordering::Relaxed);
                    }
                    frame
                }))
            })
        });
    match HealthClient::new(service)
        .check(HealthCheckRequest::default())
        .await
    {
        Ok(reply) => reply.into_inner().status == ServingStatus::Serving as i32,
        // An UNIMPLEMENTED reply proves HTTP/2 reachability even when the
        // server doesn't implement the standard gRPC health service.
        // Auth denials likewise prove reachability, not application health.
        Err(status) => {
            has_grpc_status.load(Ordering::Relaxed)
                && matches!(
                    status.code(),
                    Code::Unimplemented
                        | Code::Unauthenticated
                        | Code::PermissionDenied
                )
        }
    }
}
