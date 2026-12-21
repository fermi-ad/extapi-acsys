//! Local gRPC fixtures and coverage for health status and transport fallback.

use std::time::Duration;

use futures_util::stream;
use rust_grpc_lib::tonic::{service::Routes, transport::Server};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

pub(in crate::g_rpc) async fn grpc_stub(
    health: bool,
) -> (String, HealthReporter, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    let (reporter, service) = health_reporter();
    let mut server = Server::builder();
    let router = if health {
        server.add_service(service)
    } else {
        server.add_routes(Routes::default())
    };
    let task = tokio::spawn(async move {
        router.serve_with_incoming(incoming).await.unwrap();
    });
    (url, reporter, task)
}

#[tokio::test]
async fn honors_the_reported_serving_status() {
    let (url, reporter, server) = grpc_stub(true).await;
    timeout(Duration::from_secs(2), async {
        assert!(super::is_ready(&url).await);
        reporter
            .set_service_status("", ServingStatus::NotServing)
            .await;
        assert!(!super::is_ready(&url).await);
    })
    .await
    .unwrap();
    server.abort();
}
