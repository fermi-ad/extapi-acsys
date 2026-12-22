//! Local gRPC fixtures and coverage for health status and transport fallback.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{StreamExt, stream};
use rust_grpc_lib::tonic::{service::Routes, transport::Server};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

pub(in crate::g_rpc) struct GrpcStub {
    pub url: String,
    pub reporter: HealthReporter,
    pub connections: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for GrpcStub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(in crate::g_rpc) async fn grpc_stub(health: bool) -> GrpcStub {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let incoming = stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    })
    .inspect(move |stream| {
        if stream.is_ok() {
            accepted.fetch_add(1, Ordering::Relaxed);
        }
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
    GrpcStub {
        url,
        reporter,
        connections,
        task,
    }
}

#[tokio::test]
async fn honors_the_reported_serving_status() {
    let stub = grpc_stub(true).await;
    timeout(Duration::from_secs(2), async {
        assert!(super::is_ready(&stub.url).await);
        stub.reporter
            .set_service_status("", ServingStatus::NotServing)
            .await;
        assert!(!super::is_ready(&stub.url).await);
    })
    .await
    .unwrap();
}
