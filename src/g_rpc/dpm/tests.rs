//! Readiness coverage for routing through the DPM pool.

use std::sync::atomic::Ordering;

use tokio::net::TcpListener;
use tonic_health::ServingStatus;

use super::*;
use crate::g_rpc::health::tests::grpc_stub;

fn probe(hosts: impl IntoIterator<Item = String>) -> ReadinessProbe {
    ReadinessProbe::from_endpoints(
        hosts
            .into_iter()
            .map(|host| Endpoint::from_shared(host).unwrap()),
    )
}

#[tokio::test]
async fn pool_accepts_one_reachable_member_without_waiting_for_others() {
    let reachable = grpc_stub(false).await;
    let not_serving = grpc_stub(true).await;
    not_serving
        .reporter
        .set_service_status("", ServingStatus::NotServing)
        .await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hanging = format!("http://{}", silent.local_addr().unwrap());

    let pool = probe([hanging, not_serving.url.clone(), reachable.url.clone()]);
    let unhealthy = probe([not_serving.url.clone()]);
    timeout(Duration::from_secs(2), async {
        assert!(pool.is_ready().await);
        assert!(!unhealthy.is_ready().await);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pool_reuses_the_connection_but_checks_status_again() {
    let stub = grpc_stub(true).await;
    let pool = probe([stub.url.clone()]);

    timeout(Duration::from_secs(2), async {
        assert!(pool.is_ready().await);
        stub.reporter
            .set_service_status("", ServingStatus::NotServing)
            .await;
        assert!(!pool.clone().is_ready().await);
    })
    .await
    .unwrap();
    assert_eq!(stub.connections.load(Ordering::Relaxed), 1);
}
