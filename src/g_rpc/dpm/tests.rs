//! Readiness coverage for routing through the DPM pool.

use tokio::net::TcpListener;
use tonic_health::ServingStatus;

use super::*;
use crate::g_rpc::health::tests::grpc_stub;

#[tokio::test]
async fn pool_accepts_one_reachable_member_without_waiting_for_others() {
    let (reachable, _, reachable_server) = grpc_stub(false).await;
    let (not_serving, reporter, not_serving_server) = grpc_stub(true).await;
    reporter
        .set_service_status("", ServingStatus::NotServing)
        .await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hanging = format!("http://{}", silent.local_addr().unwrap());

    timeout(Duration::from_secs(2), async {
        assert!(pool_ready([hanging.as_str(), &not_serving, &reachable]).await);
        assert!(!pool_ready([not_serving.as_str()]).await);
    })
    .await
    .unwrap();
    reachable_server.abort();
    not_serving_server.abort();
}
