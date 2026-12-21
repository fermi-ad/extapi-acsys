//! Probe route and dependency checks using local test doubles.

use axum::{body::Body, http::Request, response::Response};
use futures_util::stream;
use rust_grpc_lib::tonic::{service::Routes, transport::Server};
use tokio::{net::TcpListener, task::JoinHandle};
use tonic_health::server::{HealthReporter, health_reporter};
use tower::ServiceExt;

use super::*;
use crate::config::{GrpcConfig, Upstream, get_test_config};

async fn get(app: &Router, path: &str) -> Response {
    app.clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn grpc_stub(health: bool) -> (String, HealthReporter, JoinHandle<()>) {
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
async fn routes_are_ready_after_initialization_without_requirements() {
    let app = router(Arc::new(get_test_config()));
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);
    let ready = get(&app, "/readyz").await;
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(ready.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn routes_fail_ready_when_results_are_stale_but_stay_live() {
    let (_sender, receiver) = watch::channel(Some(Instant::now() - MAX_AGE));
    let app = probe_routes(Readiness::Checking(receiver));
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);
}

async fn wait_for(
    receiver: &mut watch::Receiver<Option<Instant>>, ready: bool,
) {
    time::timeout(Duration::from_secs(5), async {
        loop {
            receiver.changed().await.unwrap();
            if receiver.borrow_and_update().is_some() == ready {
                break;
            }
        }
    })
    .await
    .expect("monitor did not report the expected result");
}

#[tokio::test]
async fn required_grpc_health_controls_readiness_and_can_recover() {
    let (host_addr, reporter, server) = grpc_stub(true).await;
    let mut config = get_test_config();
    config.devdb = Upstream::Enabled(GrpcConfig { host_addr });
    config.set_required_for_test("devdb");

    let (sender, mut receiver) = watch::channel(None);
    let app = probe_routes(Readiness::Checking(receiver.clone()));
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let monitor = tokio::spawn(monitor(
        Arc::new(config),
        sender,
        Duration::from_millis(20),
    ));

    wait_for(&mut receiver, true).await;
    assert_eq!(get(&app, "/readyz").await.status(), StatusCode::OK);
    reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    wait_for(&mut receiver, false).await;
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);

    reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    wait_for(&mut receiver, true).await;
    assert_eq!(get(&app, "/readyz").await.status(), StatusCode::OK);
    monitor.abort();
    server.abort();
}

#[tokio::test]
async fn pool_accepts_one_reachable_member_without_waiting_for_others() {
    let (reachable, _, reachable_server) = grpc_stub(false).await;
    let (not_serving, reporter, not_serving_server) = grpc_stub(true).await;
    reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hanging = format!("http://{}", silent.local_addr().unwrap());

    assert!(
        time::timeout(
            CHECK_TIMEOUT,
            dpm_ready([hanging.as_str(), &not_serving, &reachable])
        )
        .await
        .unwrap()
    );
    assert!(!dpm_ready([not_serving.as_str()]).await);
    reachable_server.abort();
    not_serving_server.abort();
}

#[tokio::test]
async fn monitor_reports_failure_for_an_upstream_that_never_replies() {
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = get_test_config();
    config.devdb = Upstream::Enabled(GrpcConfig {
        host_addr: format!("http://{}", silent.local_addr().unwrap()),
    });
    config.set_required_for_test("devdb");
    let (sender, mut receiver) = watch::channel(Some(Instant::now()));
    let monitor =
        tokio::spawn(monitor(Arc::new(config), sender, CHECK_INTERVAL));

    wait_for(&mut receiver, false).await;
    monitor.abort();
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_check_requires_the_configured_topic() {
    use rdkafka::mocking::MockCluster;

    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("alarms", 1, 1).unwrap();
    let mut config = crate::config::KafkaConfig {
        host_addr: cluster.bootstrap_servers(),
        topic: "alarms".into(),
    };
    assert!(kafka_ready(&config));
    config.topic = "not-created".into();
    assert!(!kafka_ready(&config));
}
