//! Probe route and monitor tests with injected checks and no network dependencies.

use std::{
    future::{pending, ready},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use axum::{body::Body, http::Request, response::Response};
use tower::ServiceExt;

use super::*;

async fn get(app: &Router, path: &str) -> Response {
    app.clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn routes_are_ready_after_initialization_without_requirements() {
    let app = router(Requirement::All, Vec::new());
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);
    let response = get(&app, "/readyz").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn any_upstream_is_unready_without_checks() {
    let app = router(Requirement::Any, Vec::new());
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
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
async fn readiness_requires_all_checks_and_recovers_after_failure() {
    let passing = Arc::new(AtomicBool::new(true));
    let checks = vec![
        Check::new("always-ready", |_| ready(true)),
        Check::new("toggle", {
            let passing = Arc::clone(&passing);
            move |_| ready(passing.load(Ordering::Relaxed))
        }),
    ];
    let (sender, mut receiver) = watch::channel(None);
    let app = probe_routes(Readiness::Checking(receiver.clone()));
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let monitor = tokio::spawn(monitor(
        Requirement::All,
        checks,
        sender,
        Duration::from_millis(20),
    ));

    wait_for(&mut receiver, true).await;
    assert_eq!(get(&app, "/readyz").await.status(), StatusCode::OK);
    passing.store(false, Ordering::Relaxed);
    wait_for(&mut receiver, false).await;
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);

    passing.store(true, Ordering::Relaxed);
    wait_for(&mut receiver, true).await;
    assert_eq!(get(&app, "/readyz").await.status(), StatusCode::OK);
    monitor.abort();
}

#[tokio::test]
async fn any_upstream_stays_ready_until_its_last_passing_check_fails() {
    let passing = Arc::new(AtomicBool::new(true));
    let checks = vec![
        Check::new("unavailable", |_| ready(false)),
        Check::new("toggle", {
            let passing = Arc::clone(&passing);
            move |_| ready(passing.load(Ordering::Relaxed))
        }),
    ];
    let (sender, mut receiver) = watch::channel(None);
    let app = probe_routes(Readiness::Checking(receiver.clone()));
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let monitor = tokio::spawn(monitor(
        Requirement::Any,
        checks,
        sender,
        Duration::from_millis(20),
    ));

    wait_for(&mut receiver, true).await;
    assert_eq!(get(&app, "/readyz").await.status(), StatusCode::OK);
    passing.store(false, Ordering::Relaxed);
    wait_for(&mut receiver, false).await;
    assert_eq!(
        get(&app, "/readyz").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(get(&app, "/healthz").await.status(), StatusCode::OK);
    monitor.abort();
}

#[tokio::test]
async fn monitor_reports_failure_for_a_check_that_never_completes() {
    let checks = vec![Check::new("hanging", |_| pending())];
    let (sender, mut receiver) = watch::channel(Some(Instant::now()));
    let monitor =
        tokio::spawn(monitor(Requirement::All, checks, sender, CHECK_INTERVAL));

    wait_for(&mut receiver, false).await;
    monitor.abort();
}
