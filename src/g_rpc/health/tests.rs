//! Local gRPC fixtures and coverage for health status and transport fallback.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::Body,
    http::{HeaderValue, StatusCode, header::CONTENT_TYPE},
};
use futures_util::{StreamExt, stream};
use http_body_util::BodyExt;
use rust_grpc_lib::{
    pool::get_channel,
    tonic::{
        Code, Request, Status,
        service::{InterceptorLayer, Routes},
        transport::Server,
    },
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

pub(crate) struct GrpcStub {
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

pub(crate) async fn grpc_stub(health: bool) -> GrpcStub {
    serve_stub(health, None).await
}

async fn serve_stub(health: bool, rejection: Option<Code>) -> GrpcStub {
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
    let mut server = Server::builder().layer(InterceptorLayer::new(
        move |request: Request<()>| match rejection {
            Some(code) => Err(Status::new(code, "stub rejection")),
            None => Ok(request),
        },
    ));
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
async fn honors_serving_status_and_reuses_the_request_pool_connection() {
    let stub = grpc_stub(true).await;
    timeout(Duration::from_secs(2), async {
        assert!(super::channel_is_ready(get_channel(&stub.url).unwrap()).await);
        assert!(super::is_ready(&stub.url).await);
        stub.reporter
            .set_service_status("", ServingStatus::NotServing)
            .await;
        assert!(!super::is_ready(&stub.url).await);
    })
    .await
    .unwrap();
    assert_eq!(stub.connections.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn explicit_fallback_statuses_count_as_reachable() {
    for (code, expected) in [
        (Code::Unimplemented, true),
        (Code::Unauthenticated, true),
        (Code::PermissionDenied, true),
        (Code::Unavailable, false),
    ] {
        let stub = serve_stub(true, Some(code)).await;
        let ready = timeout(Duration::from_secs(2), super::is_ready(&stub.url))
            .await
            .unwrap();
        assert_eq!(ready, expected, "health RPC returned {code:?}");
    }
}

#[tokio::test]
async fn empty_http2_errors_do_not_count_as_grpc_replies() {
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
    ] {
        let app = Router::new().fallback(move || async move { status });
        assert!(
            !probe_http2(app).await,
            "empty HTTP/2 {status} counted as ready"
        );
    }
}

#[tokio::test]
async fn grpc_status_in_http2_trailers_counts_as_reachable() {
    let app = Router::new().fallback(|| async {
        let trailers = [(Status::GRPC_STATUS, HeaderValue::from_static("12"))]
            .into_iter()
            .collect();
        let body = Body::empty().with_trailers(async { Some(Ok(trailers)) });
        ([(CONTENT_TYPE, "application/grpc")], Body::new(body))
    });
    assert!(probe_http2(app).await);
}

async fn probe_http2(app: Router) -> bool {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = axum_server::from_tcp(listener.into_std().unwrap()).unwrap();
    let task = tokio::spawn(server.serve(app.into_make_service()));
    let result = timeout(Duration::from_secs(2), super::is_ready(&url)).await;
    task.abort();
    result.unwrap()
}
