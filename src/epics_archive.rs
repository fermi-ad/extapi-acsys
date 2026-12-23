//! Endpoint and device-independent readiness probe for EPICS archive retrieval.

use std::sync::LazyLock;

pub(crate) const RETRIEVAL_URL: &str =
    "http://archiver1.fnal.gov:17668/retrieval";

pub(crate) async fn is_ready() -> bool {
    static CLIENT: LazyLock<reqwest::Client> =
        LazyLock::new(reqwest::Client::new);
    ping(&CLIENT, RETRIEVAL_URL).await
}

async fn ping(client: &reqwest::Client, retrieval_url: &str) -> bool {
    let request = client.get(format!("{retrieval_url}/ping"));
    match request.send().await {
        Ok(response) if response.status().is_success() => response
            .text()
            .await
            .is_ok_and(|body| body.trim() == "Pong"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, http::StatusCode, routing::get};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn readiness_requires_the_retrieval_ping_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/retrieval/ping", get(|| async { "Pong\n" }))
            .route("/other/ping", get(|| async { "not the retrieval app" }))
            .route(
                "/down/ping",
                get(|| async { (StatusCode::SERVICE_UNAVAILABLE, "Pong") }),
            );
        let server =
            tokio::spawn(
                async move { axum::serve(listener, app).await.unwrap() },
            );
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(2))
            .build()
            .unwrap();

        assert!(ping(&client, &format!("{base}/retrieval")).await);
        assert!(!ping(&client, &format!("{base}/other")).await);
        assert!(!ping(&client, &format!("{base}/down")).await);
        server.abort();
    }
}
