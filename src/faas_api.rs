//! Readiness for the HTTP upstream that backs the gateway's FaaS route.

use std::{collections::HashMap, sync::LazyLock};

pub(crate) const SYSTEMS_URL: &str =
    "https://ad-services.fnal.gov/faas/systems";

pub(crate) async fn is_ready() -> bool {
    static CLIENT: LazyLock<reqwest::Client> =
        LazyLock::new(reqwest::Client::new);
    systems_ready(&CLIENT, SYSTEMS_URL).await
}

async fn systems_ready(client: &reqwest::Client, url: &str) -> bool {
    match client.get(url).send().await {
        Ok(response) if response.status().is_success() => {
            response.json::<HashMap<String, String>>().await.is_ok()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use axum::{Json, Router, http::StatusCode, routing::get};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn readiness_requires_a_successful_systems_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route(
                "/valid",
                get(|| async { Json(HashMap::<String, String>::new()) }),
            )
            .route("/invalid", get(|| async { "not a systems response" }))
            .route(
                "/unavailable",
                get(|| async { (StatusCode::SERVICE_UNAVAILABLE, "{}") }),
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

        assert!(systems_ready(&client, &format!("{base}/valid")).await);
        assert!(!systems_ready(&client, &format!("{base}/invalid")).await);
        assert!(!systems_ready(&client, &format!("{base}/unavailable")).await);
        server.abort();
    }
}
