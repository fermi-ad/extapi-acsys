use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use rust_grpc_lib::tonic::{Request as RpcRequest, Response};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Mutex, oneshot},
    time::timeout,
};
use tower::ServiceExt;

use crate::graphql::{PARAMETER_PAGE_ENDPOINT, create_parameter_page_router};

use super::{
    GrpcParameterPageStore, Status,
    proto::{
        CreatePageRequest, DeletePageRequest, DeletePageResponse,
        GetPageRequest, ListPagesRequest, ListPagesResponse, Page, PageSummary,
        UpdatePageRequest,
        parameter_page_service_server::{
            ParameterPageService, ParameterPageServiceServer,
        },
    },
};

const CALLER: &str = "caller-token";
const GATEWAY: &str = "gateway-token";
const ID: &str = "sample-page";
const REVISION: &str = "initial-revision";

#[derive(Default)]
struct TestUpstream {
    page: Mutex<Option<Page>>,
}

fn check_token<T>(request: &RpcRequest<T>, token: &str) {
    assert_eq!(
        request
            .metadata()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap(),
        format!("Bearer {token}")
    );
}

#[rust_grpc_lib::async_trait]
impl ParameterPageService for TestUpstream {
    async fn list_pages(
        &self, request: RpcRequest<ListPagesRequest>,
    ) -> Result<Response<ListPagesResponse>, Status> {
        check_token(&request, GATEWAY);
        let page = self.page.lock().await;
        let pages = page
            .iter()
            .map(|page| PageSummary {
                id: page.id.clone(),
                title: page.content.as_ref().unwrap().title.clone(),
            })
            .collect();
        Ok(Response::new(ListPagesResponse { pages }))
    }

    async fn get_page(
        &self, request: RpcRequest<GetPageRequest>,
    ) -> Result<Response<Page>, Status> {
        check_token(&request, GATEWAY);
        let id = request.into_inner().id;
        self.page
            .lock()
            .await
            .as_ref()
            .filter(|page| page.id == id)
            .cloned()
            .map(Response::new)
            .ok_or_else(|| Status::not_found("no such ID"))
    }

    async fn create_page(
        &self, request: RpcRequest<CreatePageRequest>,
    ) -> Result<Response<Page>, Status> {
        check_token(&request, CALLER);
        let page = Page {
            id: ID.into(),
            revision: REVISION.into(),
            content: request.into_inner().content,
        };
        *self.page.lock().await = Some(page.clone());
        Ok(Response::new(page))
    }

    async fn update_page(
        &self, request: RpcRequest<UpdatePageRequest>,
    ) -> Result<Response<Page>, Status> {
        check_token(&request, CALLER);
        let request = request.into_inner();
        assert_eq!(request.id, ID);
        assert_eq!(request.expected_revision, "stale");
        assert_eq!(request.content.unwrap().title, "Replacement");
        Err(Status::aborted("revision changed"))
    }

    async fn delete_page(
        &self, request: RpcRequest<DeletePageRequest>,
    ) -> Result<Response<DeletePageResponse>, Status> {
        check_token(&request, CALLER);
        let request = request.into_inner();
        assert_eq!(request.id, ID);
        assert_eq!(request.expected_revision, REVISION);
        *self.page.lock().await = None;
        Ok(Response::new(DeletePageResponse { id: request.id }))
    }
}

async fn post(
    router: &Router, query: &str, variables: Value, token: Option<&str>,
) -> Value {
    let mut request = Request::post(PARAMETER_PAGE_ENDPOINT)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        request =
            request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = router
        .clone()
        .oneshot(
            request
                .body(Body::from(
                    json!({
                        "query": query, "variables": variables,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_gateways_read_and_write_through_the_same_grpc_service() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming =
        futures_util::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
    let (stop, stopped) = oneshot::channel();
    let server = rust_grpc_lib::tonic::transport::Server::builder()
        .add_service(ParameterPageServiceServer::new(TestUpstream::default()))
        .serve_with_incoming_shutdown(incoming, async {
            let _ = stopped.await;
        });

    let workload_file = std::env::temp_dir()
        .join(format!("page-gateway-test-{}", uuid::Uuid::new_v4()));
    std::fs::write(&workload_file, GATEWAY).unwrap();
    let client = async {
        let gateway = || {
            create_parameter_page_router(Arc::new(GrpcParameterPageStore {
                endpoint: Some(format!("http://{addr}")),
                gateway_token: Some(
                    rust_grpc_lib::auth::FileTokenProvider::new(&workload_file),
                ),
            }))
        };
        let writer = gateway();
        let reader = gateway();
        let input = |title| {
            json!({
                "title": title,
                "subSystems": [{ "title": "Diagnostics", "tabs": [{
                    "title": "Readings", "subPages": [{ "title": "", "entries": [
                        { "comment": { "text": "Read-only test page" } },
                        { "parameter": { "drf": "S:EXAMPLE", "label": "P", "isAcnet": false, "proportion": -0.25 } }
                    ] }]
                }]}]
            })
        };
        let created = post(
            &writer,
            r#"mutation($input: ParameterPageInput!) {
            createParameterPage(input: $input) { id revision }
        }"#,
            json!({"input": input("Original")}),
            Some(CALLER),
        )
        .await;
        assert_eq!(
            created["data"]["createParameterPage"],
            json!({"id": ID, "revision": REVISION})
        );

        let directory =
            post(&reader, "{ parameterPages { id title } }", json!({}), None)
                .await;
        assert_eq!(
            directory["data"]["parameterPages"],
            json!([{"id": ID, "title": "Original"}])
        );
        let read = post(&reader, r#"query($id: ID!) { parameterPage(id: $id) {
            id title subSystems { tabs { subPages { entries {
                ... on ParameterPageCommentEntry { text }
                ... on ParameterPageParameterEntry { drf label isAcnet proportion }
            } } } }
        } }"#, json!({"id": ID}), None).await;
        assert_eq!(
            read["data"]["parameterPage"]["subSystems"][0]["tabs"][0]["subPages"]
                [0]["entries"],
            json!([
                {"text": "Read-only test page"},
                {"drf": "S:EXAMPLE", "label": "P", "isAcnet": false, "proportion": -0.25}
            ])
        );

        let stale = post(&writer, r#"mutation($id: ID!, $input: ParameterPageInput!) {
            updateParameterPage(id: $id, expectedRevision: "stale", input: $input) { id }
        }"#, json!({"id": ID, "input": input("Replacement")}), Some(CALLER)).await;
        assert_eq!(stale["errors"][0]["extensions"]["code"], "CONFLICT");
        let deleted = post(
            &writer,
            r#"mutation($id: ID!, $revision: String!) {
            deleteParameterPage(id: $id, expectedRevision: $revision)
        }"#,
            json!({"id": ID, "revision": REVISION}),
            Some(CALLER),
        )
        .await;
        assert_eq!(deleted["data"]["deleteParameterPage"], ID);
        let missing = post(
            &reader,
            "query($id: ID!) { parameterPage(id: $id) { id } }",
            json!({"id": ID}),
            None,
        )
        .await;
        assert_eq!(missing, json!({"data": {"parameterPage": null}}));

        let _ = stop.send(());
    };

    let result = timeout(Duration::from_secs(8), async {
        tokio::join!(server, client).0
    })
    .await;
    std::fs::remove_file(workload_file).unwrap();
    result.unwrap().unwrap();
}
