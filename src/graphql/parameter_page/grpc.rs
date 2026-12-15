use rust_grpc_lib::auth::{
    ClientJwtInterceptor, FileTokenProvider, ForwardedToken, TokenError,
    TokenProvider,
};

use tonic::{
    Code, Status, service::interceptor::InterceptedService, transport::Channel,
};

use crate::{
    config::{GrpcConfig, Upstream},
    g_rpc::proto::services::parameter_page::v1::{
        self as proto,
        parameter_page_service_client::ParameterPageServiceClient,
    },
};

use super::{
    ParameterPage, ParameterPageInput, ParameterPageSummary,
    store::{ParameterPageStore, StoreError, StoreResult},
};
use async_graphql::ID;

type PageClient = ParameterPageServiceClient<
    InterceptedService<Channel, ClientJwtInterceptor<PageToken>>,
>;

#[derive(Clone)]
enum PageToken {
    Caller(ForwardedToken),
    Gateway(FileTokenProvider),
}

impl TokenProvider for PageToken {
    fn get_token(&self) -> Result<String, TokenError> {
        match self {
            Self::Caller(token) => token.get_token(),
            Self::Gateway(token) => token.get_token(),
        }
    }
}

pub(in crate::graphql) struct GrpcParameterPageStore {
    endpoint: Option<String>,
    gateway_token: Option<FileTokenProvider>,
}

impl GrpcParameterPageStore {
    pub(in crate::graphql) fn new(upstream: &Upstream<GrpcConfig>) -> Self {
        Self {
            endpoint: upstream
                .require()
                .ok()
                .map(|config| config.host_addr.clone()),
            gateway_token: FileTokenProvider::from_env().ok(),
        }
    }

    fn client(&self, token: ForwardedToken) -> StoreResult<PageClient> {
        let endpoint = self.endpoint.as_deref().ok_or(StoreError::Disabled)?;
        let provider = if matches!(token.get_token(), Ok(value) if !value.trim().is_empty())
        {
            PageToken::Caller(token)
        } else {
            let token = self
                .gateway_token
                .clone()
                .ok_or(StoreError::Unauthenticated)?;
            PageToken::Gateway(token)
        };
        ParameterPageServiceClient::from_endpoint_with_provider(
            endpoint, provider,
        )
        .map_err(|error| StoreError::Backend(error.to_string()))
    }
}

impl ParameterPageStore for GrpcParameterPageStore {
    async fn list(
        &self, token: ForwardedToken,
    ) -> StoreResult<Vec<ParameterPageSummary>> {
        let result = self
            .client(token)?
            .list_pages(proto::ListPagesRequest {})
            .await?;
        Ok(result
            .into_inner()
            .pages
            .into_iter()
            .map(|page| ParameterPageSummary {
                id: ID::from(page.id),
                title: page.title,
            })
            .collect())
    }

    async fn fetch(
        &self, id: ID, token: ForwardedToken,
    ) -> StoreResult<Option<ParameterPage>> {
        match self
            .client(token)?
            .get_page(proto::GetPageRequest { id: id.to_string() })
            .await
        {
            Ok(page) => Ok(Some(page.into_inner().try_into()?)),
            Err(status) if status.code() == Code::NotFound => Ok(None),
            Err(status) => Err(status.into()),
        }
    }

    async fn create(
        &self, input: ParameterPageInput, token: ForwardedToken,
    ) -> StoreResult<ParameterPage> {
        self.client(token)?
            .create_page(proto::CreatePageRequest {
                content: Some(input.into()),
            })
            .await?
            .into_inner()
            .try_into()
    }

    async fn update(
        &self, id: ID, expected_revision: &str, input: ParameterPageInput,
        token: ForwardedToken,
    ) -> StoreResult<ParameterPage> {
        self.client(token)?
            .update_page(proto::UpdatePageRequest {
                id: id.to_string(),
                expected_revision: expected_revision.to_owned(),
                content: Some(input.into()),
            })
            .await?
            .into_inner()
            .try_into()
    }

    async fn delete(
        &self, id: ID, expected_revision: &str, token: ForwardedToken,
    ) -> StoreResult<ID> {
        let result = self
            .client(token)?
            .delete_page(proto::DeletePageRequest {
                id: id.to_string(),
                expected_revision: expected_revision.to_owned(),
            })
            .await?;
        Ok(ID::from(result.into_inner().id))
    }
}

impl From<Status> for StoreError {
    fn from(status: Status) -> Self {
        match status.code() {
            Code::NotFound => Self::NotFound,
            Code::Aborted => Self::Conflict,
            Code::InvalidArgument => {
                Self::InvalidInput(status.message().to_owned())
            }
            Code::Unauthenticated => Self::Unauthenticated,
            Code::PermissionDenied => Self::Forbidden,
            _ => Self::Backend(status.to_string()),
        }
    }
}

#[cfg(test)]
mod tests;
