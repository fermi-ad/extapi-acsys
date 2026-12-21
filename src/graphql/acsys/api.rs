//! Injectable DPM API surface used by the `/acsys` GraphQL layer.
//!
//! This indirection lets unit tests exercise the resolvers without standing
//! up a gRPC server. Unlike the `Arc<dyn ...>` pattern used by `unr` and
//! `mi8_autotune`, the API type is a *generic parameter* of the schema
//! types ([`super::ACSysQueries`] and friends), so the production build
//! monomorphizes directly to [`GrpcDpmApi`] with no runtime dispatch.

use async_graphql::async_trait::async_trait;
use futures_util::stream::BoxStream;
use rust_grpc_lib::tonic::{Response, Status};

use crate::g_rpc::{
    dpm::{self, Connection},
    proto::{common::device, services::daq::ReadingReply},
};

/// A boxed upstream stream whose items can fail with a gRPC status.
pub type ReadingStream =
    BoxStream<'static, std::result::Result<ReadingReply, Status>>;

/// The DPM operations the `/acsys` resolvers need.
#[async_trait]
pub trait DpmApi: Send + Sync + 'static {
    /// Reads the given DRFs, returning a stream of readings.
    async fn acquire_devices(
        &self, jwt: Option<&String>, devices: Vec<String>,
    ) -> Result<Response<ReadingStream>, Status>;

    /// Applies one setting transactionally.
    async fn set_device(
        &self, session_id: Option<String>, device: String, value: device::Value,
    ) -> Result<Vec<i32>, Status>;

    /// Applies many settings in one transaction, returning one ACNET
    /// status per setting, in the same order as the input.
    async fn set_devices(
        &self, session_id: Option<String>,
        settings: Vec<(String, device::Value)>,
    ) -> Result<Vec<i32>, Status>;
}

/// Production implementation that delegates to the gRPC client module.
pub struct GrpcDpmApi(Connection);

impl GrpcDpmApi {
    pub fn new(conn: Connection) -> Self {
        Self(conn)
    }
}

#[async_trait]
impl DpmApi for GrpcDpmApi {
    async fn acquire_devices(
        &self, jwt: Option<&String>, devices: Vec<String>,
    ) -> Result<Response<ReadingStream>, Status> {
        let resp = dpm::acquire_devices(&self.0, jwt, devices).await?;
        Ok(resp.map(|s| Box::pin(s) as ReadingStream))
    }

    async fn set_device(
        &self, session_id: Option<String>, device: String, value: device::Value,
    ) -> Result<Vec<i32>, Status> {
        dpm::set_device(&self.0, session_id, device, value).await
    }

    async fn set_devices(
        &self, session_id: Option<String>,
        settings: Vec<(String, device::Value)>,
    ) -> Result<Vec<i32>, Status> {
        dpm::set_devices(&self.0, session_id, settings).await
    }
}
