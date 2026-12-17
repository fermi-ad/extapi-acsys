use crate::{
    config::GrpcConfig,
    g_rpc::{
        errors::handle_rpc_error,
        proto::services::clock_event::{
            EventInfo, SubscribeReq, clock_event_client::ClockEventClient,
        },
    },
};
use rust_grpc_lib::{
    auth::ForwardedToken,
    tonic::{Response, Status, Streaming},
};

pub async fn subscribe(
    clock_config: &GrpcConfig, token: ForwardedToken, events: &[i32],
) -> Result<Response<Streaming<EventInfo>>, Status> {
    let mut client =
        ClockEventClient::authenticated(&clock_config.host_addr, token)
            .map_err(|err| handle_rpc_error(err, "Clock Service"))?;

    let req = SubscribeReq {
        events: events.to_vec(),
    };

    client.subscribe(req).await
}
