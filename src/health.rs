//! HTTP probes for process liveness and cached readiness of required upstreams.

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use futures::{future::join_all, stream::FuturesUnordered};
use futures_util::StreamExt;
use rust_grpc_lib::tonic::{Code, transport::Endpoint};
use tokio::{
    sync::watch,
    time::{self, Instant, MissedTickBehavior},
};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus,
    health_client::HealthClient,
};
use tracing::{info, warn};

use crate::{
    config::{ExtapiGlobalConfig, ProbeTarget},
    g_rpc::dpm::DPM_HOSTS,
};

#[cfg(test)]
mod tests;

const CHECK_INTERVAL: Duration = Duration::from_secs(10);
const CHECK_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Clone)]
enum Readiness {
    LocalOnly,
    Checking(watch::Receiver<Option<Instant>>),
}

impl Readiness {
    fn is_ready(&self) -> bool {
        match self {
            Self::LocalOnly => true,
            Self::Checking(last_success) => last_success
                .borrow()
                .is_some_and(|checked| checked.elapsed() < MAX_AGE),
        }
    }
}

pub fn router(config: Arc<ExtapiGlobalConfig>) -> Router {
    let readiness = if config.required_upstreams().next().is_none() {
        Readiness::LocalOnly
    } else {
        let (sender, receiver) = watch::channel(None);
        tokio::spawn(monitor(config, sender, CHECK_INTERVAL));
        Readiness::Checking(receiver)
    };
    probe_routes(readiness)
}

fn probe_routes(readiness: Readiness) -> Router {
    Router::new()
        .route("/healthz", get(|| async { response(true) }))
        .route(
            "/readyz",
            get(|State(readiness): State<Readiness>| async move {
                response(readiness.is_ready())
            }),
        )
        .with_state(readiness)
}

fn response(healthy: bool) -> impl IntoResponse {
    let status = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, [(header::CACHE_CONTROL, "no-store")])
}

async fn monitor(
    config: Arc<ExtapiGlobalConfig>, sender: watch::Sender<Option<Instant>>,
    interval: Duration,
) {
    let mut interval = time::interval(interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut previous = None;

    loop {
        tokio::select! {
            _ = sender.closed() => return,
            _ = interval.tick() => {}
        }
        let checks =
            config
                .required_upstreams()
                .map(|(name, target)| async move {
                    let passed = time::timeout(CHECK_TIMEOUT, check(target))
                        .await
                        .unwrap_or(false);
                    (name, passed)
                });
        let results = tokio::select! {
            _ = sender.closed() => return,
            results = join_all(checks) => results,
        };
        let failed: Vec<_> = results
            .into_iter()
            .filter_map(|(name, passed)| (!passed).then_some(name))
            .collect();
        let ready = failed.is_empty();
        sender.send_replace(ready.then(Instant::now));
        if previous.as_ref() != Some(&failed) {
            if ready {
                info!("required upstreams ready");
            } else {
                warn!(?failed, "required upstreams not ready");
            }
            previous = Some(failed);
        }
    }
}

async fn check(target: ProbeTarget<'_>) -> bool {
    match target {
        ProbeTarget::Dpm => dpm_ready(DPM_HOSTS).await,
        ProbeTarget::Grpc(upstream) => match upstream.require() {
            Ok(config) => grpc_ready(&config.host_addr).await,
            Err(_) => false,
        },
        #[cfg(feature = "kafka")]
        ProbeTarget::Kafka(upstream) => match upstream.require() {
            Ok(config) => tokio::task::spawn_blocking({
                let config = config.clone();
                move || kafka_ready(&config)
            })
            .await
            .unwrap_or(false),
            Err(_) => false,
        },
    }
}

async fn dpm_ready<'a>(hosts: impl IntoIterator<Item = &'a str>) -> bool {
    let mut checks: FuturesUnordered<_> =
        hosts.into_iter().map(grpc_ready).collect();
    while let Some(passed) = checks.next().await {
        if passed {
            return true;
        }
    }
    false
}

async fn grpc_ready(host: &str) -> bool {
    let Ok(endpoint) = Endpoint::from_shared(host.to_owned()) else {
        return false;
    };
    let Ok(channel) = endpoint.connect().await else {
        return false;
    };
    match HealthClient::new(channel)
        .check(HealthCheckRequest::default())
        .await
    {
        Ok(reply) => reply.into_inner().status == ServingStatus::Serving as i32,
        // An UNIMPLEMENTED reply proves HTTP/2 reachability even when the
        // server doesn't implement the standard gRPC health service.
        Err(status) => status.code() == Code::Unimplemented,
    }
}

#[cfg(feature = "kafka")]
fn kafka_ready(config: &crate::config::KafkaConfig) -> bool {
    use rdkafka::{
        ClientConfig,
        consumer::{BaseConsumer, Consumer},
    };

    let Ok(consumer) = ClientConfig::new()
        .set("bootstrap.servers", &config.host_addr)
        .set("allow.auto.create.topics", "false")
        .create::<BaseConsumer>()
    else {
        return false;
    };
    let Ok(metadata) =
        consumer.fetch_metadata(Some(&config.topic), CHECK_TIMEOUT)
    else {
        return false;
    };
    !metadata.brokers().is_empty()
        && metadata.topics().iter().any(|topic| {
            topic.name() == config.topic
                && topic.error().is_none()
                && !topic.partitions().is_empty()
                && topic.partitions().iter().all(|partition| {
                    partition.error().is_none() && partition.leader() >= 0
                })
        })
}
