//! Wires validated upstream configuration to the gateway's readiness checks.

use crate::{
    config::{ExtapiGlobalConfig, ProbeTarget, Upstream},
    g_rpc::{dpm, health as grpc},
    health::Check,
};

#[cfg(feature = "kafka")]
mod kafka;

pub(crate) fn required(config: &ExtapiGlobalConfig) -> Vec<Check> {
    config
        .required_upstreams()
        .map(|(name, target)| match target {
            ProbeTarget::Dpm => Check::new(name, |_| dpm::is_ready()),
            ProbeTarget::Grpc(Upstream::Enabled(config)) => {
                let host = config.host_addr.clone();
                Check::new(name, move |_| {
                    let host = host.clone();
                    async move { grpc::is_ready(&host).await }
                })
            }
            #[cfg(feature = "kafka")]
            ProbeTarget::Kafka(Upstream::Enabled(config)) => {
                let config = config.clone();
                Check::new(name, move |budget| {
                    kafka::is_ready(config.clone(), budget)
                })
            }
            _ => Check::new(name, |_| std::future::ready(false)),
        })
        .collect()
}
