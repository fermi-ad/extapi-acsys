//! Wires validated upstream configuration to the gateway's readiness checks.

use axum::Router;

use crate::{
    config::{ExtapiGlobalConfig, ProbeTarget, ReadinessPolicy, Upstream},
    epics_archive, faas_api,
    g_rpc::{dpm, health as grpc},
    health::{self, Check},
};

#[cfg(feature = "kafka")]
mod kafka;

pub(crate) fn router(config: &ExtapiGlobalConfig) -> Router {
    let (min_passing, checks) = configured_checks(config);
    health::router(min_passing, checks)
}

fn configured_checks(config: &ExtapiGlobalConfig) -> (usize, Vec<Check>) {
    match config.readiness_policy {
        ReadinessPolicy::LocalOnly => (0, Vec::new()),
        ReadinessPolicy::AnyUpstream => {
            (1, independent_upstreams(config).map(make_check).collect())
        }
        ReadinessPolicy::AllRequired => {
            let checks: Vec<_> =
                config.required_upstreams().map(make_check).collect();
            (checks.len(), checks)
        }
    }
}

fn independent_upstreams(
    config: &ExtapiGlobalConfig,
) -> impl Iterator<Item = (&'static str, ProbeTarget<'_>)> {
    config.enabled_upstreams().filter(|(name, _)| match *name {
        // Clock-backed plots also need DPM, which already qualifies on its own.
        "clock" => false,
        #[cfg(feature = "kafka")]
        "alarms_kafka" => config.alarms_route_enabled(),
        _ => true,
    })
}

fn make_check((name, target): (&'static str, ProbeTarget<'_>)) -> Check {
    match target {
        ProbeTarget::Dpm => {
            let probe = dpm::ReadinessProbe::new();
            Check::new(name, move |_| {
                let probe = probe.clone();
                async move { probe.is_ready().await }
            })
        }
        ProbeTarget::EpicsArchive => {
            Check::new(name, |_| epics_archive::is_ready())
        }
        ProbeTarget::Faas => Check::new(name, |_| faas_api::is_ready()),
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
        ProbeTarget::Grpc(Upstream::Disabled(_)) => {
            Check::new(name, |_| std::future::ready(false))
        }
        #[cfg(feature = "kafka")]
        ProbeTarget::Kafka(Upstream::Disabled(_)) => {
            Check::new(name, |_| std::future::ready(false))
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tonic_health::ServingStatus;
    use tower::ServiceExt;

    use super::*;
    use crate::{
        config::{GrpcConfig, get_test_config},
        g_rpc::health::tests::grpc_stub,
    };

    #[tokio::test]
    async fn local_only_readiness_does_not_wait_for_required_upstreams() {
        let mut config = get_test_config();
        config.set_test_required_upstreams("devdb");
        let response = router(&config)
            .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn all_required_checks_the_configured_devdb_endpoint() {
        let stub = grpc_stub(true).await;
        let mut config = get_test_config();
        config.devdb = Upstream::Enabled(GrpcConfig {
            host_addr: stub.url.clone(),
        });
        config.set_test_required_upstreams("devdb");
        config.readiness_policy = ReadinessPolicy::AllRequired;

        let (min_passing, checks) = configured_checks(&config);
        assert_eq!(min_passing, checks.len());
        let [check] = checks.as_slice() else {
            panic!("expected one required check, got {}", checks.len());
        };
        assert!(check.passes().await, "DevDB is serving");

        stub.reporter
            .set_service_status("", ServingStatus::NotServing)
            .await;
        assert!(!check.passes().await, "DevDB is not serving");
    }

    #[test]
    fn any_upstream_selects_enabled_independent_backends() {
        let config = get_test_config();
        let names: Vec<_> = independent_upstreams(&config)
            .map(|(name, _)| name)
            .collect();
        assert!(names.contains(&"dpm"));
        assert!(names.contains(&"epics_archive"));
        assert!(names.contains(&"faas"));
        assert!(names.contains(&"devdb"));
        assert!(!names.contains(&"parameter_page"), "not configured");
        assert!(!names.contains(&"clock"), "cannot serve plots alone");
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_only_counts_if_the_subscription_route_is_mounted() {
        let mut config = get_test_config();
        let selected = |config: &ExtapiGlobalConfig| {
            independent_upstreams(config)
                .any(|(name, _)| name == "alarms_kafka")
        };
        config.alarms_db = Upstream::disabled("Alarms DB", []);
        assert!(
            selected(&config),
            "the alarms service still mounts the route"
        );
        config.alarms_svc = Upstream::disabled("Alarms service", []);
        assert!(!selected(&config), "both alarms gRPC backends are disabled");
    }
}
