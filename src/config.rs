//! Gateway configuration and the validated list of dependencies that gate readiness.

use std::{error::Error, fmt, sync::Arc};

use rust_env_var_lib::env_var;

mod upstream;
pub use upstream::{Disabled, FeatureDisabled, Upstream};

#[cfg(test)]
mod tests;

/// Comma-separated list of upstream keys (the [`ExtapiGlobalConfig`] field
/// names, e.g. `devdb,unr`) that must be configured for startup to succeed.
const REQUIRED_UPSTREAMS_VAR: &str = "REQUIRED_UPSTREAMS";
const READINESS_POLICY_VAR: &str = "READINESS_POLICY";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ReadinessPolicy {
    #[default]
    LocalOnly,
    AnyUpstream,
    AllRequired,
}

impl ReadinessPolicy {
    fn parse(value: Option<&str>) -> Result<Self, ConfigError> {
        match value.map(str::trim) {
            None | Some("" | "local-only") => Ok(Self::LocalOnly),
            Some("any-upstream") => Ok(Self::AnyUpstream),
            Some("all-required") => Ok(Self::AllRequired),
            Some(value) => {
                Err(ConfigError::InvalidReadinessPolicy(value.to_owned()))
            }
        }
    }
}

/// Reads an env var, treating unset and blank values identically.
fn read_var(name: &str) -> Option<String> {
    env_var::get(name)
        .to_option::<String>()
        .filter(|v| !v.trim().is_empty())
}

const HTTPS_UNSUPPORTED: &str =
    "https:// is not supported (gRPC TLS is disabled); use http://";

/// Whether `url` uses the `https` scheme, which this build cannot serve.
fn is_https(url: &str) -> bool {
    url.get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
}

/// Builds the global config from the environment.
///
/// An upstream whose environment variable(s) are missing or blank is recorded
/// as [`Upstream::Disabled`] and a warning is logged. Required upstreams and
/// the readiness policy are validated before startup.
pub fn get_global_config() -> Result<Arc<ExtapiGlobalConfig>, ConfigError> {
    let mut config = ExtapiGlobalConfig::from_env();
    config.log_disabled_features();
    config.required =
        config.check_required(read_var(REQUIRED_UPSTREAMS_VAR).as_deref())?;
    config.readiness_policy =
        ReadinessPolicy::parse(read_var(READINESS_POLICY_VAR).as_deref())?;
    Ok(Arc::new(config))
}

/// Startup failure caused by invalid readiness configuration.
#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    InvalidReadinessPolicy(String),
    /// Keys in `REQUIRED_UPSTREAMS` that name no known upstream. Rejected so
    /// a typo cannot silently turn a requirement off.
    UnknownRequiredUpstreams {
        unknown: Vec<String>,
        known: Vec<&'static str>,
    },
    /// Required upstreams whose environment variables are missing, blank or
    /// invalid.
    MissingRequiredUpstreams(Vec<Disabled>),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidReadinessPolicy(value) => write!(
                f,
                "invalid {READINESS_POLICY_VAR} {value:?}; expected local-only, any-upstream, or all-required"
            ),
            Self::UnknownRequiredUpstreams { unknown, known } => write!(
                f,
                "{REQUIRED_UPSTREAMS_VAR} names unknown upstream(s): {}; \
                 known upstreams: {}",
                unknown.join(", "),
                known.join(", ")
            ),
            Self::MissingRequiredUpstreams(missing) => {
                let details: Vec<_> = missing
                    .iter()
                    .map(|d| match d.invalid {
                        Some(reason) => format!(
                            "{} ({}: {reason})",
                            d.feature,
                            d.missing_vars.join(", ")
                        ),
                        None => format!(
                            "{} (set {})",
                            d.feature,
                            d.missing_vars.join(", ")
                        ),
                    })
                    .collect();
                write!(
                    f,
                    "required upstream(s) not configured: {}",
                    details.join("; ")
                )
            }
        }
    }
}

impl Error for ConfigError {}

/// Convenience method for tests that require a global config object.
/// Returns a distinct instance so parallel tests do not interfere with each other.
#[cfg(test)]
pub fn get_test_config() -> ExtapiGlobalConfig {
    let grpc = || {
        Upstream::Enabled(GrpcConfig {
            host_addr: String::new(),
        })
    };
    ExtapiGlobalConfig {
        alarms_db: grpc(),
        #[cfg(feature = "kafka")]
        alarms_kafka: Upstream::Enabled(KafkaConfig {
            host_addr: String::new(),
            topic: String::new(),
        }),
        alarms_svc: grpc(),
        blm: grpc(),
        clock: grpc(),
        devdb: grpc(),
        mi8_autotune: grpc(),
        parameter_page: Upstream::disabled(
            "Parameter pages",
            ["PARAMETER_PAGE_GRPC_HOST"],
        ),
        tlg: grpc(),
        unr: grpc(),
        wscan: grpc(),
        required: Vec::new(),
        readiness_policy: ReadinessPolicy::default(),
    }
}

#[derive(Debug)]
pub struct ExtapiGlobalConfig {
    pub alarms_db: Upstream<GrpcConfig>,
    #[cfg(feature = "kafka")]
    pub alarms_kafka: Upstream<KafkaConfig>,
    pub alarms_svc: Upstream<GrpcConfig>,
    pub blm: Upstream<GrpcConfig>,
    pub clock: Upstream<GrpcConfig>,
    pub devdb: Upstream<GrpcConfig>,
    pub mi8_autotune: Upstream<GrpcConfig>,
    pub parameter_page: Upstream<GrpcConfig>,
    pub tlg: Upstream<GrpcConfig>,
    pub unr: Upstream<GrpcConfig>,
    pub wscan: Upstream<GrpcConfig>,
    required: Vec<&'static str>,
    pub(crate) readiness_policy: ReadinessPolicy,
}

#[derive(Clone, Copy)]
pub enum ProbeTarget<'a> {
    Grpc(&'a Upstream<GrpcConfig>),
    Dpm,
    EpicsArchive,
    Faas,
    #[cfg(feature = "kafka")]
    Kafka(&'a Upstream<KafkaConfig>),
}

impl<'a> ProbeTarget<'a> {
    fn disabled_info(self) -> Option<&'a Disabled> {
        match self {
            Self::Grpc(upstream) => upstream.disabled_info(),
            Self::Dpm | Self::EpicsArchive | Self::Faas => None,
            #[cfg(feature = "kafka")]
            Self::Kafka(upstream) => upstream.disabled_info(),
        }
    }
}

impl ExtapiGlobalConfig {
    fn from_env() -> Self {
        Self {
            alarms_db: GrpcConfig::optional("Alarms DB", "GRPC_ALARMS_DB_HOST"),
            #[cfg(feature = "kafka")]
            alarms_kafka: KafkaConfig::optional(
                "Alarms Kafka",
                "ALARMS_KAFKA_HOST",
                "ALARMS_KAFKA_TOPIC",
            ),
            alarms_svc: GrpcConfig::optional(
                "Alarms service",
                "GRPC_ALARMS_SERVICE_HOST",
            ),
            blm: GrpcConfig::optional("BLM", "BLM_GRPC_HOST"),
            clock: GrpcConfig::optional("Clock", "CLOCK_GRPC_HOST"),
            devdb: GrpcConfig::optional("DevDB", "DEVDB_GRPC_HOST"),
            mi8_autotune: GrpcConfig::optional(
                "MI8 Autotune",
                "MI8_AUTOTUNE_GRPC_HOST",
            ),
            parameter_page: GrpcConfig::optional(
                "Parameter pages",
                "PARAMETER_PAGE_GRPC_HOST",
            ),
            tlg: GrpcConfig::optional("TLG", "TLG_GRPC_HOST"),
            unr: GrpcConfig::optional("UNR", "UNR_GRPC_HOST"),
            wscan: GrpcConfig::optional("Wire Scanner", "SCANNER_GRPC_HOST"),
            required: Vec::new(),
            readiness_policy: ReadinessPolicy::default(),
        }
    }

    /// Every upstream as `(REQUIRED_UPSTREAMS key, probe target)`. This is
    /// the one list that startup logging and `REQUIRED_UPSTREAMS` share; add
    /// new upstreams here.
    fn upstreams(&self) -> Vec<(&'static str, ProbeTarget<'_>)> {
        use ProbeTarget::{Dpm, EpicsArchive, Faas, Grpc};

        vec![
            ("alarms_db", Grpc(&self.alarms_db)),
            #[cfg(feature = "kafka")]
            ("alarms_kafka", ProbeTarget::Kafka(&self.alarms_kafka)),
            ("alarms_svc", Grpc(&self.alarms_svc)),
            ("blm", Grpc(&self.blm)),
            ("clock", Grpc(&self.clock)),
            ("devdb", Grpc(&self.devdb)),
            ("dpm", Dpm),
            ("epics_archive", EpicsArchive),
            ("faas", Faas),
            ("mi8_autotune", Grpc(&self.mi8_autotune)),
            ("parameter_page", Grpc(&self.parameter_page)),
            ("tlg", Grpc(&self.tlg)),
            ("unr", Grpc(&self.unr)),
            ("wscan", Grpc(&self.wscan)),
        ]
    }

    pub fn required_upstreams(
        &self,
    ) -> impl Iterator<Item = (&'static str, ProbeTarget<'_>)> {
        self.upstreams()
            .into_iter()
            .filter(|(name, _)| self.required.contains(name))
    }

    pub(crate) fn enabled_upstreams(
        &self,
    ) -> impl Iterator<Item = (&'static str, ProbeTarget<'_>)> {
        self.upstreams()
            .into_iter()
            .filter(|(_, target)| target.disabled_info().is_none())
    }

    pub(crate) fn alarms_route_enabled(&self) -> bool {
        self.alarms_db.is_enabled() || self.alarms_svc.is_enabled()
    }

    /// Warns once per disabled upstream.
    fn log_disabled_features(&self) {
        self.upstreams()
            .into_iter()
            .filter_map(|(_, target)| target.disabled_info())
            .for_each(Disabled::warn);
    }

    #[cfg(test)]
    pub(crate) fn set_test_required_upstreams(&mut self, required: &str) {
        self.required = self.check_required(Some(required)).unwrap();
    }

    /// Fails if `required` (a `REQUIRED_UPSTREAMS` value) names an unknown
    /// key, or an upstream that is disabled. Reports every problem at once.
    fn check_required(
        &self, required: Option<&str>,
    ) -> Result<Vec<&'static str>, ConfigError> {
        let Some(required) = required else {
            return Ok(Vec::new());
        };
        let upstreams = self.upstreams();
        let keys: Vec<&str> = required
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .collect();

        let unknown: Vec<String> = keys
            .iter()
            .filter(|key| upstreams.iter().all(|(name, _)| name != *key))
            .map(ToString::to_string)
            .collect();
        if !unknown.is_empty() {
            return Err(ConfigError::UnknownRequiredUpstreams {
                unknown,
                known: upstreams.iter().map(|(name, _)| *name).collect(),
            });
        }

        let selected: Vec<_> = upstreams
            .into_iter()
            .filter(|(name, _)| keys.contains(name))
            .collect();
        let missing: Vec<Disabled> = selected
            .iter()
            .filter_map(|(_, target)| target.disabled_info().cloned())
            .collect();
        if missing.is_empty() {
            Ok(selected.into_iter().map(|(name, _)| name).collect())
        } else {
            Err(ConfigError::MissingRequiredUpstreams(missing))
        }
    }
}

#[derive(Clone, Debug)]
pub struct GrpcConfig {
    pub host_addr: String,
}
impl GrpcConfig {
    /// Reads the host from `host_addr_var`. A missing or blank var disables the
    /// feature instead of failing startup, as does an `https://` address,
    /// because gRPC TLS is not available and the connection would otherwise be
    /// made in cleartext.
    fn optional(
        feature: &'static str, host_addr_var: &'static str,
    ) -> Upstream<Self> {
        match read_var(host_addr_var) {
            Some(host_addr) if is_https(&host_addr) => {
                Upstream::invalid(feature, host_addr_var, HTTPS_UNSUPPORTED)
            }
            Some(host_addr) => Upstream::Enabled(GrpcConfig { host_addr }),
            None => Upstream::disabled(feature, [host_addr_var]),
        }
    }
}

#[cfg(feature = "kafka")]
#[derive(Clone, Debug)]
pub struct KafkaConfig {
    pub host_addr: String,
    pub topic: String,
}

#[cfg(feature = "kafka")]
impl KafkaConfig {
    /// Enabled only when both variables are set; otherwise reports every
    /// missing variable.
    fn optional(
        feature: &'static str, host_addr_var: &'static str,
        topic_var: &'static str,
    ) -> Upstream<Self> {
        match (read_var(host_addr_var), read_var(topic_var)) {
            (Some(host_addr), Some(topic)) => {
                Upstream::Enabled(KafkaConfig { host_addr, topic })
            }
            (host, topic) => Upstream::disabled(
                feature,
                [
                    (host.is_none(), host_addr_var),
                    (topic.is_none(), topic_var),
                ]
                .into_iter()
                .filter_map(|(absent, var)| absent.then_some(var)),
            ),
        }
    }
}
