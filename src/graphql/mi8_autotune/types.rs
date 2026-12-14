use async_graphql::{Enum, SimpleObject};

use crate::g_rpc::proto::services::mi8_autotune::v1 as proto;

/// Unrecognized reports map to UNKNOWN; UNKNOWN is rejected as mutation input.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum ArmedState {
    Unknown,
    Armed,
    Disarmed,
}

impl From<i32> for ArmedState {
    fn from(value: i32) -> Self {
        match proto::ArmedState::try_from(value) {
            Ok(proto::ArmedState::Armed) => Self::Armed,
            Ok(proto::ArmedState::Disarmed) => Self::Disarmed,
            Ok(proto::ArmedState::Unknown) | Err(_) => Self::Unknown,
        }
    }
}

/// Reported or requested mode; UNKNOWN is rejected as mutation input.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum OperatingMode {
    Unknown,
    Live,
    Shadow,
}

impl From<i32> for OperatingMode {
    fn from(value: i32) -> Self {
        match proto::OperatingMode::try_from(value) {
            Ok(proto::OperatingMode::Live) => Self::Live,
            Ok(proto::OperatingMode::Shadow) => Self::Shadow,
            Ok(proto::OperatingMode::Unknown) | Err(_) => Self::Unknown,
        }
    }
}

#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum AutotuneEvent {
    Unknown,
    NoAuto,
    FirstPass,
    Move,
    MovePending,
    DaqError,
    BigMove,
    VernierMove,
    BeamOk,
    BigSetting,
    IntensityLow,
    AuxiliaryBad,
    SettingError,
}

impl From<i32> for AutotuneEvent {
    fn from(value: i32) -> Self {
        match proto::AutotuneEvent::try_from(value) {
            Ok(proto::AutotuneEvent::NoAuto) => Self::NoAuto,
            Ok(proto::AutotuneEvent::FirstPass) => Self::FirstPass,
            Ok(proto::AutotuneEvent::Move) => Self::Move,
            Ok(proto::AutotuneEvent::MovePending) => Self::MovePending,
            Ok(proto::AutotuneEvent::DaqError) => Self::DaqError,
            Ok(proto::AutotuneEvent::BigMove) => Self::BigMove,
            Ok(proto::AutotuneEvent::VernierMove) => Self::VernierMove,
            Ok(proto::AutotuneEvent::BeamOk) => Self::BeamOk,
            Ok(proto::AutotuneEvent::BigSetting) => Self::BigSetting,
            Ok(proto::AutotuneEvent::IntensityLow) => Self::IntensityLow,
            Ok(proto::AutotuneEvent::AuxiliaryBad) => Self::AuxiliaryBad,
            Ok(proto::AutotuneEvent::SettingError) => Self::SettingError,
            Ok(proto::AutotuneEvent::Unknown) | Err(_) => Self::Unknown,
        }
    }
}

/// An upstream event and its associated message, not a transport error.
#[derive(SimpleObject, Debug, Eq, PartialEq)]
pub struct AutotuneEventUpdate {
    /// The autotune event reported by the upstream service.
    pub event: AutotuneEvent,
    /// The message associated with the event, or `null` when there is none.
    pub error_message: Option<String>,
}

impl From<proto::SubscribeAutotuneEventResponse> for AutotuneEventUpdate {
    fn from(response: proto::SubscribeAutotuneEventResponse) -> Self {
        Self {
            event: response.autotune_event.into(),
            error_message: Some(response.error_message)
                .filter(|message| !message.is_empty()),
        }
    }
}

/// One selectable configuration file.
#[derive(SimpleObject, Debug, Eq, PartialEq)]
pub struct ConfigurationFile {
    /// Positive number used to select this configuration.
    pub configuration_number: i32,
    /// Saved description from the configuration file's header, for display.
    /// It is not a filesystem name or path.
    pub filename: String,
}

impl From<proto::ConfigurationFileMetadata> for ConfigurationFile {
    fn from(file: proto::ConfigurationFileMetadata) -> Self {
        Self {
            configuration_number: file.configuration_number,
            filename: file.filename,
        }
    }
}

/// The selectable configurations and the active one.
#[derive(SimpleObject, Debug, Eq, PartialEq)]
pub struct ConfigurationState {
    /// All selectable configurations, in upstream order.
    pub available_configurations: Vec<ConfigurationFile>,
    /// The active configuration, or `null` when none is loaded.
    pub active_configuration: Option<ConfigurationFile>,
}

impl From<proto::ConfigurationState> for ConfigurationState {
    fn from(state: proto::ConfigurationState) -> Self {
        Self {
            available_configurations: state
                .available_configurations
                .into_iter()
                .map(ConfigurationFile::from)
                .collect(),
            active_configuration: state
                .active_configuration
                .map(ConfigurationFile::from),
        }
    }
}

/// Quality of one BPM reading. Unrecognized numbers map to UNKNOWN.
pub use proto::ReadingQuality;

/// One BPM reading. Only VALID readings expose their optional scalar value.
#[derive(SimpleObject, Debug, PartialEq)]
pub struct BpmReading {
    pub bpm: String,
    pub quality: ReadingQuality,
    pub value: Option<f64>,
}

impl BpmReading {
    pub fn new(
        bpm: String, quality: ReadingQuality, value: Option<f64>,
    ) -> Self {
        Self {
            bpm,
            quality,
            value: if quality == ReadingQuality::Valid {
                value.filter(|value| value.is_finite())
            } else {
                None
            },
        }
    }
}

impl From<proto::BpmReading> for BpmReading {
    fn from(reading: proto::BpmReading) -> Self {
        let quality = reading.quality();
        Self::new(reading.bpm, quality, reading.value)
    }
}
