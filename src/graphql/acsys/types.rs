use super::{api::DpmApi, global};
use async_graphql::*;
use chrono::{DateTime, Duration, Utc};
use std::sync::Arc;

use crate::g_rpc::proto::common::device;

// ---------------------------------------------------------------------------
// Batch device-setting types (ACL migration pilots: `setDevices`,
// `digitalControl`). See docs/acl-migration/commands/.

#[doc = "A single device setting: a DRF entity and the value to write to it."]
#[derive(InputObject, Clone, Debug)]
pub struct DeviceSetting {
    #[doc = "The device to be set, expressed as a DRF entity. For ACNET \
	     devices, append the property, e.g. `I:H100.SETTING` or \
	     `I:H100.CONTROL`."]
    pub drf: String,

    #[doc = "The value to write."]
    pub value: global::DevValue,
}

#[doc = "A single digital-control request: a DRF entity and the control \
	 command text to send to it. DPM maps the command text (e.g. `enable`, \
	 `dc`, `ramp`) to the raw value on the device's control property."]
#[derive(InputObject, Clone, Debug)]
pub struct DigitalControlRequest {
    #[doc = "The device to control, expressed as a DRF entity. For ACNET \
	     devices, append the control property, e.g. `I:H100.CONTROL`."]
    pub drf: String,

    #[doc = "The control command text, e.g. `enable`, `disable`, `dc`, \
	     `ramp`, `enable_alarm`, `bypass_alarm`."]
    pub command: String,
}

#[doc = "The result of setting one device: the DRF that was set and the \
	 ACNET status returned for it."]
#[derive(SimpleObject, Clone, Debug)]
pub struct SettingResult {
    #[doc = "The DRF entity that was set, echoed back for correlation."]
    pub drf: String,

    #[doc = "The ACNET status for this setting. `0` means success."]
    pub status: global::StatusReply,
}

#[doc = "The result of a digital-control request: the DRF that was controlled \
	 and the ACNET status returned for it."]
#[derive(SimpleObject, Clone, Debug)]
pub struct DigitalControlResult {
    #[doc = "The DRF entity that was controlled, echoed back for correlation."]
    pub drf: String,

    #[doc = "The ACNET status for this control request. `0` means success."]
    pub status: global::StatusReply,
}

/// Builds the `(device, value)` pairs for a batch setting request, preserving
/// order. Returns `None` if the list is empty (callers reject empty batches).
pub fn settings_from_input(
    settings: &[DeviceSetting],
) -> Option<Vec<(String, device::Value)>> {
    if settings.is_empty() {
        return None;
    }

    Some(
        settings
            .iter()
            .map(|s| (s.drf.clone(), s.value.clone().into()))
            .collect(),
    )
}

/// Builds the `(device, value)` pairs for a digital-control request, where the
/// value is the control command text. Returns `None` if the list is empty.
pub fn control_settings_from_input(
    requests: &[DigitalControlRequest],
) -> Option<Vec<(String, device::Value)>> {
    if requests.is_empty() {
        return None;
    }

    Some(
        requests
            .iter()
            .map(|r| {
                (
                    r.drf.clone(),
                    device::Value {
                        value: Some(device::value::Value::Text(
                            r.command.clone(),
                        )),
                    },
                )
            })
            .collect(),
    )
}

/// Zips the echoed DRF list with the per-device status codes returned by DPM
/// into result objects. Returns `None` if the lengths disagree (a DPM bug).
pub fn pair_results<T>(
    drfs: Vec<String>, statuses: Vec<i32>,
    make: impl Fn(String, global::StatusReply) -> T,
) -> Option<Vec<T>> {
    if drfs.len() != statuses.len() {
        return None;
    }

    Some(
        drfs.into_iter()
            .zip(statuses)
            .map(|(drf, status)| {
                make(
                    drf,
                    global::StatusReply {
                        status: status as i16,
                    },
                )
            })
            .collect(),
    )
}

/// Shared body of the `setDevices` and `digitalControl` mutations: sends the
/// DPM setting pairs in one `ApplySettings` transaction and zips the
/// per-device statuses back onto the echoed DRFs.
///
/// A gRPC failure from DPM is surfaced as its own error (the underlying
/// `tonic::Status` message is preserved), which is distinct from the
/// length-mismatch error returned when DPM replies with a different number of
/// statuses than were sent.
pub async fn apply_settings<A: DpmApi, T>(
    api: &A, token: Option<String>, pairs: Vec<(String, device::Value)>,
    drfs: Vec<String>, make: impl Fn(String, global::StatusReply) -> T,
) -> Result<Vec<T>, Error> {
    let statuses = api
        .set_devices(token, pairs)
        .await
        .map_err(|e| Error::new(format!("DPM set failed: {e}")))?;

    pair_results(drfs, statuses, make).ok_or_else(|| {
        Error::new(
            "DPM returned a different number of statuses than settings sent",
        )
    })
}

#[derive(SimpleObject, Clone)]
pub struct PlotConfig {
    pub config_id: usize,
    pub config_name: Arc<str>,
    pub config: Arc<str>,
}

#[derive(SimpleObject, Clone)]
pub struct PlotChannelData {
    #[doc = "The engineering units of the device."]
    pub channel_units: String,
    #[doc = "The negotiated return rate for the data. If a device's readings \
	     are requested at a higher rate than the device can support, the \
	     front-end will negotiate down to an acheivable rate. This field \
	     represents the actual sample rate of the data."]
    pub channel_rate: String,
    pub status_string: Option<String>,
    #[doc = "The global status of the reading. This field will either be `0` \
	     (successful reads) or a negative status, indicating a fatal error \
	     occurred trying to get the device's data."]
    pub channel_status: i16,
    #[doc = "A set of data points. If the return rate is slow (<= 1Hz), this \
	     list will only have one element."]
    pub channel_data: Vec<global::DataInfo>,
}

#[doc = "Contains plot data for a given plot request."]
#[derive(SimpleObject, Clone)]
#[graphql(complex)]
pub struct PlotReplyData {
    #[doc = "A unique identifier for the plot request. This identifier will \
	     be cached for a limited time. Other clients can specify it to \
	     re-use the configuration."]
    pub plot_id: String,
    #[doc = "The time of the original request."]
    pub timestamp: f64,
    #[doc = "If requesting a triggered plot, this will be the timestamp of \
	     the last clock event (i.e. the \"trigger\"). All the timestamps \
	     in the data will be relative to this timestamp."]
    pub trigger_timestamp: Option<f64>,
    #[doc = "The latest set of data points for the plot. Depending on the \
	     sample rate or how much history is requested, this array will \
	     contain a chunk of data."]
    pub data: Vec<PlotChannelData>,
}

#[ComplexObject]
impl PlotReplyData {
    pub async fn iso_timestamp(&self) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH
            + Duration::microseconds((self.timestamp * 1_000_000.0) as i64)
    }
}
