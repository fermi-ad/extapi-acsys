use std::{collections::HashSet, marker::PhantomData, pin::Pin, sync::Arc};

use async_graphql::{Context, Error, Object, Result, Subscription};
use async_stream::stream;
use chrono::{TimeZone, Utc};
use futures::future::{self, Either};
use futures_util::{Stream, StreamExt, stream};
use rust_grpc_lib::auth::ForwardedToken;
use rust_grpc_lib::tonic::Status;
use serde::{
    Deserialize, Deserializer,
    de::{self, Visitor},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio_util::io::StreamReader;
use tracing::{error, info, instrument, warn};

use crate::{
    config::ExtapiGlobalConfig,
    g_rpc::{
        clock, devdb,
        proto::services::{
            daq::{self, reading_reply},
            devdb::{PlotConfigResult, plot_config_result},
        },
    },
    graphql::auth_handlers::AuthInfo,
};
// Pull in global types.

use super::types as global;

// Pull in our local types.

pub mod api;
mod datastream;
pub mod types;

use api::DpmApi;

#[cfg(test)]
mod tests;

// Useful function to return the current time as a floating point
// number.

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as f64
        / 1_000_000.0
}

// Converts a gRPC proto::ReadingReply structure into a GraphQL
// global::DataReply object.

fn reading_to_reply(rdg: daq::ReadingReply) -> global::DataReply {
    match rdg.value {
        Some(reading_reply::Value::Readings(rdgs)) => global::DataReply {
            ref_id: rdg.index as i32,
            data: rdgs
                .reading
                .into_iter()
                .map(|v| global::DataInfo {
                    timestamp: v
                        .timestamp
                        .map(|v| {
                            v.seconds as f64 + v.nanos as f64 / 1_000_000_000.0
                        })
                        .unwrap(),
                    result: v.data.map(|v| v.try_into()).unwrap().unwrap(),
                })
                .collect(),
        },
        Some(reading_reply::Value::Status(status)) => global::DataReply {
            ref_id: rdg.index as i32,
            data: vec![global::DataInfo {
                timestamp: now(),
                result: global::DataType::StatusReply(global::StatusReply {
                    status: (status.facility_code + status.status_code * 256)
                        as i16,
                }),
            }],
        },
        None => unreachable!(),
    }
}

fn xlat_reply(e: Result<daq::ReadingReply, Status>) -> global::DataReply {
    match e {
        Ok(e) => reading_to_reply(e),
        Err(e) => {
            warn!("channel error: {}", &e);
            global::DataReply {
                ref_id: -1,
                data: vec![global::DataInfo {
                    timestamp: now(),
                    result: global::DataType::StatusReply(
                        global::StatusReply { status: -1 },
                    ),
                }],
            }
        }
    }
}

// Create a zero-sized struct to attach the GraphQL handlers. The API type
// is a generic parameter so the production build monomorphizes to
// `GrpcDpmApi` with no runtime dispatch; tests substitute a fake.

pub struct ACSysQueries<A: DpmApi> {
    _api: PhantomData<A>,
}

impl<A: DpmApi> Default for ACSysQueries<A> {
    fn default() -> Self {
        Self { _api: PhantomData }
    }
}

// Define the schema's query entry points. Any methods defined in this
// section will appear in the schema.

#[doc = "These queries are used to access accelerator data."]
#[Object]
impl<A: DpmApi> ACSysQueries<A> {
    #[doc = "Retrieve the next data point for the specified devices.

Depending upon the event in the DRF string, the data may come back \
immediately or after a delay."]
    #[instrument(skip(self, ctxt, device_list))]
    async fn accelerator_data(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "An array of device names. The returned values will be \
		    in the same order as specified in this array."
        )]
        device_list: Vec<String>,
    ) -> Result<Vec<global::DataReply>> {
        // Strip any event designation and append the once-immediate.

        let drfs: Vec<_> = device_list
            .iter()
            .map(|v| format!("{}@i", strip_event(v)))
            .collect();

        // Build a set of integers representing the indices of the
        // request. As replies arrive, the corresponding index will be
        // removed from the set. When the set is empty, the stream
        // will close.

        let mut remaining: HashSet<usize> = (0..drfs.len()).collect();

        // Allocate storage for the reply.

        let mut results: Vec<global::DataReply> =
            vec![global::DataReply::default(); drfs.len()];

        let mut s = ctxt
            .data::<A>()?
            .acquire_devices(
                ctxt.data::<AuthInfo>()
                    .ok()
                    .and_then(AuthInfo::token)
                    .as_ref(),
                drfs.clone(),
            )
            .await
            .unwrap()
            .into_inner();

        while let Some(reply) = s.next().await {
            match reply {
                Ok(reply) => {
                    let index = reply.index as usize;

                    results[index] = reading_to_reply(reply);

                    remaining.remove(&index);
                    if remaining.is_empty() {
                        return Ok(results);
                    }
                }
                Err(e) => return Err(Error::new(format!("{}", e).as_str())),
            }
        }
        Err(Error::new("DPM didn't return all data"))
    }

    #[doc = "Retrieve plot configuration(s).

Returns a plot configuration associated with the specified ID. If the \
ID is `null`, all configurations are returned. Both style of requests \
return an array result -- it's just that specifying an ID will return \
an array with 0 or 1 element."]
    #[instrument(skip(self, ctx))]
    async fn plot_configuration(
        &self, ctx: &Context<'_>, id: Option<u32>,
    ) -> Result<Vec<types::PlotConfig>> {
        info!("returning plot configuration(s)");
        let global_config = ctx.data::<Arc<ExtapiGlobalConfig>>()?;
        let token = ctx
            .data_opt::<AuthInfo>()
            .and_then(AuthInfo::token)
            .unwrap_or_default();

        match devdb::get_plot_config(
            global_config.devdb.require()?,
            ForwardedToken::new(token),
            id,
        )
        .await
        {
            Ok(PlotConfigResult {
                result: Some(plot_config_result::Result::Config(config)),
            }) => Ok(config
                .data
                .into_iter()
                .map(|v| types::PlotConfig {
                    config_id: v.id as usize,
                    config_name: v.name.into(),
                    config: v.config.into(),
                })
                .collect()),
            Ok(PlotConfigResult {
                result: Some(plot_config_result::Result::ErrMsg(msg)),
            }) => {
                warn!("{}", msg);
                Err(Error::new(msg))
            }
            Ok(PlotConfigResult { .. }) => {
                warn!("unexpected gRPC reply --- missing result");
                Err(Error::new("unexpected gRPC reply: missing result"))
            }
            Err(e) => {
                warn!("unexpected gRPC reply: {e}");
                Err(Error::new(e.to_string()))
            }
        }
    }

    #[doc = "Obtain the user's last configuration.

If the application saved the user's last plot configuration, this query \
will return it. If there is no configuration for the user, `null` is \
returned. The user's account is retrieved from the authentication token \
that is included in the request."]
    #[instrument(skip(self, ctxt))]
    async fn users_last_configuration(
        &self, ctxt: &Context<'_>,
    ) -> Option<Arc<str>> {
        if let Ok(auth) = ctxt.data::<AuthInfo>() {
            // TEMPORARY: If there isn't a JWT, use the account
            // specified by the caller.

            if let Some(account) = auth.unsafe_account() {
                info!("using account: {:?}", &account);
            }
        }
        warn!("unable to determine user : no config returned");
        None
    }
}

pub struct ACSysMutations<A: DpmApi> {
    _api: PhantomData<A>,
}

impl<A: DpmApi> Default for ACSysMutations<A> {
    fn default() -> Self {
        Self { _api: PhantomData }
    }
}

#[Object]
impl<A: DpmApi> ACSysMutations<A> {
    #[doc = "Sends a setting to a device.

Not all devices can be set -- most are read-only. To be able to set a \
 device, your SSO account must be associated with every device you may \
 want to set."]
    #[instrument(skip(self, ctxt, value))]
    #[graphql(
        deprecation = "Use setDevices, which sets many devices in one call."
    )]
    async fn set_device(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "The device to be set. This parameter should be expressed \
		    as a DRF entity. For instance, for ACNET devices, the \
		    device name should be appended with `.SETTING` or \
		    `.CONTROL`."
        )]
        device: String,
        #[graphql(desc = "The value of the setting.")] value: global::DevValue,
    ) -> Result<global::StatusReply> {
        let token = ctxt.data::<AuthInfo>()?.token();
        let now = tokio::time::Instant::now();
        let result = ctxt
            .data::<A>()?
            .set_device(token, device.clone(), value.into())
            .await;

        info!("done in {} μs", now.elapsed().as_micros());

        match result {
            Ok(status) => Ok(global::StatusReply {
                status: status[0] as i16,
            }),
            Err(e) => Err(Error::new(format!("{}", e).as_str())),
        }
    }

    #[doc = "Sets many devices in a single call.

This replaces ACL's `set_list` and is the batch form of `setDevice`. Each \
 entry carries its own DRF entity and value, and each device gets its own \
 status in the reply, so one rejected device does not fail the whole batch. \
 Not all devices can be set -- most are read-only. To be able to set a \
 device, your SSO account must be associated with every device you set."]
    #[instrument(skip(self, ctxt, settings))]
    async fn set_devices(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "The settings to apply. Each entry is a DRF entity and the \
      value to write to it."
        )]
        settings: Vec<types::DeviceSetting>,
    ) -> Result<Vec<types::SettingResult>> {
        let pairs = types::settings_from_input(&settings).ok_or_else(|| {
            Error::new("setDevices requires at least one setting")
        })?;

        let drfs: Vec<String> =
            settings.iter().map(|s| s.drf.clone()).collect();
        let token = ctxt.data::<AuthInfo>()?.token();
        let now = tokio::time::Instant::now();

        let results = types::apply_settings(
            ctxt.data::<A>()?,
            token,
            pairs,
            drfs,
            |drf, status| types::SettingResult { drf, status },
        )
        .await?;

        info!("done in {} μs", now.elapsed().as_micros());

        Ok(results)
    }

    #[doc = "Sends control command text to one or more devices.

This replaces ACL's `digital_control` and the plain control strings of \
 `set` (`enable`, `disable`, `enable_alarm`, `bypass_alarm`, `enable_abort`, \
 `abort_inhibit`, `enable_display`, `disable_display`, `dc`, `ramp`). Each \
 entry pairs a DRF entity with the control command text; DPM maps the text \
 to the raw value on the device's control property. The ACNET-structure \
 field access (`on`/`off`/`reset`/`positive`/`negative`/`polarity`/ \
 `ramp_mode`/`toggle`/`turn`/`activate`/`deactivate`) is not here -- those \
 are reached through DRF and the JSON-object value union.

NOTE: this mutation is possibly redundant with `setDevices`, since DPM \
 already knows how to translate the command-string argument to the digital \
 control command. It is kept for now and will be revisited in the \
 post-migration cleanup of redundant commands (decision D28)."]
    #[instrument(skip(self, ctxt, requests))]
    async fn digital_control(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "The control requests to apply. Each entry is a DRF entity \
      and the control command text to send to it."
        )]
        requests: Vec<types::DigitalControlRequest>,
    ) -> Result<Vec<types::DigitalControlResult>> {
        let pairs =
            types::control_settings_from_input(&requests).ok_or_else(|| {
                Error::new("digitalControl requires at least one request")
            })?;

        let drfs: Vec<String> =
            requests.iter().map(|r| r.drf.clone()).collect();
        let token = ctxt.data::<AuthInfo>()?.token();
        let now = tokio::time::Instant::now();

        let results = types::apply_settings(
            ctxt.data::<A>()?,
            token,
            pairs,
            drfs,
            |drf, status| types::DigitalControlResult { drf, status },
        )
        .await?;

        info!("done in {} μs", now.elapsed().as_micros());

        Ok(results)
    }

    #[doc = "Add/Update a plot configuration"]
    #[instrument(skip(self, ctx))]
    async fn update_plot_configuration(
        &self, ctx: &Context<'_>, id: Option<usize>, name: String,
        config: String,
    ) -> Result<usize> {
        let global_config = ctx.data::<Arc<ExtapiGlobalConfig>>()?;
        let token = ctx
            .data_opt::<AuthInfo>()
            .and_then(AuthInfo::token)
            .unwrap_or_default();

        devdb::save_plot_config(
            global_config.devdb.require()?,
            ForwardedToken::new(token),
            id,
            name,
            config,
        )
        .await
        .map_err(|e| Error::new(e.to_string()))
    }

    #[doc = "Delete a plot configuration"]
    #[instrument(skip(self, ctx))]
    async fn delete_plot_configuration(
        &self, ctx: &Context<'_>, configuration_id: i32,
    ) -> Result<global::StatusReply> {
        info!("deleting plot configuration {}", configuration_id);
        let global_config = ctx.data::<Arc<ExtapiGlobalConfig>>()?;
        let token = ctx
            .data_opt::<AuthInfo>()
            .and_then(AuthInfo::token)
            .unwrap_or_default();

        match devdb::delete_plot_config(
            global_config.devdb.require()?,
            ForwardedToken::new(token),
            configuration_id,
        )
        .await
        {
            Ok(PlotConfigResult {
                result: Some(plot_config_result::Result::ErrMsg(msg)),
            }) => {
                warn!("{}", msg);
                Err(Error::new(msg))
            }
            Ok(_) => Ok(global::StatusReply { status: 0 }),
            Err(e) => {
                warn!("unexpected gRPC reply: {e}");
                Err(Error::new(e.to_string()))
            }
        }
    }

    #[doc = "Sets the user's default configuration.

The content of the configuration are used to set the default \
configuration for the user. All fields, except the ID and name \
fields, are used. The user's account name is obtained from the \
authentication token that accompanies the request."]
    #[instrument(skip(self, ctxt))]
    async fn users_configuration(
        &self, ctxt: &Context<'_>, _config: Arc<str>,
    ) -> Result<global::StatusReply> {
        if let Ok(auth) = ctxt.data::<AuthInfo>() {
            if let Some(account) = auth.unsafe_account() {
                info!("using account: {:?}", &account);
                Ok(global::StatusReply { status: 0 })
            } else {
                Err(Error::new("unable to verify user credentials"))
            }
        } else {
            Err(Error::new("no user credentials provided"))
        }
    }
}

// Returns the portion of the DRF string that precedes any event
// specification.

fn strip_event(drf: &str) -> &str {
    drf[0..drf.find('@').unwrap_or(drf.len())].trim_end()
}

// Returns the portion of the DRF string that precedes any source
// specification.

fn strip_source(drf: &str) -> &str {
    drf[0..drf.find('<').unwrap_or(drf.len())].trim_end()
}

// Returns the device name but stripping off any trailing DRF
// fields. This is a weak form of extracting; we should really have a
// DRF parser.

fn device_name(drf: &str) -> &str {
    drf[0..drf.find(['@', '<']).unwrap_or(drf.len())].trim_end()
}

// Adds an event specification to a device name to create a DRF
// specification. If the `event` parameter is `None`, the `delay`
// parameter represents the periodic sample time, in microseconds. If
// an event is specified, the delay represents the millisecond delay
// after the event to do the sample.

fn add_event(
    delay: Option<usize>, event: Option<u8>,
) -> impl Fn(&str) -> String {
    let event = match (delay, event) {
        (_, None) => {
            format!("p,{}u", delay.filter(|v| *v > 0).unwrap_or(1_000_000))
        }
        (None, Some(e)) => format!("e,{:X},e", e),
        (Some(d), Some(e)) => format!("e,{:X},e,{}", e, (d + 500) / 1_000),
    };

    // If we're using the faked sources, we still need to reserve the
    // slot in the array of devices. So we insert a DRF string that
    // uses the "never" event.

    move |device| format!("{device}@{}", event)
}

// These type aliases are used for the public Subscription API.
// The streams use Either combinators internally to avoid heap allocations,
// but these are boxed at the public API boundary since async_graphql
// requires concrete trait object types.
type DataStream = Pin<Box<dyn Stream<Item = global::DataReply> + Send>>;
type PlotStream = Pin<Box<dyn Stream<Item = types::PlotReplyData> + Send>>;

struct TimeBounds {
    pub end: Option<f64>,
    pub start: Option<f64>,
}

// Represents a single PV data point (event)

/// Custom deserializer that converts JSON values directly to Vec<f64> or a
/// scalar, avoiding intermediate Value allocations. This allows us to parse
/// arrays directly to f64 without heap overhead from Value enum wrappers.
fn deserialize_archiver_value<'de, D>(
    deserializer: D,
) -> Result<ArchiverValue, D::Error>
where
    D: Deserializer<'de>,
{
    struct ArchiverValueVisitor;

    impl<'de> Visitor<'de> for ArchiverValueVisitor {
        type Value = ArchiverValue;

        fn expecting(
            &self, formatter: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            formatter.write_str("a number or array of numbers")
        }

        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(ArchiverValue::Scalar(v as f64))
        }

        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(ArchiverValue::Scalar(v as f64))
        }

        fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(ArchiverValue::Scalar(v))
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: de::SeqAccess<'de>,
        {
            let mut array = Vec::new();
            while let Some(val) = seq.next_element::<serde_json::Number>()? {
                if let Some(f) = val.as_f64() {
                    array.push(f);
                }
            }
            Ok(ArchiverValue::Array(array))
        }
    }

    deserializer.deserialize_any(ArchiverValueVisitor)
}

/// Optimized representation of archiver event values.
/// Stores either a scalar f64 or an array of f64s, avoiding Value enum overhead.
#[derive(Debug)]
enum ArchiverValue {
    Scalar(f64),
    Array(Vec<f64>),
}

#[derive(Debug, Deserialize)]
struct ArchiverEvent {
    pub secs: i64,
    pub nanos: u32,
    #[serde(deserialize_with = "deserialize_archiver_value")]
    pub val: ArchiverValue,
}

pub struct ACSysSubscriptions<A: DpmApi> {
    _api: PhantomData<A>,
}

impl<A: DpmApi> Default for ACSysSubscriptions<A> {
    fn default() -> Self {
        Self { _api: PhantomData }
    }
}

// Converts an f64 representing time since the epoch into an RFC
// 3339 string.

fn to_iso(timestamp_f64: f64) -> String {
    let seconds = timestamp_f64.trunc() as i64;
    let nanoseconds = {
        let nanos = (timestamp_f64.fract() * 1_000_000_000.0).round() as i64;
        let nanos = nanos.clamp(0, 999_999_999);
        nanos as u32
    };
    let datetime_utc = Utc
        .timestamp_opt(seconds, nanoseconds)
        .earliest()
        .unwrap_or_else(|| {
            Utc.timestamp_millis_opt(0).unwrap() // Default to epoch start
        });

    datetime_utc.format("%Y-%m-%dT%H:%M:%S.%fZ").to_string()
}

fn transform_event(event: ArchiverEvent) -> global::DataReply {
    let timestamp = event.secs as f64 + (event.nanos as f64 / 1_000_000_000.0);
    let result = match event.val {
        ArchiverValue::Array(arr) => {
            global::DataType::ScalarArray(global::ScalarArray {
                scalar_array_value: arr,
            })
        }
        ArchiverValue::Scalar(scalar) => {
            global::DataType::Scalar(global::Scalar {
                scalar_value: scalar,
            })
        }
    };

    global::DataReply {
        ref_id: 0,
        data: vec![global::DataInfo { timestamp, result }],
    }
}

// Private methods used by subscriptions.

impl<A: DpmApi> ACSysSubscriptions<A> {
    // Returns a stream of live data for a list of devices. If an
    // end-time is specified, the stream will end once it is reached.

    async fn live_data(
        ctxt: &Context<'_>, drfs: &[String], start_time: f64,
    ) -> Result<impl Stream<Item = global::DataReply> + Send + 'static + Unpin>
    {
        // Strip any source designation and append the once-immediate.

        let processed_drfs: Vec<_> =
            drfs.iter().map(|v| strip_source(v).into()).collect();

        // Make the gRPC data request to DPM.

        match ctxt
            .data::<A>()?
            .acquire_devices(
                ctxt.data::<AuthInfo>()
                    .ok()
                    .and_then(AuthInfo::token)
                    .as_ref(),
                processed_drfs,
            )
            .await
        {
            Ok(s) => Ok(tokio_stream::StreamExt::filter_map(
                s.into_inner(),
                move |v| {
                    let mut reply = xlat_reply(v);
                    let idx = reply.data[..]
                        .partition_point(|info| info.timestamp < start_time);

                    reply.data.drain(..idx);
                    if reply.data.is_empty() {
                        None
                    } else {
                        Some(reply)
                    }
                },
            )),
            Err(e) => Err(Error::new(format!("{}", e))),
        }
    }

    // Reads a chunked HTTP response until it finds the "data" key.
    // Once that's found, it advances the stream up to, and including,
    // the first '[' so that it's pointing to the first object in the
    // array.

    async fn seek_to_data_array<R: tokio::io::AsyncBufRead + Unpin>(
        r: &mut R,
    ) -> std::io::Result<()> {
        const KEY: &[u8] = b"\"data\"";

        // First find the key.

        loop {
            let buf = r.fill_buf().await?;

            if buf.is_empty() {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }

            if let Some(pos) = buf.windows(KEY.len()).position(|w| w == KEY) {
                r.consume(pos + KEY.len());
                break;
            }

            let len = buf.len();

            r.consume(len.saturating_sub(KEY.len()));
        }

        // Now find the next '[' character.

        loop {
            if r.read_u8().await? == b'[' {
                break;
            }
        }

        Ok(())
    }

    async fn extract_next_object<R: tokio::io::AsyncBufRead + Unpin>(
        r: &mut R,
    ) -> std::io::Result<Option<Vec<u8>>> {
        let mut obj_bytes = Vec::new();
        let mut brace_count = 0;
        let mut in_object = false;

        loop {
            let buf = r.fill_buf().await?;

            if buf.is_empty() {
                return Ok(None);
            }

            for (i, &b) in buf.iter().enumerate() {
                if !in_object {
                    if b == b'{' {
                        in_object = true;
                        brace_count = 1;
                        obj_bytes.push(b);
                    } else if b == b']' {
                        return Ok(None); // End of the data array
                    }
                    // Skip commas/whitespace
                    continue;
                }

                obj_bytes.push(b);

                if b == b'{' {
                    brace_count += 1;
                } else if b == b'}' {
                    brace_count -= 1;
                    if brace_count == 0 {
                        r.consume(i + 1);
                        return Ok(Some(obj_bytes));
                    }
                }
            }

            let len = buf.len();

            r.consume(len);
        }
    }

    #[instrument(name = "EPICS_ARCH", skip(device, start_time, end_time))]
    async fn epics_archived_data(
        device: &str, start_time: f64, end_time: f64,
    ) -> Result<impl Stream<Item = global::DataReply> + Send + 'static + Unpin>
    {
        const BASE_URL: &str =
            "http://archiver1.fnal.gov:17668/retrieval/data/getData.json";

        let request_url = format!(
            "{}?pv={}&from={}&to={}",
            BASE_URL,
            device_name(device),
            to_iso(start_time.min(end_time)),
            to_iso(end_time.max(start_time))
        );
        let response = reqwest::get(request_url).await?.error_for_status()?;

        let byte_stream = response
            .bytes_stream()
            .map(|res| res.map_err(std::io::Error::other));

        let reader = BufReader::new(StreamReader::new(byte_stream));

        let strm =
            stream::unfold((reader, false), |(mut r, ready)| async move {
                // SEEK PHASE: Only runs once

                if !ready && Self::seek_to_data_array(&mut r).await.is_err() {
                    return None;
                }

                // PARSE PHASE: Extract one object from the array

                match Self::extract_next_object(&mut r).await {
                    Ok(Some(bytes)) => {
                        match serde_json::from_slice::<ArchiverEvent>(&bytes) {
                            Ok(item) => {
                                Some((transform_event(item), (r, true)))
                            }
                            Err(e) => {
                                error!(
				    "failed to deserialize archiver data: {e}, offending bytes: {}",
				    String::from_utf8_lossy(&bytes)
				);
                                None
                            }
                        }
                    }
                    _ => None,
                }
            })
            .boxed();

        Ok(datastream::group_scalars::<500, _>(strm))
    }

    // Returns a stream containing archived data for a device.

    #[instrument(name = "ACNET_ARCH", skip(ctxt, device, start_time, end_time))]
    async fn archived_data(
        ctxt: &Context<'_>, device: &str, start_time: f64, end_time: f64,
    ) -> Result<impl Stream<Item = global::DataReply> + Send + 'static + Unpin>
    {
        // If the device has a subscript, then the client wants
        // archived data for an array device. Due to quirks in the
        // array data logger, we can't specify the subscript or event.

        let device = if device.find('[').is_some() {
            device_name(device)
        } else {
            strip_source(device)
        };

        // Build the DRF string needed for the archived data.

        let drf = format!(
            "{}<-LOGGER:{}:{}",
            device,
            (start_time * 1_000.0) as u128,
            (end_time * 1_000.0) as u128
        );

        // Make the gRPC data request to DPM.

        match ctxt
            .data::<A>()?
            .acquire_devices(
                ctxt.data::<AuthInfo>()
                    .ok()
                    .and_then(AuthInfo::token)
                    .as_ref(),
                vec![drf],
            )
            .await
        {
            Ok(s) => Ok(datastream::as_archive_stream(
                tokio_stream::StreamExt::map(s.into_inner(), xlat_reply),
            )),
            Err(e) => Err(Error::new(format!("{}", e).as_str())),
        }
    }

    // A helper method to handle plots that request continuous data.

    async fn handle_continuous(
        &self, ctxt: &Context<'_>, drfs: Vec<String>,
        _window_size: Option<usize>, n_acquisitions: Option<usize>,
        time_bounds: TimeBounds, x_axis_index: Option<usize>,
    ) -> Result<PlotStream> {
        let now = now();
        let mut reply = types::PlotReplyData {
            plot_id: "demo".into(),
            timestamp: now,
            trigger_timestamp: None,
            data: drfs
                .iter()
                .map(|_| types::PlotChannelData {
                    channel_rate: "Unknown".into(),
                    channel_units: "V".into(),
                    status_string: None,
                    channel_status: 0,
                    channel_data: vec![],
                })
                .collect(),
        };

        let strm = self
            .accelerator_data(
                ctxt,
                drfs.clone(),
                time_bounds.start,
                time_bounds.end,
                Some(false),
            )
            .await?;
        // When an x-axis device is in play, a chunk may fail
        // validation (bad status or a non-Scalar reading). `Step`
        // lets the combinator chain below distinguish "not ready
        // yet" from "ready to send" from "fatal error -- close the
        // stream", since `filter_map` alone can only skip or forward
        // an item and can't terminate the stream early.

        enum Step {
            Skip,
            Item(types::PlotReplyData),
            Stop,
        }

        let s = strm
            .map(move |mut e: global::DataReply| {
                // If the data consists of a single value that's a
                // status, it gets moved to the packet level status
                // field.

                if let &mut [
                    global::DataInfo {
                        result: global::DataType::StatusReply(ref v),
                        ..
                    },
                ] = &mut e.data[..]
                {
                    reply.data[e.ref_id as usize].channel_status = v.status;
                } else {
                    // Take all the points from the current reply and
                    // extend the outgoing data.

                    reply.data[e.ref_id as usize]
                        .channel_data
                        .append(&mut e.data);
                }

                // If we have data (or status) for every channel, we
                // can determine what needs to be sent to the client.

                if reply.data.iter().all(|e| {
                    e.channel_status != 0 || !e.channel_data.is_empty()
                }) {
                    let mut temp = types::PlotReplyData {
                        plot_id: "demo".into(),
                        timestamp: now,
                        trigger_timestamp: None,
                        data: reply
                            .data
                            .iter()
                            .map(|e| types::PlotChannelData {
                                channel_rate: "Unknown".into(),
                                channel_units: e.channel_units.clone(),
                                status_string: None,
                                channel_status: e.channel_status,
                                channel_data: vec![],
                            })
                            .collect(),
                    };

                    std::mem::swap(&mut temp, &mut reply);

                    if let Some(idx) = x_axis_index {
                        match Self::apply_x_axis(&mut temp, idx) {
                            Ok(()) => Step::Item(temp),
                            Err(msg) => {
                                error!("x-axis channel error: {msg}");
                                Step::Stop
                            }
                        }
                    } else {
                        Step::Item(temp)
                    }
                } else {
                    Step::Skip
                }
            })
            .take_while(|step| future::ready(!matches!(step, Step::Stop)))
            .filter_map(|step| {
                future::ready(match step {
                    Step::Item(d) => Some(d),
                    _ => None,
                })
            });

        if let Some(n) = n_acquisitions.map(|v| v.max(1)) {
            Ok(Box::pin(s.take(n)) as PlotStream)
        } else {
            Ok(Box::pin(s) as PlotStream)
        }
    }

    // This method is used to drop all points before a given timestamp.
    // This is used when we get a known timestamp, but haven't seen the
    // event of interest yet.

    fn flush(buf: &mut types::PlotReplyData, ts: f64) {
        for chan in buf.data.iter_mut() {
            let idx = chan.channel_data.partition_point(|v| v.timestamp < ts);

            chan.channel_data.drain(0..idx);
        }
        buf.trigger_timestamp = None;
    }

    // Removes the x-axis device's channel from `reply` and uses its
    // scalar readings, positionally, to overwrite the `timestamp`
    // field of every remaining channel's readings. This implements
    // the `chXAxis` feature of `startPlot`, where one device's
    // readings are used as the X-axis values for the rest of the
    // devices instead of the wall-clock timestamp.
    //
    // The x-axis device must report a healthy status and every one
    // of its readings must be a `Scalar`; any violation returns an
    // `Err` describing the problem, which the caller should treat as
    // fatal for the subscription. If a channel's reading count
    // doesn't match the x-axis device's, the channel is truncated to
    // the shorter length and a warning is logged.

    fn apply_x_axis(
        reply: &mut types::PlotReplyData, idx: usize,
    ) -> std::result::Result<(), String> {
        let x_chan = reply.data.remove(idx);

        if x_chan.channel_status != 0 {
            return Err(format!(
                "x-axis device returned a bad status: {}",
                x_chan.channel_status
            ));
        }

        let mut x_values = Vec::with_capacity(x_chan.channel_data.len());

        for info in x_chan.channel_data {
            match info.result {
                global::DataType::Scalar(global::Scalar { scalar_value }) => {
                    x_values.push(scalar_value)
                }
                other => {
                    return Err(format!(
                        "x-axis device must return Scalar readings, got: {other:?}"
                    ));
                }
            }
        }

        for chan in reply.data.iter_mut() {
            if chan.channel_data.len() != x_values.len() {
                warn!(
                    "x-axis channel length ({}) doesn't match device \
       channel length ({}); truncating to the shorter",
                    x_values.len(),
                    chan.channel_data.len()
                );
                chan.channel_data.truncate(x_values.len());
            }

            for (data, &x) in chan.channel_data.iter_mut().zip(x_values.iter())
            {
                data.timestamp = x;
            }
        }

        Ok(())
    }

    fn prep_outgoing(
        remaining: &mut types::PlotReplyData, out: &mut types::PlotReplyData,
        ev_ts: f64, ts: f64,
    ) {
        // "zip" together the vectors containing the devices' data. We want
        // to handle the two buffers together and this guarantees we're
        // handling the proper pairs.

        for (out_chan, rem_chan) in
            out.data.iter_mut().zip(remaining.data.iter_mut())
        {
            let idx =
                out_chan.channel_data.partition_point(|v| v.timestamp < ts);

            rem_chan.channel_data.clear();
            rem_chan
                .channel_data
                .extend(out_chan.channel_data.drain(idx..));

            out_chan.channel_data.retain(|v| {
                !matches!(v.result, global::DataType::StatusReply(_))
            });

            for out_data in out_chan.channel_data.iter_mut() {
                out_data.timestamp -= ev_ts;
            }
        }
        out.trigger_timestamp = Some(ev_ts)
    }

    // A helper method to handle plots that want to sync their data to
    // a clock event.

    async fn handle_triggered(
        &self, ctxt: &Context<'_>, drfs: Vec<String>, trigger_event: u8,
        start_time: Option<f64>, end_time: Option<f64>,
        x_axis_index: Option<usize>,
    ) -> Result<PlotStream> {
        let global_config = ctxt.data::<Arc<ExtapiGlobalConfig>>()?;
        let token = ctxt
            .data_opt::<AuthInfo>()
            .and_then(AuthInfo::token)
            .unwrap_or_default();
        // This is an empty reply. It is the starting point that is used
        // to accumulate when the event fires.

        let template = types::PlotReplyData {
            plot_id: "demo".into(),
            timestamp: now(),
            trigger_timestamp: None,
            data: drfs
                .iter()
                .map(|_| types::PlotChannelData {
                    channel_rate: "Unknown".into(),
                    channel_units: "V".into(),
                    status_string: None,
                    channel_status: 0,
                    channel_data: vec![],
                })
                .collect(),
        };

        // Subscribe for clock events. Along with the trigger event, we
        // also subscribe to the $0F event. We do this because we don't
        // know when the next trigger event is going to occur. However,
        // the $0F happens at 15Hz and we can use its timestamp to know
        // whether we can forward the accumulated data (since we know
        // the next trigger event will have a higher timestamp than the
        // currently received $0F.)

        let clock_list: &[i32] = if trigger_event != 0x0f {
            &[0x0f, trigger_event as i32]
        } else {
            &[0x0f]
        };
        let mut tclk = clock::subscribe(
            global_config.clock.require()?,
            ForwardedToken::new(token),
            clock_list,
        )
        .await?
        .into_inner();
        let mut dev_data = self
            .accelerator_data(
                ctxt,
                drfs.clone(),
                start_time,
                end_time,
                Some(false),
            )
            .await?;

        #[rustfmt::skip]
        let strm = stream! {
	    let mut event_time: Option<f64> = None;
	    let mut outgoing = template.clone();
	    let mut divisor = 0;

	    // Infinitely loop until one of the streams has an error or
	    // the client cancels the subscription.

	    loop {
		tokio::select! {
		    opt_rdg = dev_data.next() => {
			if let Some(mut rdg) = opt_rdg {
			    outgoing.data[rdg.ref_id as usize].channel_data.append(&mut rdg.data)
			} else {
			    error!("data stream closed");
			    break
			}
		    }

		    // If we receive a tclk event, we need to process our
		    // accumulated data.

		    opt_ev = tclk.next() => {
			if let Some(Ok(ei)) = opt_ev {
			    let triggered = ei.event == (trigger_event as i32);
			    let ts = ei.stamp.unwrap();
			    let ts = ts.seconds as f64 + ts.nanos as f64
				/ 1_000_000_000.0;

			    // If the event time is `None`, we haven't seen
			    // a trigger yet. In this case, we throw away
			    // all the data with a timestamp less than this
			    // clock's.

			    if let Some(ev_ts) = event_time {
			 if triggered || divisor == 0 {
			     // Process the outgoing reply. Any data
			     // with a timestamp later than `ts` is
			     // saved in `remaining`.

			     let mut remaining = template.clone();

			     Self::prep_outgoing(
			  &mut remaining,
			  &mut outgoing,
			  ev_ts,
			  ts
			     );

			     // If an x-axis device was specified,
			     // replace the timestamps of the other
			     // channels with its scalar readings. A
			     // validation failure here is fatal for
			     // the subscription.

			     if let Some(idx) = x_axis_index
			  && let Err(msg) = Self::apply_x_axis(&mut outgoing, idx) {
			      error!("x-axis channel error: {msg}");
			      break
			     }

			     // If there's any data ready to go out,
			     // send it.

			     if outgoing
			  .data
			  .iter()
			  .any(|v| !v.channel_data.is_empty()) {
			  yield outgoing;
			     }

			     // The remaining data becomes the new,
			     // outgoing reply.

			     outgoing = remaining;
				}
			    } else {
				Self::flush(&mut outgoing, ts)
			    }

			    // If it's our trigger event, update the time.

			    if triggered {
				event_time = Some(ts);
			    }

			    // If it's the 15 Hz event, update the divisor.

			    if ei.event == 0x0f {
				divisor = (divisor + 1) % 5;
			    }
			} else {
			    error!("clock stream failed : {:?}", opt_ev);
			    break
			}
		    }
		}
	    }
	};

        Ok(Box::pin(strm) as PlotStream)
    }
}

#[Subscription]
impl<A: DpmApi> ACSysSubscriptions<A> {
    #[doc = "Retrieve data from accelerator devices.

Accepts a list of DRF strings and streams the resulting data. The \
`start_time` and `end_time` parameters determine the range in which \
data should be returned for the device(s). Dates in the past will \
retrieve data from archivers and dates in the future will return \
live data."]
    #[instrument(skip(self, ctxt, drfs, validate_timestamp))]
    async fn accelerator_data(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "A array of DRF strings. Each entry of the returned stream \
		    will have a index to associate the reading with the DRF \
		    that started it."
        )]
        drfs: Vec<String>,
        #[graphql(
            desc = "The stream will return device data starting at this \
		    timestamp -- represented as seconds since Jan 1st, \
		    1970 UTC. If the control system cannot find data at \
		    the actual timestamp, it will return the oldest data \
		    it has that's greater then the timestamp. If this \
		    parameter is `null`, it will simply return live data."
        )]
        start_time: Option<f64>,
        #[graphql(
            desc = "The stream will close once the device data's timestamp \
		    reaches this value -- represented as seconds since Jan \
		    1st, 1970 UTC. This parameter must be greater than the \
		    `startTime` parameter. If this parameter is `null`, the \
		    stream will return live data until the client closes it."
        )]
        end_time: Option<f64>,
        #[graphql(desc = "If `true`, data points won't be returned if their \
		   timestamp is deemed \"invalid\". Right now, this test \
		   is only done on live data and the condition is that \
		   live data timestamps must be greater than the time of \
		   the request. If the `start_time` would require archived \
		   data to be included, then timestamp validation is always \
		   done.")]
        validate_timestamp: Option<bool>,
    ) -> Result<DataStream> {
        // TEMPORARY: The validate_timestamp parameter shouldn't be an
        // Option. We're doing it right now so it's backward compatible
        // with the version of `-core` that's out there. If not provided,
        // we default to `false`.

        let validate_timestamp = validate_timestamp.unwrap_or(false);

        let total = drfs.len() as i32;
        let now = now();
        let need_live = end_time.map(|v| v >= now).unwrap_or(true);
        let archived_start = start_time.filter(|v| *v <= now);
        let archived_end = end_time.map(|v| v.min(now)).unwrap_or(now);

        // The starting timestamp for live data is a little complicated.
        // Timestamp validation is currently intended to prevent
        // duplicates from the archived data and the live data (as we
        // switch from one source to the other.)
        //
        // If we have archived data, we always check the timestamp. If we
        // only have live data, then the caller can opt-in for checking
        // timestamps.
        //
        // We "turn off" checking the timestamp by setting the cut-off
        // time to be the EPOCH (i.e. 0.0).

        let start_live = start_time
            .map(|v| {
                if v > now || validate_timestamp {
                    v
                } else {
                    0.0
                }
            })
            .unwrap_or_else(|| if validate_timestamp { now } else { 0.0 });

        // If we need live data, start the collection now. This gives some
        // time for the data to also be saved in a data logger.

        let s_live = if need_live {
            Some(Self::live_data(ctxt, &drfs, start_live).await?)
        } else {
            None
        };

        // Build up the set of streams that will return archived data.

        let s_archived = if let Some(st) = archived_start {
            let mut streams = tokio_stream::StreamMap::new();

            // Since each device is its own stream, all the ref_ids will
            // be zero. The `.enumerate()` method is used to associate the
            // correct ref ID with the stream.

            for (ref_id, drf) in drfs.into_iter().enumerate() {
                let epics_result =
                    Self::epics_archived_data(&drf, st, archived_end).await;
                let actual = match epics_result {
                    Ok(epics) => Either::Left(epics),
                    Err(_) => {
                        let acnet =
                            Self::archived_data(ctxt, &drf, st, archived_end)
                                .await?;

                        Either::Right(acnet)
                    }
                };

                streams.insert(ref_id as i32, actual);
            }

            // Modify incoming DataReplies by updating their ref IDs.

            Some(tokio_stream::StreamExt::map(streams, |mut v| {
                v.1.ref_id = v.0;
                v.1
            }))
        } else {
            None
        };

        Ok(Box::pin(datastream::end_stream_at(
            datastream::merge(s_archived, s_live),
            total,
            end_time,
        )) as DataStream)
    }

    #[allow(clippy::too_many_arguments)]
    #[doc = "Retrieve correlated plot data.

This query sets up a request which returns a stream of data, presumably \
used for plotting. Unlike the `acceleratorData` query, this stream \
returns data for all the devices in one reply. Since the data is \
correlated, all the devices are collected on the same event.

If `chXAxis` is specified, it names a device whose readings are used \
as the X-axis values for every device in `drfList`, in place of the \
usual wall-clock timestamp. The `chXAxis` device must return `Scalar` \
readings; any other type terminates the subscription with an error. \
Its readings are correlated positionally with each other device's \
readings (the Nth reading of the x-axis device replaces the timestamp \
of the Nth reading of each other device). The `chXAxis` device itself \
is not included in the returned `data` array."]
    #[instrument(skip(self, ctxt, drf_list))]
    async fn start_plot(
        &self, ctxt: &Context<'_>,
        #[graphql(
            desc = "List of DRF strings that indicate the devices and return \
		    rates in which the client is interested."
        )]
        drf_list: Vec<String>,
        #[graphql(
            desc = "Indicates how much data the client is able to display. \
		    If the plot generates more points than this window, the \
		    service will decimate the data set to fit. The data is \
		    first filtered by the `xMin` and `xMax` parameters before \
		    being decimated. If this parameter is `null`, all data \
		    will be returned."
        )]
        window_size: Option<usize>,
        #[graphql(
            desc = "The number of waveforms to return. If omitted, the \
		    service will return waveforms until the client cancels \
		    the subscription."
        )]
        n_acquisitions: Option<usize>,
        #[graphql(
            desc = "If `triggerEvent` is null, this parameter specifies the \
		    delay, in microseconds, between points in a waveform. If \
		    a trigger event is specified, then this specifies the \
		    delay after the event when the signal should be sampled. \
		    If this parameter is null, then there will be no delay \
		    after a trigger event or a 1 Hz sample rate will be used."
        )]
        update_delay: Option<usize>,
        #[graphql(
            desc = "The number of waveforms to return. If omitted, the \
		    service will return waveforms until the client cancels \
		    the subscription."
        )]
        trigger_event: Option<u8>,
        #[graphql(
            desc = "Minimum timestamp. DEPRECATED: This does nothing. Still in spec for backwards compatibility. "
        )]
        _x_min: Option<f64>,
        #[graphql(
            desc = "Maximum timestamp. DEPRECATED: This does nothing. Still in spec for backwards compatibility. "
        )]
        _x_max: Option<f64>,
        start_time: Option<f64>, end_time: Option<f64>,
        _sample_on_event: Option<u8>,
        #[graphql(
            desc = "The name of a device whose readings are used as the \
      X-axis values for every device in `drfList`, in place \
      of the timestamp. The device must return `Scalar` \
      readings; any other type terminates the subscription \
      with an error. If this parameter is `null`, the \
      timestamp is used as the X-axis, as usual."
        )]
        ch_x_axis: Option<String>,
        _waveform_duration: Option<f64>,
    ) -> Result<PlotStream> {
        // Add the periodic rate to each of the device names after stripping
        // any event specifier.

        let event = add_event(update_delay, None);
        let mut drfs: Vec<_> =
            drf_list.iter().map(|v| event(strip_event(v))).collect();

        // If an x-axis device was specified, append it to the end of
        // the device list so it's acquired along with the rest. Its
        // index is recorded so the handlers can strip it from the
        // outgoing replies and use its readings as the X-axis.

        let x_axis_index = ch_x_axis.as_deref().map(|device| {
            drfs.push(event(strip_event(device)));
            drfs.len() - 1
        });

        if let Some(event) = trigger_event {
            self.handle_triggered(
                ctxt,
                drfs,
                event,
                start_time,
                end_time,
                x_axis_index,
            )
            .await
        } else {
            self.handle_continuous(
                ctxt,
                drfs,
                window_size,
                n_acquisitions,
                TimeBounds {
                    start: start_time,
                    end: end_time,
                },
                x_axis_index,
            )
            .await
        }
    }
}
