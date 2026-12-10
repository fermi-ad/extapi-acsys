use std::{collections::HashSet, pin::Pin, sync::Arc, time::Duration};

use async_graphql::{Context, Error, Object, Result, Subscription};
use async_stream::stream;
use chrono::{TimeZone, Utc};
use futures::future::{self, Either};
use futures_util::{Stream, StreamExt, stream};
use rust_grpc_lib::auth::ForwardedToken;
use serde::{
    Deserialize, Deserializer,
    de::{self, Visitor},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio_util::{io::StreamReader, sync::CancellationToken};
use tonic::Status;
use tracing::{error, info, instrument, warn};

use crate::{
    config::ExtapiGlobalConfig,
    g_rpc::{
        clock, devdb,
        dpm::{self, Connection},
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

mod data_stream;
pub mod types;

use data_stream::DataReplyResult;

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
//
// This can fail: a reading's `data` payload may carry a device type
// that `DataType::try_from` doesn't (yet) translate, or a reading may
// be missing its timestamp entirely. Both are malformed-payload
// conditions from the upstream service, not bugs we can recover from
// locally, so we report them as a `DataReplyResult::Err` instead of
// panicking the whole subscription task (as a `.unwrap()` would).

fn reading_to_reply(rdg: daq::ReadingReply) -> DataReplyResult {
    match rdg.value {
        Some(reading_reply::Value::Readings(rdgs)) => {
            let ref_id = rdg.index as i32;
            let data = rdgs
                .reading
                .into_iter()
                .map(|v| {
                    let timestamp = v
                        .timestamp
                        .map(|v| {
                            v.seconds as f64 + v.nanos as f64 / 1_000_000_000.0
                        })
                        .ok_or_else(|| {
                            Error::new("reading is missing a timestamp")
                        })?;
                    let result: global::DataType = v
                        .data
                        .ok_or_else(|| Error::new("reading has no data"))?
                        .try_into()
                        .map_err(|e: std::io::Error| {
                            Error::new(e.to_string())
                        })?;

                    Ok(global::DataInfo { timestamp, result })
                })
                .collect::<Result<Vec<_>, Error>>()?;

            Ok(global::DataReply { ref_id, data })
        }
        Some(reading_reply::Value::Status(status)) => Ok(global::DataReply {
            ref_id: rdg.index as i32,
            data: vec![global::DataInfo {
                timestamp: now(),
                result: global::DataType::StatusReply(global::StatusReply {
                    status: (status.facility_code + status.status_code * 256)
                        as i16,
                }),
            }],
        }),
        None => Err(Error::new("DPM reply is missing its value payload")),
    }
}

// Converts a gRPC `Result<ReadingReply, Status>` into our pipeline's
// `Result<DataReply, Error>`. A transport-level `Status` returned by
// the gRPC stream means the upstream connection has failed (and, in
// practice, has already closed); we propagate it as a real GraphQL
// error instead of fabricating an in-band `StatusReply` data point,
// so that every stage downstream can detect the failure and shut
// down cleanly instead of silently swallowing it. A malformed-but-
// successfully-received reply is handled the same way via
// `reading_to_reply`.

fn xlat_reply(e: Result<daq::ReadingReply, Status>) -> DataReplyResult {
    e.map_err(|e| {
        warn!("channel error: {}", &e);
        Error::new(format!("device data channel error: {e}"))
    })
    .and_then(reading_to_reply)
}

// Drops every `DataInfo` in a live-data reply whose timestamp
// predates `start_time` (used by `connect_live` to suppress
// duplicates when the live leg's start is ahead of "now" -- see
// `live_data`). If every point is trimmed away, the whole item is
// dropped (`None`) instead of being forwarded as an empty reply.
//
// `StatusReply` points are always kept regardless of their
// timestamp: they carry a synthetic `now()` stamp (see
// `reading_to_reply`) rather than a real data timestamp, so a future
// `start_time` would otherwise always trim them away -- and since
// DPM never sends a second reply for an index once it has returned a
// status, that would silently turn a reported error into a quiet
// stream close. This mirrors the same exemption
// `DataMerge::filter_and_update_latest` applies one stage downstream.
fn trim_stale_live_data(
    reply: DataReplyResult, start_time: f64,
) -> Option<DataReplyResult> {
    match reply {
        // A transport-level error must be forwarded immediately so
        // the client sees it -- never filtered out.
        Err(e) => Some(Err(e)),
        Ok(mut reply) => {
            let idx = reply.data[..].partition_point(|info| {
                info.timestamp < start_time
                    && !matches!(info.result, global::DataType::StatusReply(_))
            });

            reply.data.drain(..idx);
            if reply.data.is_empty() {
                None
            } else {
                Some(Ok(reply))
            }
        }
    }
}

// Create a zero-sized struct to attach the GraphQL handlers.

#[derive(Default)]
pub struct ACSysQueries;

// Define the schema's query entry points. Any methods defined in this
// section will appear in the schema.

#[doc = "These queries are used to access accelerator data."]
#[Object]
impl ACSysQueries {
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

        let mut s = dpm::acquire_devices(
            ctxt.data::<Connection>()?,
            ctxt.data::<AuthInfo>()
                .ok()
                .and_then(AuthInfo::token)
                .as_ref(),
            drfs,
        )
        .await
        .map_err(|e| Error::new(format!("{}", e).as_str()))?
        .into_inner();

        while let Some(reply) = s.next().await {
            let reply =
                reply.map_err(|e| Error::new(format!("{}", e).as_str()))?;
            let index = reply.index as usize;

            results[index] = reading_to_reply(reply)?;

            remaining.remove(&index);
            if remaining.is_empty() {
                return Ok(results);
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

#[derive(Default)]
pub struct ACSysMutations;

#[Object]
impl ACSysMutations {
    #[doc = "Sends a setting to a device.

Not all devices can be set -- most are read-only. To be able to set a \
device, your SSO account must be associated with every device you may \
want to set."]
    #[instrument(skip(self, ctxt, value))]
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
        let result = dpm::set_device(
            ctxt.data::<Connection>()?,
            token,
            device.clone(),
            value.into(),
        )
        .await;

        info!("done in {} μs", now.elapsed().as_micros());

        result
            .map(|status| global::StatusReply {
                status: status[0] as i16,
            })
            .map_err(|e| Error::new(format!("{}", e).as_str()))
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
        ctxt.data::<AuthInfo>()
            .map_err(|_| Error::new("no user credentials provided"))?
            .unsafe_account()
            .map(|account| {
                info!("using account: {:?}", &account);
                global::StatusReply { status: 0 }
            })
            .ok_or_else(|| Error::new("unable to verify user credentials"))
    }
}

fn match_portion(drf: &str, delimiter: char) -> &str {
    drf[0..drf.find(delimiter).unwrap_or(drf.len())].trim_end()
}

// Returns the portion of the DRF string that precedes any event
// specification.

fn strip_event(drf: &str) -> &str {
    match_portion(drf, '@')
}

// Returns the portion of the DRF string that precedes any source
// specification.

fn strip_source(drf: &str) -> &str {
    match_portion(drf, '<')
}

// Returns the device name but stripping off any trailing DRF
// fields. This is a weak form of extracting; we should really have a
// DRF parser.

fn device_name(drf: &str) -> &str {
    match_portion(strip_event(drf), '<')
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

    move |device| format!("{device}@{}", event)
}

// These type aliases are used for the public Subscription API. The
// streams use `Either` combinators internally to avoid heap
// allocations, but are boxed at this public boundary since
// async_graphql requires concrete trait object types.
//
// Every item is a `Result`: a transport-level failure anywhere in the
// underlying gRPC/HTTP pipeline surfaces as an `Err`, which
// async_graphql turns into a real GraphQL error for the client. The
// stream is expected to close on the very next poll after yielding an
// `Err` -- see the `data_stream` submodules for the combinators that
// guarantee this. The one exception is the live-data leg of
// `accelerator_data`: a transport interruption there is first given
// one chance to transparently reconnect (`data_stream::reconnect_live`,
// wired up in `live_data`) before it becomes a client-visible `Err`,
// so a hiccup in the live stream doesn't force the client to retry the
// whole subscription (and re-fetch all archived data, if `startTime`
// was in the past).
type DataStream = Pin<Box<dyn Stream<Item = DataReplyResult> + Send>>;
type PlotReplyResult = Result<types::PlotReplyData, Error>;
type PlotStream = Pin<Box<dyn Stream<Item = PlotReplyResult> + Send>>;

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

#[derive(Default)]
pub struct ACSysSubscriptions;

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

// Classifies a non-2xx HTTP status from the EPICS archiver as a
// transport-level failure rather than the in-band "device not found"
// sentinel `epics_archived_data` otherwise synthesizes for
// `race_archives`. EPICS answers a plain `200 OK` with an empty data
// array for any PV it doesn't recognize, so a non-2xx response here
// is never "no such PV" -- it's a genuine problem with the request or
// connection.
//
// Server errors (5xx) and auth failures (401/403) are singled out
// because folding them into "not found" would let a transient EPICS
// outage, or a bad credential, masquerade as "no data" -- and since
// `resolve_race` lets ACNET's verdict override an empty EPICS result,
// the client would never learn EPICS itself was broken. Reporting
// them as `Err` instead routes them through the race's error-holding
// `EpicsErrored` state.
fn is_epics_transport_failure(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || matches!(status.as_u16(), 401 | 403)
}

// How long to wait, after the live-data gRPC stream is interrupted
// (e.g. the DPM service was restarted), before attempting to
// reconnect. This gives the restarting service a brief moment to
// come back up before the retry is attempted.

const LIVE_RECONNECT_DELAY: Duration = Duration::from_secs(2);

// ACNET's convention for "requested device does not exist" when read
// through the data logger. DPM reports this the same way it reports
// any other device status: a `StatusReply` whose `status` carries
// the facility/status code pair packed into a single `i16` (see
// `reading_to_reply`). The EPICS archiver has no status code of its
// own for this -- `epics_archived_data` synthesizes this exact
// sentinel whenever its HTTP response comes back with a non-2xx
// status, so `race_archives` can recognize "not found" identically
// regardless of which archiver produced it.
const ACNET_DEVICE_NOT_FOUND_STATUS: i16 = -3315;

// Private methods used by subscriptions.

impl ACSysSubscriptions {
    // Makes a single gRPC request to DPM for live data on the given
    // (already source-stripped) DRF strings and wraps the resulting
    // stream with the same translation/timestamp-filtering logic used
    // by every connection attempt. This is shared, verbatim, by both
    // the initial connection and every reconnect attempt made by
    // `reconnect_live` -- keeping the "how do we talk to DPM" logic in
    // exactly one place regardless of which attempt is in flight.
    //
    // Takes its arguments by value (rather than borrowing from the
    // GraphQL `Context`) so it can be called again, independently,
    // from inside a `'static` reconnect closure after the original
    // request has returned.
    //
    // The connection attempt itself (`dpm::acquire_devices`) is raced
    // against `shutdown` so that a SIGTERM/SIGINT arriving while this
    // call is in flight is reported to the client as a clean GraphQL
    // error instead of the resolver hanging until the connection
    // either completes or is forcibly severed by the server's
    // graceful-shutdown grace period.

    async fn connect_live(
        conn: Connection, token: Option<String>, drfs: Vec<String>,
        start_time: f64, shutdown: Option<CancellationToken>,
    ) -> Result<impl Stream<Item = DataReplyResult> + Send + 'static + Unpin>
    {
        let acquire = dpm::acquire_devices(&conn, token.as_ref(), drfs);

        data_stream::race_shutdown(
            async { acquire.await.map_err(|e| Error::new(format!("{}", e))) },
            shutdown.as_ref(),
        )
        .await
        .map(|s| {
            tokio_stream::StreamExt::filter_map(s.into_inner(), move |v| {
                trim_stale_live_data(xlat_reply(v), start_time)
            })
        })
    }

    // Returns a stream of live data for a list of devices. If an
    // end-time is specified, the stream will end once it is reached.
    //
    // The returned stream transparently survives a single
    // interruption of the underlying gRPC connection (see
    // `data_stream::reconnect_live`): on disconnect it waits
    // `LIVE_RECONNECT_DELAY` and re-issues the DPM request via
    // `connect_live`. If that reconnect succeeds, the client never
    // sees an error and the retry allowance is restored for the next
    // disconnect; if it fails, the client sees exactly one terminal
    // GraphQL error.

    async fn live_data(
        ctxt: &Context<'_>, drfs: &[String], start_time: f64,
    ) -> Result<impl Stream<Item = DataReplyResult> + Send + 'static + Unpin>
    {
        // Strip any source designation and append the once-immediate.

        let processed_drfs: Vec<_> =
            drfs.iter().map(|v| strip_source(v).into()).collect();

        // Clone the pieces of request-scoped state that the reconnect
        // closure will need so it doesn't have to borrow from `ctxt`
        // (which won't outlive this call). `CancellationToken` is
        // cheap to clone (it's backed by an `Arc`).

        let conn = ctxt.data::<Connection>()?.clone();
        let token = ctxt.data::<AuthInfo>().ok().and_then(AuthInfo::token);
        let shutdown = ctxt.data_opt::<CancellationToken>().cloned();

        let conn_fn = move || {
            let conn = conn.clone();
            let token = token.clone();
            let drfs = processed_drfs.clone();
            let shutdown = shutdown.clone();

            async move {
                Self::connect_live(conn, token, drfs, start_time, shutdown)
                    .await
            }
        };

        let initial = conn_fn().await?;

        Ok(data_stream::reconnect_live(
            initial,
            LIVE_RECONNECT_DELAY,
            conn_fn,
        ))
    }

    // Reads a chunked HTTP response until it finds the "data" key.
    // Once that's found, it advances the stream up to, and including,
    // the first '[' so that it's pointing to the first object in the
    // array, and returns `Ok(true)`.
    //
    // If the body ends cleanly without ever containing the key,
    // returns `Ok(false)`: EPICS answers a PV it doesn't recognize
    // with a bare `[]`, which is a complete, successful "no data"
    // response rather than a failure. (A truncated or broken
    // transfer isn't mistaken for this: the underlying reader reports
    // that as an I/O error, not a clean EOF.) A body that ends
    // *after* the key but before the array's `[` is genuinely
    // malformed and remains an `UnexpectedEof` error.

    async fn seek_to_data_array<R: tokio::io::AsyncBufRead + Unpin>(
        r: &mut R,
    ) -> std::io::Result<bool> {
        const KEY: &[u8] = b"\"data\"";

        // First find the key. The match is tracked as a running count
        // of key bytes seen so far, so a key split across any number
        // of chunks is found without buffering or re-reading anything.
        // (Every chunk must be consumed in full: `fill_buf` only reads
        // from the source when the buffer is empty, so leaving bytes
        // behind to "overlap" the next chunk just re-presents the same
        // bytes forever.)
        //
        // On a mismatch the count never needs to fall back further
        // than one byte: `"` is the only byte that is both the key's
        // first byte and a possible last byte of a partial match.

        let mut matched = 0;

        loop {
            let buf = r.fill_buf().await?;

            if buf.is_empty() {
                return Ok(false);
            }

            let found = buf.iter().position(|&b| {
                matched = if b == KEY[matched] {
                    matched + 1
                } else {
                    usize::from(b == KEY[0])
                };
                matched == KEY.len()
            });
            let used = found.map_or(buf.len(), |i| i + 1);

            r.consume(used);
            if found.is_some() {
                break;
            }
        }

        // Now find the next '[' character.

        loop {
            if r.read_u8().await? == b'[' {
                break;
            }
        }

        Ok(true)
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

    // Turns the body of an EPICS archiver `getData.json` response into
    // a stream of one `DataReply` per archived event. Split out of
    // `epics_archived_data` so the parsing can be exercised against an
    // in-memory reader instead of a live HTTP connection.

    fn archiver_events<R>(
        reader: R,
    ) -> stream::BoxStream<'static, DataReplyResult>
    where
        R: tokio::io::AsyncBufRead + Unpin + Send + 'static,
    {
        // Builds the terminal `(Err, next_state)` pair returned by the
        // `unfold` closure below: logs `msg` and marks the unfold
        // state as both past the seek phase and permanently errored,
        // so the very next poll short-circuits to `None` without
        // touching the (already broken) reader. This is shared by all
        // three failure sites (seek I/O, object-extraction I/O, and
        // JSON deserialization) to avoid repeating the log-and-wrap
        // boilerplate three times.
        fn fail<R>(
            r: R, msg: String,
        ) -> Option<(DataReplyResult, (R, bool, bool))> {
            warn!("{msg}");
            Some((Err(Error::new(msg)), (r, true, true)))
        }

        // Unfold state: the reader, whether the initial seek has
        // completed, and whether a terminal error has already been
        // emitted. Once `errored` is set, the very next poll returns
        // `None` immediately without touching the (already broken)
        // reader -- this gives every caller exactly one extra poll to
        // observe the stream's closure after the `Err` item, matching
        // the contract used by the other stages of this pipeline
        // (`ArchiveStream`, `GroupScalars`, `EndOnDate`).
        stream::unfold(
            (reader, false, false),
            |(mut r, ready, errored)| async move {
                if errored {
                    return None;
                }

                // SEEK PHASE: Only runs once

                if !ready {
                    match Self::seek_to_data_array(&mut r).await {
                        Ok(true) => {}
                        // A complete body with no data array: a
                        // normal "no data" close, not an error.
                        Ok(false) => return None,
                        Err(e) => {
                            return fail(
                                r,
                                format!("failed to read archiver response: {e}"),
                            );
                        }
                    }
                }

                // PARSE PHASE: Extract one object from the array

                match Self::extract_next_object(&mut r).await {
                    Ok(Some(bytes)) => {
                        match serde_json::from_slice::<ArchiverEvent>(&bytes) {
                            Ok(item) => Some((
                                Ok(transform_event(item)),
                                (r, true, false),
                            )),
                            Err(e) => fail(
                                r,
                                format!(
                                    "failed to deserialize archiver data: {e}, offending bytes: {}",
                                    String::from_utf8_lossy(&bytes)
                                ),
                            ),
                        }
                    }
                    // End of the data array: a normal, successful
                    // close -- not an error.
                    Ok(None) => None,
                    Err(e) => fail(
                        r,
                        format!("failed to read archiver response: {e}"),
                    ),
                }
            },
        )
        .boxed()
    }

    #[instrument(
        name = "EPICS_ARCH",
        skip(device, start_time, end_time, shutdown)
    )]
    async fn epics_archived_data(
        device: String, start_time: f64, end_time: f64,
        shutdown: Option<CancellationToken>,
    ) -> Result<impl Stream<Item = DataReplyResult> + Send + 'static + Unpin>
    {
        const BASE_URL: &str =
            "http://archiver1.fnal.gov:17668/retrieval/data/getData.json";

        // If the archiver host is unreachable (down, firewalled, no
        // route from this deployment), a bare TCP connect attempt can
        // hang for tens of seconds under the OS's own retry logic
        // before `reqwest` ever sees an error -- `?`-propagating that
        // bare call has no way to bound that wait. Since this stream
        // is raced against the ACNET logger (see `archived_data_race`
        // / `race_archives`), a slow failure here would otherwise
        // directly translate into a long, user-visible delay even
        // though ACNET may already have an answer. Bounding the
        // connect attempt with a short timeout keeps that race fair.

        const EPICS_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

        let request_url = format!(
            "{}?pv={}&from={}&to={}",
            BASE_URL,
            device_name(&device),
            to_iso(start_time.min(end_time)),
            to_iso(end_time.max(start_time))
        );

        // Race the connection-establishing HTTP request against the
        // server's shutdown signal so a SIGTERM/SIGINT arriving while
        // it's in flight is reported cleanly instead of leaving the
        // resolver hanging until the grace period forcibly severs
        // the connection. Only a genuine transport failure (refused
        // connection, timeout, etc.) becomes an `Err` here -- an
        // HTTP-level non-2xx status is handled below as a "not
        // found" result instead, since it is EPICS's way of saying
        // "no such PV" rather than a connectivity problem.

        let response = data_stream::race_shutdown(
            async {
                match tokio::time::timeout(
                    EPICS_CONNECT_TIMEOUT,
                    reqwest::get(request_url),
                )
                .await
                {
                    Ok(result) => result.map_err(Error::from),
                    Err(_) => Err(Error::new(format!(
                        "EPICS archiver at {BASE_URL} didn't respond within {EPICS_CONNECT_TIMEOUT:?}"
                    ))),
                }
            },
            shutdown.as_ref(),
        )
        .await?;

        // A non-2xx status is, with two exceptions, EPICS's
        // equivalent of ACNET's "unknown device" status reply --
        // synthesize the same sentinel shape (a single `StatusReply`)
        // so `race_archives` can recognize "not found" identically
        // regardless of which archiver produced it, without needing
        // to understand HTTP at all. The exceptions are server errors
        // and authentication/authorization failures, which are
        // genuine transport-level failures, not "no such PV" --
        // see `is_epics_transport_failure`'s doc comment.

        if !response.status().is_success() {
            let status = response.status();

            if is_epics_transport_failure(status) {
                let msg = format!(
                    "EPICS archiver returned HTTP {status} for {}",
                    device_name(&device)
                );

                warn!("{msg}");
                return Err(Error::new(msg));
            }

            if status != 404 {
                warn!(
                    "EPICS archiver returned {status} for {}",
                    device_name(&device)
                );
            }
            return Ok(Either::Left(stream::iter(vec![Ok(
                global::DataReply {
                    ref_id: 0,
                    data: vec![global::DataInfo {
                        // Use the start time as the timestamp so we don't
                        // bias the timestamp if live data is fed into the
                        // stream.
                        timestamp: start_time,
                        result: global::DataType::StatusReply(
                            global::StatusReply {
                                status: ACNET_DEVICE_NOT_FOUND_STATUS,
                            },
                        ),
                    }],
                },
            )])));
        }

        let byte_stream = response
            .bytes_stream()
            .map(|res| res.map_err(std::io::Error::other));

        let reader = BufReader::new(StreamReader::new(byte_stream));

        Ok(Either::Right(data_stream::group_scalars::<500, _>(
            Self::archiver_events(reader),
        )))
    }

    // Returns a stream containing archived data for a device from
    // the ACNET logger. An unknown device isn't reported as an
    // `Err` -- DPM reports it the same way it reports any other
    // device status, as a single `StatusReply` item (see
    // `ArchiveStream`), whose code is `ACNET_DEVICE_NOT_FOUND_STATUS`
    // for "unknown device". This stream is one half of the race run
    // by `archived_data_race`/`race_archives` against the EPICS
    // archiver's equivalent stream.
    //
    // The connection-establishing gRPC call is raced against the
    // server's shutdown signal (see `connect_live`'s doc comment for
    // why this matters): without it, a SIGTERM arriving while this
    // `acquire_devices` call is in flight leaves the resolver stuck
    // until it either completes or is forcibly severed, producing
    // the raw, unhelpful WebSocket close the client sees instead of
    // a real GraphQL error.

    async fn archived_data(
        conn: Connection, token: Option<String>, device: String,
        start_time: f64, end_time: f64, shutdown: Option<CancellationToken>,
    ) -> Result<impl Stream<Item = DataReplyResult> + Send + 'static + Unpin>
    {
        // If the device has a subscript, then the client wants
        // archived data for an array device. Due to quirks in the
        // array data logger, we can't specify the subscript or event.

        let device = if device.find('[').is_some() {
            device_name(&device)
        } else {
            strip_source(&device)
        };

        // Build the DRF string needed for the archived data.

        let drf = format!(
            "{}<-LOGGER:{}:{}",
            device,
            (start_time * 1_000.0) as u128,
            (end_time * 1_000.0) as u128
        );

        // Make the gRPC data request to DPM.

        let s = data_stream::race_shutdown(
            async {
                dpm::acquire_devices(&conn, token.as_ref(), vec![drf])
                    .await
                    .map_err(|e| Error::new(format!("{}", e).as_str()))
            },
            shutdown.as_ref(),
        )
        .await?;

        Ok(data_stream::as_archive_stream(
            tokio_stream::StreamExt::map(s.into_inner(), xlat_reply),
        ))
    }

    // Races the EPICS archiver and the ACNET logger for the same
    // device and time range, returning whichever answers first with
    // real data (see `data_stream::race_archives` for the exact
    // not-found/empty/error semantics this combines).
    //
    // Both connection attempts are wrapped in `data_stream::
    // lazy_connect` instead of being `.await`ed up front: a
    // `tokio::join!` doesn't resolve until *both* futures finish, so a
    // slow/down EPICS archiver (which has its own multi-second connect
    // timeout) would block the whole subscription even though ACNET's
    // connection -- and its data -- is ready almost instantly.
    // Deferring each connect until `race_archives` itself polls it
    // lets the two attempts genuinely race.
    //
    // This is also why `epics_archived_data`/`archived_data` take
    // their arguments by value rather than borrowing from `ctxt`: the
    // deferred connect future must be `'static` to be stored inside
    // `lazy_connect`, the same requirement `live_data`/`connect_live`
    // already have for the reconnect closure.

    async fn archived_data_race(
        ctxt: &Context<'_>, device: &str, start_time: f64, end_time: f64,
    ) -> Result<impl Stream<Item = DataReplyResult> + Send + 'static + Unpin>
    {
        let conn = ctxt.data::<Connection>()?.clone();
        let token = ctxt.data::<AuthInfo>().ok().and_then(AuthInfo::token);
        let shutdown = ctxt.data_opt::<CancellationToken>().cloned();
        let device = device.to_string();

        let epics =
            data_stream::lazy_connect(ACSysSubscriptions::epics_archived_data(
                device.clone(),
                start_time,
                end_time,
                shutdown.clone(),
            ));
        let acnet =
            data_stream::lazy_connect(ACSysSubscriptions::archived_data(
                conn, token, device, start_time, end_time, shutdown,
            ));

        Ok(data_stream::race_archives::<
            ACNET_DEVICE_NOT_FOUND_STATUS,
            _,
            _,
        >(epics, acnet))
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
        // `Step` lets the combinator chain below distinguish "not
        // ready yet" from "ready to send" from "fatal error -- close
        // the stream after reporting it", since `filter_map` alone
        // can only skip or forward an item and can't terminate the
        // stream early. A fatal error can come from two places: the
        // underlying `DataStream` itself yielding an `Err` (a
        // transport-level failure), or the x-axis validation failing
        // on a chunk we're otherwise ready to send. Either way we
        // must emit exactly one `Err` to the client and then close
        // the stream -- never silently stop.

        enum Step {
            Skip,
            Item(types::PlotReplyData),
            Error(Error),
        }

        let s = strm
            .map(move |item: DataReplyResult| {
                let mut e = match item {
                    Err(err) => return Step::Error(err),
                    Ok(e) => e,
                };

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
                                let err = Error::new(format!(
                                    "x-axis channel error: {msg}"
                                ));

                                error!("{}", err.message);
                                Step::Error(err)
                            }
                        }
                    } else {
                        Step::Item(temp)
                    }
                } else {
                    Step::Skip
                }
            })
            // `scan` lets us emit the terminal `Error` item itself
            // (unlike `take_while`, which would drop it) and then
            // suppress every subsequent poll so the stream closes
            // cleanly afterward.
            .scan(false, |done, step| {
                if *done {
                    return future::ready(None);
                }
                if matches!(step, Step::Error(_)) {
                    *done = true;
                }
                future::ready(Some(step))
            })
            .filter_map(|step| {
                future::ready(match step {
                    Step::Item(d) => Some(Ok(d)),
                    Step::Error(e) => Some(Err(e)),
                    Step::Skip => None,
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

        let x_values = x_chan
            .channel_data
            .into_iter()
            .map(|info| match info.result {
                global::DataType::Scalar(global::Scalar { scalar_value }) => {
                    Ok(scalar_value)
                }
                other => Err(format!(
                    "x-axis device must return Scalar readings, got: {other:?}"
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;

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

        // Race the clock-subscription connection attempt against the
        // server's shutdown signal (see `connect_live`'s doc comment
        // for why this matters for every network-connecting await in
        // this module).

        let mut tclk = data_stream::race_shutdown(
            async {
                clock::subscribe(
                    global_config.clock.require()?,
                    ForwardedToken::new(token),
                    clock_list,
                )
                .await
                .map_err(Error::from)
            },
            ctxt.data_opt::<CancellationToken>(),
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
            // the client cancels the subscription. Every exit path that
            // isn't a plain client-driven cancellation first `yield`s an
            // `Err` describing the failure, so the GraphQL client sees
            // *why* the subscription ended instead of it just going
            // silent.

            loop {
                tokio::select! {
                    opt_rdg = dev_data.next() => {
                        match opt_rdg {
                            Some(Ok(mut rdg)) => {
                                outgoing
                                    .data[rdg.ref_id as usize]
                                    .channel_data
                                    .append(&mut rdg.data)
                            }
                            Some(Err(e)) => {
                                error!("data stream failed: {}", e.message);
                                yield Err(e);
                                break
                            }
                            None => {
                                break
                            }
                        }
                    }

                    // If we receive a tclk event, we need to process our
                    // accumulated data.

                    opt_ev = tclk.next() => {
                        if let Some(Ok(ei)) = opt_ev {
                            let Some(stamp) = ei.stamp else {
                                let err = Error::new(
                                    "clock event is missing its timestamp"
                                );
                                error!("{}", err.message);
                                yield Err(err);
                                break
                            };
                            let triggered = ei.event == (trigger_event as i32);
                            let ts = stamp.seconds as f64
                                + stamp.nanos as f64 / 1_000_000_000.0;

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
                                    // the subscription -- surface it to the
                                    // client instead of silently closing.

                                    if let Some(idx) = x_axis_index
                                        && let Err(msg) = Self::apply_x_axis(&mut outgoing, idx) {
                                        let err = Error::new(format!(
                                            "x-axis channel error: {msg}"
                                        ));

                                        error!("{}", err.message);
                                        yield Err(err);
                                        break
                                    }

                                    // If there's any data ready to go out,
                                    // send it.

                                    if outgoing
                                        .data
                                        .iter()
                                        .any(|v| !v.channel_data.is_empty()) {
                                        yield Ok(outgoing);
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
                            // A `Some(Err(status))` is a transport
                            // failure; a `None` is the clock stream
                            // closing unexpectedly. Either way the
                            // subscription can no longer make
                            // progress, so report it to the client.

                            let err = match opt_ev {
                                Some(Err(status)) => Error::new(format!(
                                    "clock event stream failed: {status}"
                                )),
                                _ => Error::new(
                                    "clock event stream closed unexpectedly"
                                ),
                            };

                            error!("{}", err.message);
                            yield Err(err);
                            break;
                        }
                    }
                }
            }
        };

        Ok(Box::pin(strm) as PlotStream)
    }
}

#[Subscription]
impl ACSysSubscriptions {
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
            Some(ACSysSubscriptions::live_data(ctxt, &drfs, start_live).await?)
        } else {
            None
        };

        // Build up the set of streams that will return archived data.
        //
        // Each device races its EPICS-archiver and ACNET-logger
        // requests concurrently via `archived_data_race` -- whichever
        // answers first with real data wins; if neither has data,
        // the race resolves to either a "device not found" error
        // (both archivers say so) or a normal empty result (at least
        // one archiver says the device just has no data in this
        // range). See `data_stream::race_archives` for the full
        // semantics.

        let s_archived = if let Some(st) = archived_start {
            let mut streams = tokio_stream::StreamMap::new();

            // Since each device is its own stream, all the ref_ids will
            // be zero. The `.enumerate()` method is used to associate the
            // correct ref ID with the stream.

            for (ref_id, drf) in drfs.into_iter().enumerate() {
                let raced = ACSysSubscriptions::archived_data_race(
                    ctxt,
                    &drf,
                    st,
                    archived_end,
                )
                .await?;

                streams.insert(ref_id as i32, raced);
            }

            // Modify incoming DataReplies by updating their ref IDs.
            // An `Err` item carries no `ref_id` to rewrite and must be
            // passed through untouched so the failure still reaches
            // the client.

            Some(tokio_stream::StreamExt::map(streams, |(id, result)| {
                match result {
                    Ok(mut reply) => {
                        reply.ref_id = id;
                        Ok(reply)
                    }
                    Err(e) => Err(e),
                }
            }))
        } else {
            None
        };

        let strm = data_stream::end_stream_at(
            data_stream::merge(s_archived, s_live),
            total,
            end_time,
        );

        // Race the stream against the server's shutdown signal (if
        // one was injected into this schema) so that a process
        // shutdown yields one helpful, final GraphQL error instead of
        // silently severing the client's WebSocket connection.

        Ok(match ctxt.data_opt::<CancellationToken>() {
            Some(token) => {
                Box::pin(data_stream::with_shutdown(strm, token.clone()))
                    as DataStream
            }
            None => Box::pin(strm) as DataStream,
        })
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

        let strm = if let Some(event) = trigger_event {
            self.handle_triggered(
                ctxt,
                drfs,
                event,
                start_time,
                end_time,
                x_axis_index,
            )
            .await?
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
            .await?
        };

        // Race the stream against the server's shutdown signal (if
        // one was injected into this schema) so that a process
        // shutdown yields one helpful, final GraphQL error instead of
        // silently severing the client's WebSocket connection.

        Ok(match ctxt.data_opt::<CancellationToken>() {
            Some(token) => {
                Box::pin(data_stream::with_shutdown(strm, token.clone()))
                    as PlotStream
            }
            None => strm,
        })
    }
}
