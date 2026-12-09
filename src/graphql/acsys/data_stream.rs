use super::global;
use async_graphql::Error;

mod archive_race;
mod archive_stream;
mod data_channel;
mod data_merge;
mod end_on_date;
mod group_scalars;
mod lazy_stream;
mod reconnect_live;
mod shutdown;

pub use archive_race::race_archives;
pub use archive_stream::as_archive_stream;
pub use data_channel::DataChannel;
pub use data_merge::merge;
pub use end_on_date::end_stream_at;
pub use group_scalars::group_scalars;
pub use lazy_stream::lazy_connect;
pub use reconnect_live::reconnect_live;
pub use shutdown::{race_shutdown, with_shutdown};

// The item type carried by every stage of the accelerator-data pipeline.
//
// A transport-level failure from any upstream source (a gRPC `Status`
// returned mid-stream, an HTTP/IO error while reading the EPICS
// archiver's chunked response, a malformed payload, etc.) is represented
// as `Err` and is forwarded, unmodified, to the GraphQL client as a
// terminal item. No stage of this pipeline is permitted to swallow an
// `Err`, to fabricate an in-band "fake" data value in its place, or to
// keep polling an inner stream after that stream has produced one --
// doing so would leak the (already-closed) upstream resource and hide
// the failure from the client.
//
// The one deliberate exception is the live-data leg itself: before an
// upstream failure there becomes an `Err` that reaches this shared
// item type, `reconnect_live` is given one chance to transparently
// reconnect (after a short delay) and keep the data flowing. Once an
// `Err` has been produced by that stage (or any other), the "exactly
// one terminal item, no further polling" contract described above
// applies as usual.
pub(crate) type DataReplyResult = Result<global::DataReply, Error>;
