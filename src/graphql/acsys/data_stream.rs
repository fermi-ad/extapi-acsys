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

// The item type carried by every stage of the accelerator-data
// pipeline.
//
// A transport-level failure from any upstream source (a gRPC
// `Status` returned mid-stream, an HTTP/IO error reading the EPICS
// archiver's chunked response, a malformed payload, etc.) is
// represented as `Err` and forwarded, unmodified, to the GraphQL
// client as a terminal item. No stage of this pipeline may swallow
// an `Err`, fabricate an in-band "fake" data value in its place, or
// keep polling an inner stream after it has produced one -- doing so
// would leak the (already-closed) upstream resource and hide the
// failure from the client.
//
// The one exception is the live-data leg: `reconnect_live` is given
// one chance to transparently reconnect (after a short delay) before
// an upstream failure there becomes a client-visible `Err`. Once an
// `Err` is produced, the "exactly one terminal item" contract above
// applies as usual.
pub(crate) type DataReplyResult = Result<global::DataReply, Error>;
