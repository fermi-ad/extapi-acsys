use super::global;
use async_graphql::Error;

mod archiverace;
mod archivestream;
mod datachannel;
mod datamerge;
mod endondate;
mod groupscalars;
mod lazystream;
mod reconnectlive;
mod shutdown;

pub use archiverace::race_archives;
pub use archivestream::as_archive_stream;
pub use datachannel::DataChannel;
pub use datamerge::merge;
pub use endondate::end_stream_at;
pub use groupscalars::group_scalars;
pub use lazystream::lazy_connect;
pub use reconnectlive::reconnect_live;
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
