use super::global;
use async_graphql::Error;

mod archivestream;
mod datachannel;
mod datamerge;
mod endondate;
mod groupscalars;
mod shutdown;

pub use archivestream::as_archive_stream;
pub use datachannel::DataChannel;
pub use datamerge::merge;
pub use endondate::end_stream_at;
pub use groupscalars::group_scalars;
pub use shutdown::with_shutdown;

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
pub(crate) type DataReplyResult = Result<global::DataReply, Error>;
