// Defers an async "connect" operation (anything that resolves to a
// `Stream<Item = DataReplyResult>`) until the wrapper is actually
// polled for the first time, rather than requiring the caller to
// `.await` it up front.
//
// This exists specifically so that `archived_data_race` can hand
// both the EPICS-archiver and ACNET-logger connection attempts to
// `race_archives` *before* either has finished connecting. Without
// it, the only way to build the pair of streams `race_archives`
// needs is to `.await` both connect futures first (e.g. via
// `tokio::join!`) -- but `tokio::join!` doesn't resolve until *both*
// futures are done, so a slow/unreachable EPICS archiver (which has
// its own multi-second connect timeout) would still delay the whole
// subscription even though the ACNET logger's connection -- and its
// data -- was ready almost instantly. `race_archives` only starts
// polling *after* this function returns, which is exactly one poll
// too late to let the fast side win early.
//
// By instead handing `race_archives` two `LazyConnect` streams, each
// side's connect future is only driven forward when `race_archives`
// itself polls it -- which happens for *both* sides on every single
// wake-up, interleaved within the same task. The moment one side's
// connect future resolves and the wrapped stream produces real data,
// `race_archives` can declare it the winner and simply stop polling
// the other side's (still in-flight) connect future -- exactly the
// "whichever answers first" behavior the race is supposed to have.

use super::DataReplyResult;
use async_graphql::Error;
use futures::Stream;
use futures_util::StreamExt;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

enum LazyState<S> {
    // The connect future hasn't resolved yet. Always boxed (see the
    // `Unpin` impl below for why) so this combinator can be stored
    // generically over arbitrary async blocks without requiring
    // them to be `Unpin` themselves -- an unreasonable bound for an
    // opaque `async fn`'s anonymous future type.
    Connecting(Pin<Box<dyn Future<Output = Result<S, Error>> + Send>>),
    // Connected; forwarding polls directly to the resulting stream.
    Streaming(S),
    // Either the connect attempt failed (and that `Err` has already
    // been yielded) or the inner stream closed naturally. No further
    // items will ever be produced.
    Done,
}

pub struct LazyConnect<S> {
    state: LazyState<S>,
}

impl<S> LazyConnect<S>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    pub fn new<Fut>(connect: Fut) -> Self
    where
        Fut: Future<Output = Result<S, Error>> + Send + 'static,
    {
        LazyConnect {
            state: LazyState::Connecting(Box::pin(connect)),
        }
    }
}

// `LazyConnect` never relies on the connect future being pinned in
// place -- it's always boxed (`Pin<Box<dyn Future<...>>>`) before
// being stored -- so it's sound to unconditionally implement `Unpin`
// here rather than requiring the caller's arbitrary `Fut` type to be
// `Unpin` itself (the same reasoning `ReconnectLive` uses for its
// in-flight reconnect future).
impl<S> Unpin for LazyConnect<S> {}

#[inline(never)]
pub fn lazy_connect<Fut, S>(
    connect: Fut,
) -> impl Stream<Item = DataReplyResult> + Send + 'static + Unpin
where
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    LazyConnect::new(connect)
}

impl<S> Stream for LazyConnect<S>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    type Item = DataReplyResult;

    fn poll_next(
        self: Pin<&mut Self>, ctxt: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            match &mut this.state {
                LazyState::Done => return Poll::Ready(None),

                LazyState::Connecting(fut) => match fut.as_mut().poll(ctxt) {
                    Poll::Ready(Ok(stream)) => {
                        this.state = LazyState::Streaming(stream);
                        continue;
                    }
                    Poll::Ready(Err(e)) => {
                        this.state = LazyState::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Pending => return Poll::Pending,
                },

                LazyState::Streaming(stream) => {
                    let poll = stream.poll_next_unpin(ctxt);

                    if matches!(poll, Poll::Ready(None)) {
                        this.state = LazyState::Done;
                    }

                    return poll;
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::super::lazy_stream;
    use super::lazy_connect;
    use crate::graphql::types as global;
    use futures::stream::{self, StreamExt};
    use std::{
        future,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    fn data_info(ts: f64) -> global::DataInfo {
        global::DataInfo {
            timestamp: ts,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: ts,
            }),
        }
    }

    fn ok(ts: f64) -> super::DataReplyResult {
        Ok(global::DataReply {
            ref_id: 0,
            data: vec![data_info(ts)],
        })
    }

    #[tokio::test]
    async fn test_successful_connect_forwards_stream_data() {
        let mut s = lazy_connect(future::ready(Ok(stream::iter(vec![
            ok(1.0),
            ok(2.0),
        ]))));

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_failed_connect_yields_single_error_then_closes() {
        let mut s = lazy_connect(future::ready(Err::<
            stream::Iter<std::vec::IntoIter<lazy_stream::DataReplyResult>>,
            _,
        >(
            async_graphql::Error::new("connect failed"),
        )));

        let e = s.next().await.unwrap().unwrap_err();
        assert_eq!(e.message, "connect failed");
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_connect_is_not_polled_until_the_stream_itself_is_polled() {
        let polled = Arc::new(AtomicBool::new(false));
        let polled_clone = polled.clone();

        let connect = async move {
            polled_clone.store(true, Ordering::SeqCst);
            Ok(stream::iter(vec![ok(1.0)]))
        };
        let mut s = lazy_connect(connect);

        // Constructing the stream must not have started connecting.
        assert!(!polled.load(Ordering::SeqCst));

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(polled.load(Ordering::SeqCst));
    }
}
