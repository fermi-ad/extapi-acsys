// Wraps the live-data leg of the accelerator-data pipeline so that a
// single transport interruption (the DPM gRPC stream erroring out,
// e.g. because the service was restarted) doesn't immediately become
// a terminal failure for the whole subscription.
//
// Without this wrapper, any hiccup in the live-data gRPC stream
// propagates straight through `DataMerge` as an `Err`, which tears
// down the entire `acceleratorData` subscription. The GraphQL client
// then has no choice but to retry the whole request from scratch --
// which, if `startTime` was in the past, means re-fetching and
// re-streaming all the archived data again just to get back to where
// it already was.
//
// `ReconnectLive` instead gives the live leg one "retry token": on an
// `Err` it waits a short, fixed delay (to give the restarting service
// a moment to come back) and then calls a caller-supplied async
// `reconnect` closure to re-establish the stream. If that succeeds,
// data keeps flowing to the client as if nothing happened. The retry
// token is restored only once the reconnected stream actually
// delivers a real data item -- not merely because the reconnect call
// itself returned `Ok` -- so a service that is flapping (accepting
// the connection but failing again immediately) can't trigger an
// unbounded reconnect loop. If the reconnect attempt fails, or a
// retry token isn't available, exactly one terminal `Err` is yielded
// -- combining the original disconnect reason with the reconnect
// failure, when both are known -- and the stream then closes for
// good, exactly like every other stage of this pipeline.
//
// A stream that ends cleanly (`Ready(None)`) is *not* treated as a
// disconnect: like every other combinator in this pipeline, a normal
// close is forwarded as-is and the wrapped stream closes too. Only a
// transport-level `Err` triggers the retry machinery.

use super::DataReplyResult;
use async_graphql::Error;
use futures::Stream;
use futures_util::StreamExt;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::Sleep;

// Tracks what `ReconnectLive` is doing between polls of the data
// stream itself.
enum ReconnectState<Fut> {
    // Normal operation: polling `inner` directly.
    Idle,
    // A disconnect occurred and a retry token was available; waiting
    // out the fixed delay before attempting to reconnect.
    Delaying(Pin<Box<Sleep>>),
    // The delay has elapsed; waiting for the caller's `reconnect`
    // future to resolve.
    Reconnecting(Pin<Box<Fut>>),
}

pub struct ReconnectLive<S, F, Fut> {
    inner: Option<S>,
    reconnect: F,
    state: ReconnectState<Fut>,
    delay: Duration,

    // `true` whenever a disconnect would be eligible for a retry.
    // Consumed the moment a disconnect is handled by starting the
    // delay/reconnect sequence, and restored the moment the
    // reconnected stream actually delivers a real data item. This is
    // what makes the retry allowance "reset after each successful
    // reconnect" rather than being a lifetime-total budget, while
    // still refusing to retry a service that is flapping (accepts
    // the connection, then fails again before ever sending data).
    retry_available: bool,

    // The reason the most recent disconnect happened, kept around
    // just long enough to be folded into the terminal error message
    // if a subsequent disconnect also can't be retried.
    pending_error: Option<Error>,

    done: bool,
}

impl<S, F, Fut> ReconnectLive<S, F, Fut> {
    pub fn new(inner: S, delay: Duration, reconnect: F) -> Self {
        ReconnectLive {
            inner: Some(inner),
            reconnect,
            state: ReconnectState::Idle,
            delay,
            retry_available: true,
            pending_error: None,
            done: false,
        }
    }
}

// `ReconnectLive` never relies on `F` or `Fut` being pinned in place
// -- the in-flight reconnect future is always boxed (`Pin<Box<Fut>>`)
// before being stored, and `F` is only ever called through `&mut`,
// never pinned. It's therefore sound to unconditionally implement
// `Unpin` here rather than letting it be derived structurally (which
// would otherwise require `F: Unpin` and `Fut: Unpin` -- an
// unnecessary and often-false bound for an `FnMut` returning an
// arbitrary `Future`).
impl<S, F, Fut> Unpin for ReconnectLive<S, F, Fut> {}

#[inline(never)]
pub fn reconnect_live<S, F, Fut>(
    inner: S, delay: Duration, reconnect: F,
) -> impl Stream<Item = DataReplyResult> + Send + 'static + Unpin
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
{
    ReconnectLive::new(inner, delay, reconnect)
}

impl<S, F, Fut> ReconnectLive<S, F, Fut>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    // Builds the terminal `Err` that's yielded once the retry
    // allowance is exhausted (or the reconnect attempt itself
    // fails). Folds in the original disconnect reason, when one is
    // known, so the client sees the full story instead of just the
    // final symptom.
    fn terminal_error(&mut self, reason: Error) -> Error {
        match self.pending_error.take() {
            Some(original) => Error::new(format!(
                "live data stream failed: {}; {}",
                original.message, reason.message
            )),
            None => reason,
        }
    }
}

impl<S, F, Fut> Stream for ReconnectLive<S, F, Fut>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<S, Error>>,
{
    type Item = DataReplyResult;

    fn poll_next(
        self: Pin<&mut Self>, ctxt: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            if this.done {
                return Poll::Ready(None);
            }

            match &mut this.state {
                ReconnectState::Idle => {
                    let Some(inner) = this.inner.as_mut() else {
                        // Unreachable in practice (Idle always has an
                        // `inner`), but handled defensively.
                        this.done = true;
                        return Poll::Ready(None);
                    };

                    match inner.poll_next_unpin(ctxt) {
                        Poll::Ready(Some(Ok(item))) => {
                            // Real data flowed -- restore the retry
                            // allowance (if it had been consumed) and
                            // forget any pending disconnect reason,
                            // since the connection has demonstrably
                            // recovered.
                            this.retry_available = true;
                            this.pending_error = None;
                            return Poll::Ready(Some(Ok(item)));
                        }
                        Poll::Ready(Some(Err(e))) => {
                            this.inner = None;

                            if this.retry_available {
                                this.retry_available = false;
                                this.pending_error = Some(e);
                                this.state = ReconnectState::Delaying(
                                    Box::pin(tokio::time::sleep(this.delay)),
                                );
                                continue;
                            } else {
                                this.done = true;
                                let err = this.terminal_error(e);
                                return Poll::Ready(Some(Err(err)));
                            }
                        }
                        // A normal, successful close -- not a
                        // disconnect. Forwarded as-is, exactly like
                        // every other stage of this pipeline.
                        Poll::Ready(None) => {
                            this.inner = None;
                            this.done = true;
                            return Poll::Ready(None);
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }

                ReconnectState::Delaying(sleep) => {
                    match sleep.as_mut().poll(ctxt) {
                        Poll::Ready(()) => {
                            let fut = (this.reconnect)();
                            this.state =
                                ReconnectState::Reconnecting(Box::pin(fut));
                            continue;
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }

                ReconnectState::Reconnecting(fut) => {
                    match fut.as_mut().poll(ctxt) {
                        Poll::Ready(Ok(new_inner)) => {
                            // The reconnect call succeeded, but the
                            // retry allowance is deliberately *not*
                            // restored yet -- only once this new
                            // stream proves itself by delivering a
                            // real item (see the `Idle` arm above).
                            this.inner = Some(new_inner);
                            this.state = ReconnectState::Idle;
                            continue;
                        }
                        Poll::Ready(Err(reconnect_err)) => {
                            this.done = true;
                            let err = this.terminal_error(reconnect_err);
                            return Poll::Ready(Some(Err(err)));
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::{Error, reconnect_live};
    use crate::graphql::types as global;
    use futures::stream::{self, StreamExt};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::time::{Duration, Instant};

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

    const SHORT_DELAY: Duration = Duration::from_millis(15);

    // -----------------------------------------------------------------------
    // Happy path: no disconnect at all.

    #[tokio::test]
    async fn test_no_disconnect_passes_data_through() {
        let input = vec![ok(1.0), ok(2.0)];
        let mut s = reconnect_live(
            stream::iter(input),
            SHORT_DELAY,
            move || async move { unreachable!("reconnect should never be called") },
        );

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Disconnect + successful reconnect.

    #[tokio::test]
    async fn test_error_then_successful_reconnect_resumes_data() {
        let first =
            stream::iter(vec![ok(1.0), Err(Error::new("transport reset"))]);
        let reconnect_calls = Arc::new(AtomicUsize::new(0));
        let rc = reconnect_calls.clone();

        let mut s = reconnect_live(first, SHORT_DELAY, move || {
            rc.fetch_add(1, Ordering::SeqCst);
            async move { Ok(stream::iter(vec![ok(2.0), ok(3.0)])) }
        });

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        // Data continues seamlessly after the reconnect -- no `Err` is
        // ever observed by the caller.
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(3.0)]);
        assert!(s.next().await.is_none());
        assert_eq!(reconnect_calls.load(Ordering::SeqCst), 1);
    }

    // A stream that simply ends (no `Err`) is a normal close, not a
    // disconnect: `reconnect` must never be invoked for it.
    #[tokio::test]
    async fn test_natural_close_is_not_retried() {
        let first = stream::iter(vec![ok(1.0)]);
        let mut s = reconnect_live(first, SHORT_DELAY, move || async move {
            unreachable!("reconnect should never be called for a clean close")
        });

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Retry allowance resets after a successful reconnect (defined as:
    // the reconnected stream actually delivers a real data item).

    #[tokio::test]
    async fn test_retry_allowance_resets_after_success() {
        // First generation: one error, successfully reconnected, and
        // data flows. Second generation (the reconnected stream):
        // another error, successfully reconnected again. Both
        // disconnects must be retried -- proving the allowance is
        // restored, not a lifetime-total budget of one.
        let first =
            stream::iter(vec![ok(1.0), Err(Error::new("first disconnect"))]);
        let reconnect_calls = Arc::new(AtomicUsize::new(0));
        let rc = reconnect_calls.clone();

        let mut s = reconnect_live(first, SHORT_DELAY, move || {
            let n = rc.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Ok(stream::iter(vec![
                        ok(2.0),
                        Err(Error::new("second disconnect")),
                    ]))
                } else {
                    Ok(stream::iter(vec![ok(3.0)]))
                }
            }
        });

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        // The second disconnect is also retried -- no `Err` reaches
        // the caller.
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(3.0)]);
        assert!(s.next().await.is_none());
        assert_eq!(reconnect_calls.load(Ordering::SeqCst), 2);
    }

    // -----------------------------------------------------------------------
    // Reconnect attempt itself fails.

    #[tokio::test]
    async fn test_reconnect_failure_yields_single_terminal_error() {
        let first =
            stream::iter(vec![ok(1.0), Err(Error::new("transport reset"))]);
        let mut s = reconnect_live(first, SHORT_DELAY, move || async move {
            Err::<
                stream::Iter<
                    std::vec::IntoIter<reconnect_live::DataReplyResult>,
                >,
                _,
            >(Error::new("reconnect refused"))
        });

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);

        let err = s.next().await.unwrap().unwrap_err();
        assert!(err.message.contains("transport reset"), "{}", err.message);
        assert!(err.message.contains("reconnect refused"), "{}", err.message);

        // Closed for good.
        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // A reconnect that succeeds at the transport level but whose
    // stream fails again *before delivering any data* must not be
    // retried a second time -- the allowance was consumed by the
    // first disconnect and is only restored by an actual data item,
    // which never arrived here. This is what prevents a flapping
    // service from triggering an unbounded reconnect loop.

    #[tokio::test]
    async fn test_second_disconnect_without_success_is_not_retried() {
        let first = stream::iter(vec![Err(Error::new("first disconnect"))]);
        let reconnect_calls = Arc::new(AtomicUsize::new(0));
        let rc = reconnect_calls.clone();

        let mut s = reconnect_live(first, SHORT_DELAY, move || {
            rc.fetch_add(1, Ordering::SeqCst);
            // The reconnect "succeeds" but immediately produces
            // another disconnect -- simulating a flapping service --
            // with no data ever flowing in between.
            async move {
                Ok(stream::iter(vec![Err(Error::new("second disconnect"))]))
            }
        });

        let err = s.next().await.unwrap().unwrap_err();
        assert!(err.message.contains("second disconnect"), "{}", err.message);

        assert!(s.next().await.is_none());
        assert_eq!(reconnect_calls.load(Ordering::SeqCst), 1);
    }

    // -----------------------------------------------------------------------
    // The configured delay is genuinely awaited before reconnecting.

    #[tokio::test]
    async fn test_delay_is_awaited_before_reconnecting() {
        let delay = Duration::from_millis(50);
        let first = stream::iter(vec![Err(Error::new("transport reset"))]);
        let start = Instant::now();

        let mut s = reconnect_live(first, delay, move || async move {
            Ok(stream::iter(vec![ok(1.0)]))
        });

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(
            start.elapsed() >= delay,
            "reconnect happened before the configured delay elapsed: {:?}",
            start.elapsed()
        );
    }

    // -----------------------------------------------------------------------
    // End-to-end pipeline tests: `reconnect_live` composed with the
    // other combinators exactly as `accelerator_data` wires them
    // together (`merge` with an archive leg, then `end_stream_at`,
    // then `with_shutdown`). These confirm the retry is fully
    // transparent to the rest of the pipeline on success, and that
    // exactly one terminal GraphQL error reaches the client when the
    // retry is exhausted -- never more, never silently swallowed.

    use super::super::{end_stream_at, merge, with_shutdown};
    use tokio_util::sync::CancellationToken;

    // NOTE: `super` inside this `test` module refers to the
    // `reconnectlive` module itself, so `super::super` reaches the
    // parent `datastream` module where `merge`/`end_stream_at`/
    // `with_shutdown` are re-exported.

    // A successful reconnect never surfaces as an `Err` anywhere in
    // the pipeline -- archive data, pre-disconnect live data, and
    // post-reconnect live data all arrive as plain `Ok` items.
    #[tokio::test]
    async fn test_e2e_successful_reconnect_is_invisible_to_client() {
        let archive = stream::iter(vec![
            Ok(global::DataReply {
                ref_id: 0,
                data: vec![data_info(1.0)],
            }),
            Ok(global::DataReply {
                ref_id: 0,
                data: vec![], // archive sentinel
            }),
        ]);

        let live_first = stream::iter(vec![
            Ok(global::DataReply {
                ref_id: 0,
                data: vec![data_info(2.0)],
            }),
            Err(Error::new("live transport reset")),
        ]);
        let live =
            reconnect_live(live_first, SHORT_DELAY, move || async move {
                Ok(stream::iter(vec![Ok(global::DataReply {
                    ref_id: 0,
                    data: vec![data_info(3.0)],
                })]))
            });

        let merged = merge(Some(archive), Some(live));
        let ended = end_stream_at(merged, 1, None);
        let token = CancellationToken::new();
        let mut s = with_shutdown(ended, token);

        let mut all_data = Vec::new();
        while let Some(item) = s.next().await {
            all_data.extend(item.unwrap().data);
        }

        assert_eq!(
            all_data,
            vec![data_info(1.0), data_info(2.0), data_info(3.0)]
        );
    }

    // When the retry is exhausted, the full pipeline delivers exactly
    // one terminal `Err` to the client and then closes -- the archive
    // leg and the rest of the merge/end/shutdown machinery must not
    // keep running or produce any further items.
    #[tokio::test]
    async fn test_e2e_exhausted_retry_yields_single_terminal_error() {
        let archive = stream::iter(vec![
            Ok(global::DataReply {
                ref_id: 0,
                data: vec![data_info(1.0)],
            }),
            Ok(global::DataReply {
                ref_id: 0,
                data: vec![], // archive sentinel
            }),
        ]);

        let live_first =
            stream::iter(vec![Err(Error::new("live transport reset"))]);
        let live =
            reconnect_live(live_first, SHORT_DELAY, move || async move {
                Err::<
                    stream::Iter<
                        std::vec::IntoIter<reconnect_live::DataReplyResult>,
                    >,
                    _,
                >(Error::new("reconnect refused"))
            });

        let merged = merge(Some(archive), Some(live));
        let ended = end_stream_at(merged, 1, None);
        let token = CancellationToken::new();
        let mut s = with_shutdown(ended, token);

        // Archive data arrives first, as normal.
        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(1.0)]);

        // Exactly one terminal error, combining both failure reasons.
        let err = s.next().await.unwrap().unwrap_err();
        assert!(
            err.message.contains("live transport reset"),
            "{}",
            err.message
        );
        assert!(err.message.contains("reconnect refused"), "{}", err.message);

        // The whole pipeline is closed for good.
        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
    }
}
