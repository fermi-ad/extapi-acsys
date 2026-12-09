// Wraps any `Stream<Item = Result<T, Error>>` so that it terminates
// cleanly -- with a helpful, client-visible error -- when the server
// process is shutting down (e.g. SIGTERM/SIGINT, or a container
// orchestrator stopping the service).
//
// Without this wrapper, a process shutdown just drops every open
// WebSocket connection at the transport layer. The browser's
// WebSocket client never receives a GraphQL-protocol message at all;
// it only sees a raw `CloseEvent`/`ErrorEvent`, which is why naive
// client code ends up logging something as unhelpful as
// `{"isTrusted":true}` -- that's a property of the browser's native
// `Event` object, not anything this server ever sends.
//
// `ShutdownStream` races polls of the inner stream against the
// supplied `CancellationToken`. As soon as the token is cancelled, it
// yields exactly one `Err(...)` item describing the shutdown and then
// closes -- giving `async_graphql`'s WebSocket transport a chance to
// deliver a real, helpful GraphQL error to the client before the
// process (or the graceful-shutdown grace period) tears the
// connection down.
//
// `CancellationToken` is cheap to clone (it's backed by an `Arc`), so
// this combinator takes ownership of a clone rather than borrowing --
// that keeps the wrapped stream `'static`, which the public
// `DataStream`/`PlotStream` trait-object aliases require.

use async_graphql::Error;
use futures::Stream;
use futures_util::StreamExt;
use std::{future::Future, pin::Pin, task::Poll};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

// The single, shared text of the graceful-shutdown error. Used both
// by `ShutdownStream` (for an in-progress stream) and by
// `race_shutdown` (for a one-shot connection-establishing future),
// so every ACSys subscription reports a process shutdown identically
// regardless of which phase it was in when the shutdown signal
// arrived.
pub(crate) const SHUTDOWN_MESSAGE: &str =
    "subscription closed: the server is shutting down";

pub struct ShutdownStream<S> {
    inner: Option<S>,
    // `WaitForCancellationFutureOwned` is built with `pin_project!`
    // and is therefore `!Unpin`; box-pinning it lets `ShutdownStream`
    // itself stay `Unpin` (required by the `DataStream`/`PlotStream`
    // trait-object aliases) without needing a manual `pin_project`
    // impl of our own.
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    done: bool,
}

impl<S> ShutdownStream<S> {
    pub fn new(inner: S, token: CancellationToken) -> Self {
        ShutdownStream {
            inner: Some(inner),
            cancelled: Box::pin(token.cancelled_owned()),
            done: false,
        }
    }
}

#[inline(never)]
pub fn with_shutdown<S, T>(
    s: S, token: CancellationToken,
) -> impl Stream<Item = Result<T, Error>> + Send + 'static + Unpin
where
    S: Stream<Item = Result<T, Error>> + Send + 'static + Unpin,
{
    ShutdownStream::new(s, token)
}

// Races a one-shot, connection-establishing future (e.g. a gRPC
// `acquire_devices`/`subscribe` call, or an HTTP GET against the
// EPICS archiver) against the server's shutdown signal.
//
// `ShutdownStream` above only protects a subscription once its
// stream has actually been constructed. But every ACSys subscription
// resolver begins with one or more `.await`s that *establish* the
// network connection(s) feeding that stream -- and those awaits
// happen before any `Stream` exists for `ShutdownStream` to wrap. If
// the server receives SIGTERM while one of those connection attempts
// is in flight (or simply slow), the resolver has no way to notice:
// it just keeps waiting until `axum_server`'s grace period forcibly
// severs the WebSocket, which is exactly the raw, unhelpful
// `{"isTrusted":true}` close event described in the module-level
// docs above.
//
// `race_shutdown` closes that gap: it awaits `fut` and the server's
// `CancellationToken` concurrently, returning whichever resolves
// first. If no token was injected into the schema (as in tests, or
// deployments that don't wire one up), it simply awaits `fut`
// directly. `biased` gives cancellation priority on ties, matching
// `ShutdownStream`'s "always prefer reporting shutdown" choice.

pub async fn race_shutdown<Fut, T>(
    fut: Fut, token: Option<&CancellationToken>,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>>,
{
    match token {
        Some(token) => {
            tokio::select! {
                biased;
                _ = token.cancelled() => Err(Error::new(SHUTDOWN_MESSAGE)),
                res = fut => res,
            }
        }
        None => fut.await,
    }
}

impl<S, T> Stream for ShutdownStream<S>
where
    S: Stream<Item = Result<T, Error>> + Send + 'static + Unpin,
{
    type Item = Result<T, Error>;

    fn poll_next(
        mut self: Pin<&mut Self>, ctxt: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }

        // Check for cancellation first. This is a biased choice: once
        // the server has decided to shut down, we always prefer
        // reporting that over racing to deliver one more data item --
        // the client is about to lose the subscription either way,
        // and a clear reason is more useful than one extra data
        // point.

        if self.cancelled.as_mut().poll(ctxt).is_ready() {
            self.inner = None;
            self.done = true;
            return Poll::Ready(Some(Err(Error::new(SHUTDOWN_MESSAGE))));
        }

        match self.inner.as_mut() {
            Some(inner) => {
                let poll = inner.poll_next_unpin(ctxt);
                if matches!(poll, Poll::Ready(None)) {
                    self.inner = None;
                    self.done = true;
                }
                poll
            }
            None => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use futures::stream;
    use tokio::time::{Duration, sleep};

    fn ok(v: i32) -> Result<i32, Error> {
        Ok(v)
    }

    // A stream that closes naturally before any cancellation is
    // forwarded as-is.
    #[tokio::test]
    async fn test_passes_through_when_not_cancelled() {
        let token = CancellationToken::new();
        let input = stream::iter([ok(1), ok(2)]);
        let mut s = with_shutdown(input, token);

        assert_eq!(s.next().await.unwrap().unwrap(), 1);
        assert_eq!(s.next().await.unwrap().unwrap(), 2);
        assert!(s.next().await.is_none());
    }

    // Cancelling the token before the stream is ever polled yields the
    // shutdown error immediately and then closes -- the inner stream
    // must never be polled.
    #[tokio::test]
    async fn test_cancelled_before_poll_yields_error_then_closes() {
        let token = CancellationToken::new();
        token.cancel();

        // `stream::pending()` would hang forever if polled; using it
        // here proves the inner stream is never touched once already
        // cancelled.
        let input = stream::pending::<Result<i32, Error>>();
        let mut s = with_shutdown(input, token);

        let err = s.next().await.unwrap().unwrap_err();
        assert!(err.message.contains("shutting down"), "{}", err.message);

        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
    }

    // Cancelling mid-stream (after some data has already flowed)
    // still yields exactly one terminal error, then closes.
    #[tokio::test]
    async fn test_cancelled_mid_stream_yields_error_then_closes() {
        let token = CancellationToken::new();
        let token_for_task = token.clone();

        tokio::spawn(async move {
            sleep(Duration::from_millis(20)).await;
            token_for_task.cancel();
        });

        let input = stream::unfold(0i32, |n| async move {
            sleep(Duration::from_millis(5)).await;
            Some((ok(n), n + 1))
        })
        .boxed();
        let mut s = with_shutdown(input, token);

        // Some data arrives before cancellation fires.
        let first = s.next().await.unwrap().unwrap();
        assert_eq!(first, 0);

        // Eventually the shutdown error arrives instead of more data.
        let mut saw_error = false;
        for _ in 0..20 {
            match s.next().await {
                Some(Ok(_)) => continue,
                Some(Err(e)) => {
                    assert!(
                        e.message.contains("shutting down"),
                        "{}",
                        e.message
                    );
                    saw_error = true;
                    break;
                }
                None => {
                    panic!("stream closed before yielding the shutdown error")
                }
            }
        }
        assert!(saw_error, "shutdown error was never observed");

        // And the stream is closed for good afterward.
        assert!(s.next().await.is_none());
    }

    // An `Err` from the inner stream still passes through normally
    // when the token has not been cancelled.
    #[tokio::test]
    async fn test_inner_error_passes_through_when_not_cancelled() {
        let token = CancellationToken::new();
        let input =
            stream::iter([ok(1), Err(Error::new("inner transport failure"))]);
        let mut s = with_shutdown(input, token);

        assert_eq!(s.next().await.unwrap().unwrap(), 1);

        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.message, "inner transport failure");

        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // race_shutdown

    // With no token at all (e.g. a schema that never injected one),
    // the future's own result is returned untouched.
    #[tokio::test]
    async fn test_race_shutdown_no_token_passes_through() {
        let ok_result: Result<i32, Error> = Ok(42);
        assert_eq!(race_shutdown(async { ok_result }, None).await.unwrap(), 42);

        let err_result: Result<i32, Error> = Err(Error::new("boom"));
        let err = race_shutdown(async { err_result }, None).await.unwrap_err();
        assert_eq!(err.message, "boom");
    }

    // A token that exists but hasn't been cancelled doesn't interfere
    // with a future that resolves on its own.
    #[tokio::test]
    async fn test_race_shutdown_uncancelled_token_passes_through() {
        let token = CancellationToken::new();
        let ok_result: Result<i32, Error> = Ok(7);

        let result = race_shutdown(async { ok_result }, Some(&token)).await;
        assert_eq!(result.unwrap(), 7);
    }

    // A token cancelled before the future is even polled wins
    // immediately -- the future is never given a chance to resolve.
    #[tokio::test]
    async fn test_race_shutdown_already_cancelled_wins_immediately() {
        let token = CancellationToken::new();
        token.cancel();

        // `std::future::pending()` would hang forever if actually
        // awaited; using it here proves `race_shutdown` never polls
        // the future to completion once already cancelled.
        let err = race_shutdown(
            std::future::pending::<Result<i32, Error>>(),
            Some(&token),
        )
        .await
        .unwrap_err();

        assert!(err.message.contains("shutting down"), "{}", err.message);
    }

    // A token cancelled while the future is still in flight wins the
    // race and reports the shutdown, even though the future would
    // eventually have succeeded.
    #[tokio::test]
    async fn test_race_shutdown_cancelled_mid_flight_wins() {
        let token = CancellationToken::new();
        let token_for_task = token.clone();

        tokio::spawn(async move {
            sleep(Duration::from_millis(10)).await;
            token_for_task.cancel();
        });

        let slow_connect = async {
            sleep(Duration::from_secs(60)).await;
            Ok::<i32, Error>(99)
        };

        let err = race_shutdown(slow_connect, Some(&token)).await.unwrap_err();
        assert!(err.message.contains("shutting down"), "{}", err.message);
    }
}
