// Races an EPICS-archiver stream against an ACNET-logger stream for
// the *same* device and time range, forwarding whichever side first
// produces real data and dropping the other.
//
// Both inputs follow the shared `DataReplyResult` item contract (see
// `data_stream.rs`): a transport-level `Err` is terminal and must be
// forwarded. Beyond that, a side can also settle *without* an error
// in one of two ways:
//
//   - **Empty**: closes with no data item, or a final item with an
//     empty `data` vec -- the sentinel `archived_data`/`ArchiveStream`
//     use for "device exists, no data in this range". A normal,
//     successful outcome.
//
//   - **Status**: a single `StatusReply` item. DPM reports every
//     device-level condition this way -- "unknown device" (-3315,
//     which `epics_archived_data` also synthesizes for a non-2xx HTTP
//     response), "no archived data" (-3312), PEND, etc. A status is
//     *not* data: it says nothing about what the other archiver
//     holds, so it merely settles its side, exactly like Empty.
//
// Any other non-empty item is real data: a "win". The losing side's
// stream is dropped immediately, and every later item is forwarded
// from the winner unmodified. In particular, an ACNET status must
// never beat EPICS data -- the device may well be archived only in
// EPICS, in which case ACNET answers with a failure status.
//
// ACNET is the sole authority on device-level conditions (EPICS
// answers `200 OK`/empty for any PV it doesn't recognize, so it can
// never meaningfully disagree). If ACNET settles to a `Status`
// without EPICS winning, the race forwards that one `StatusReply` and
// closes, regardless of EPICS's outcome -- this is ordinary data, not
// an `Err`, matching how DPM itself reports it (see
// `reading_to_reply`) and how the GraphQL `StatusReply` union expects
// to see it. Any other combination means the device is valid: the
// race ends with one final empty-`data` `DataReply` (as
// `ArchiveStream` does) and closes. See `resolve_race` for the exact
// rule.
//
// A `Win` always beats an `Err` from the other side, even one seen in
// the same poll -- real data makes the other side's connectivity
// problem irrelevant. An error is held rather than reported while the
// other side is still `Pending`, giving it a chance to win later;
// it's reported only once the other side has also conclusively
// settled (with its own error, combined into one message, or a
// non-winning outcome that can't be trusted without the errored
// side's agreement).
//
// `ArchiveRace` is a state machine: each variant holds only the
// fields meaningful in that state (rather than an `Option`-laden flat
// struct), and `mem::replace` advances `self` wholesale so invalid
// field combinations are unrepresentable.
//
// `NOT_FOUND` names the "unknown device" code callers race against
// (`ACNET_DEVICE_NOT_FOUND_STATUS`). Status codes are now forwarded
// verbatim, so the race itself no longer needs to single it out; it
// remains a parameter only to keep the public signature stable.

use super::{DataReplyResult, global};
use async_graphql::Error;
use futures::{Stream, future::Either};
use futures_util::StreamExt;
use std::{
    mem,
    pin::Pin,
    task::{Context, Poll},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Outcome {
    // A single `StatusReply` carrying this code.
    Status(i16),
    Empty,
}

pub enum ArchiveRace<const NOT_FOUND: i16, SE, SA> {
    // Both sides are still in play.
    Both { epics: SE, acnet: SA },
    // EPICS has already settled (to `Empty` or `NotFound`) without
    // winning; only ACNET is still being polled.
    EpicsSettled { outcome: Outcome, acnet: SA },
    // Mirror of `EpicsSettled`: ACNET has settled, EPICS is still
    // being polled.
    AcnetSettled { outcome: Outcome, epics: SE },
    // EPICS has errored out, but ACNET hasn't yet conclusively
    // settled -- it's still being polled, and may yet win. The error
    // is held here rather than reported immediately.
    EpicsErrored { error: Error, acnet: SA },
    // Mirror of `EpicsErrored`: ACNET has errored, EPICS is still
    // being polled and may yet win.
    AcnetErrored { error: Error, epics: SE },
    // One side produced real data; it's now the sole, permanent
    // source of every subsequent item. `Either` already implements
    // `Stream` for two streams sharing an `Item` type, so there's no
    // need for a bespoke "which side won" enum here. The `bool` is
    // `true` once the winner has emitted a terminal item (its own
    // empty sentinel, or an `Err`); if it instead closes naturally
    // (as `epics_archived_data` does) we must synthesize the empty
    // sentinel ourselves -- see `empty_reply`.
    Won(Either<SE, SA>, bool),
    // The race has concluded without a winner (either a "device not
    // found" error, a combined/single transport error, or a
    // successful empty result was already yielded). No further items
    // will ever be produced.
    Done,
}

impl<const NOT_FOUND: i16, SE, SA> ArchiveRace<NOT_FOUND, SE, SA>
where
    SE: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    SA: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    pub fn new(epics: SE, acnet: SA) -> Self {
        ArchiveRace::Both { epics, acnet }
    }
}

#[inline(never)]
pub fn race_archives<const NOT_FOUND: i16, SE, SA>(
    epics: SE, acnet: SA,
) -> impl Stream<Item = DataReplyResult> + Send + 'static + Unpin
where
    SE: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    SA: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    ArchiveRace::<NOT_FOUND, SE, SA>::new(epics, acnet)
}

// What a single poll of one side of the race produced. Unlike the
// side itself, this never needs to carry the stream around: whoever
// calls `classify` already owns the stream directly (as a field
// pulled out of the enclosing `ArchiveRace` variant) and can wrap it
// in `Either` to become the race's winner itself.
enum Classified {
    Pending,
    Resolved(Outcome),
    Win(DataReplyResult),
    Error(Error),
}

fn classify<S>(stream: &mut S, ctxt: &mut Context<'_>) -> Classified
where
    S: Stream<Item = DataReplyResult> + Unpin,
{
    match stream.poll_next_unpin(ctxt) {
        Poll::Ready(Some(Err(e))) => Classified::Error(e),
        Poll::Ready(Some(Ok(reply))) => match reply.data.as_slice() {
            [] => Classified::Resolved(Outcome::Empty),
            [
                global::DataInfo {
                    result:
                        global::DataType::StatusReply(global::StatusReply {
                            status,
                        }),
                    ..
                },
            ] => Classified::Resolved(Outcome::Status(*status)),
            _ => Classified::Win(Ok(reply)),
        },
        // A natural close with no sentinel at all (e.g. the EPICS
        // archiver returned a 2xx response with zero data points) is
        // just as valid a "no data in range" result as an explicit
        // empty-array sentinel.
        Poll::Ready(None) => Classified::Resolved(Outcome::Empty),
        Poll::Pending => Classified::Pending,
    }
}

// The empty-`data` sentinel meaning "this device's archive is done".
// `DataMerge` (keyed per-device via `StreamMap` in `accelerator_data`)
// needs to see one for *each* device to take that device's
// `DataChannel` out of buffering mode; a bare close is silently
// dropped by `StreamMap` and leaves live data buffering until every
// other device's archive also finishes.
fn empty_reply() -> DataReplyResult {
    Ok(global::DataReply {
        ref_id: 0,
        data: vec![],
    })
}

// Builds the combined "X archiver unavailable" message for whichever
// side(s) reported a transport-level failure.
fn combine_errors(epics: Option<Error>, acnet: Option<Error>) -> Error {
    let message = match (epics, acnet) {
        (Some(e), Some(a)) => format!(
            "EPICS archiver unavailable: {}; ACNET logger unavailable: {}",
            e.message, a.message
        ),
        (Some(e), None) => format!("EPICS archiver unavailable: {}", e.message),
        (None, Some(a)) => format!("ACNET logger unavailable: {}", a.message),
        (None, None) => unreachable!("combine_errors called with no errors"),
    };

    Error::new(message)
}

// Both sides have now settled without either winning. ACNET alone
// decides the device-level verdict (see the module doc comment);
// `epics`'s outcome is kept as a parameter only so callers don't need
// special-casing at each of the three call sites below.
//
// If ACNET settled to a `Status`, forward that single `StatusReply`
// and close -- ordinary data, not an `Err` (see the module doc
// comment). Otherwise the device is valid: emit one final
// empty-`data` `DataReply` rather than simply closing, matching
// `ArchiveStream`'s own empty-array sentinel (see `empty_reply` for
// why a bare close isn't enough).
fn resolve_race(
    _epics: Outcome, acnet: Outcome,
) -> Poll<Option<DataReplyResult>> {
    Poll::Ready(Some(match acnet {
        Outcome::Status(status) => Ok(global::DataReply {
            ref_id: 0,
            data: vec![global::DataInfo {
                timestamp: 0.0,
                result: global::DataType::StatusReply(global::StatusReply {
                    status,
                }),
            }],
        }),
        Outcome::Empty => empty_reply(),
    }))
}

impl<const NOT_FOUND: i16, SE, SA> Stream for ArchiveRace<NOT_FOUND, SE, SA>
where
    SE: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    SA: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    type Item = DataReplyResult;

    fn poll_next(
        self: Pin<&mut Self>, ctxt: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        match mem::replace(this, ArchiveRace::Done) {
            ArchiveRace::Done => Poll::Ready(None),

            ArchiveRace::Won(mut winner, closed) => {
                match winner.poll_next_unpin(ctxt) {
                    Poll::Pending => {
                        *this = ArchiveRace::Won(winner, closed);
                        Poll::Pending
                    }
                    // Natural close with no terminal item (the
                    // successful EPICS path): emit the sentinel
                    // ourselves. `this` is already `Done`, so the
                    // following poll closes the stream.
                    Poll::Ready(None) if !closed => {
                        Poll::Ready(Some(empty_reply()))
                    }
                    Poll::Ready(None) => Poll::Ready(None),
                    Poll::Ready(Some(item)) => {
                        let closed = item
                            .as_ref()
                            .map_or(true, |reply| reply.data.is_empty());
                        *this = ArchiveRace::Won(winner, closed);
                        Poll::Ready(Some(item))
                    }
                }
            }

            ArchiveRace::Both {
                mut epics,
                mut acnet,
            } => match (classify(&mut epics, ctxt), classify(&mut acnet, ctxt))
            {
                // A win always takes absolute priority, even over an
                // error from the other side observed in this same
                // poll: real data from one archiver makes a
                // connectivity problem with the other irrelevant.
                (Classified::Win(item), _) => {
                    *this = ArchiveRace::Won(Either::Left(epics), false);
                    Poll::Ready(Some(item))
                }
                (_, Classified::Win(item)) => {
                    *this = ArchiveRace::Won(Either::Right(acnet), false);
                    Poll::Ready(Some(item))
                }

                // Neither side won. An error is held rather than
                // reported immediately unless the other side has
                // also conclusively settled (with its own error or a
                // non-winning outcome) -- it still might win later.
                (Classified::Error(e), Classified::Error(a)) => {
                    Poll::Ready(Some(Err(combine_errors(Some(e), Some(a)))))
                }
                (Classified::Error(e), Classified::Resolved(_)) => {
                    Poll::Ready(Some(Err(combine_errors(Some(e), None))))
                }
                (Classified::Resolved(_), Classified::Error(a)) => {
                    Poll::Ready(Some(Err(combine_errors(None, Some(a)))))
                }
                (Classified::Error(error), Classified::Pending) => {
                    *this = ArchiveRace::EpicsErrored { error, acnet };
                    Poll::Pending
                }
                (Classified::Pending, Classified::Error(error)) => {
                    *this = ArchiveRace::AcnetErrored { epics, error };
                    Poll::Pending
                }

                (Classified::Resolved(e), Classified::Resolved(a)) => {
                    resolve_race(e, a)
                }
                (Classified::Resolved(outcome), Classified::Pending) => {
                    *this = ArchiveRace::EpicsSettled { outcome, acnet };
                    Poll::Pending
                }
                (Classified::Pending, Classified::Resolved(outcome)) => {
                    *this = ArchiveRace::AcnetSettled { epics, outcome };
                    Poll::Pending
                }
                (Classified::Pending, Classified::Pending) => {
                    *this = ArchiveRace::Both { epics, acnet };
                    Poll::Pending
                }
            },

            ArchiveRace::EpicsSettled { outcome, mut acnet } => {
                match classify(&mut acnet, ctxt) {
                    Classified::Win(item) => {
                        *this = ArchiveRace::Won(Either::Right(acnet), false);
                        Poll::Ready(Some(item))
                    }
                    // EPICS didn't error -- only ACNET did -- so only
                    // ACNET's failure is reported.
                    Classified::Error(a) => {
                        Poll::Ready(Some(Err(combine_errors(None, Some(a)))))
                    }
                    Classified::Resolved(a_outcome) => {
                        resolve_race(outcome, a_outcome)
                    }
                    Classified::Pending => {
                        *this = ArchiveRace::EpicsSettled { outcome, acnet };
                        Poll::Pending
                    }
                }
            }

            ArchiveRace::AcnetSettled { mut epics, outcome } => {
                match classify(&mut epics, ctxt) {
                    Classified::Win(item) => {
                        *this = ArchiveRace::Won(Either::Left(epics), false);
                        Poll::Ready(Some(item))
                    }
                    Classified::Error(e) => {
                        Poll::Ready(Some(Err(combine_errors(Some(e), None))))
                    }
                    Classified::Resolved(e_outcome) => {
                        resolve_race(e_outcome, outcome)
                    }
                    Classified::Pending => {
                        *this = ArchiveRace::AcnetSettled { epics, outcome };
                        Poll::Pending
                    }
                }
            }

            ArchiveRace::EpicsErrored { error, mut acnet } => {
                match classify(&mut acnet, ctxt) {
                    // ACNET wins even though EPICS already errored --
                    // the held-onto error is simply discarded.
                    Classified::Win(item) => {
                        *this = ArchiveRace::Won(Either::Right(acnet), false);
                        Poll::Ready(Some(item))
                    }
                    Classified::Error(a) => Poll::Ready(Some(Err(
                        combine_errors(Some(error), Some(a)),
                    ))),
                    // ACNET settled without winning -- its "no data"/
                    // "not found" conclusion can't be trusted without
                    // EPICS's agreement, so the held-onto EPICS error
                    // is what gets reported.
                    Classified::Resolved(_) => Poll::Ready(Some(Err(
                        combine_errors(Some(error), None),
                    ))),
                    Classified::Pending => {
                        *this = ArchiveRace::EpicsErrored { error, acnet };
                        Poll::Pending
                    }
                }
            }

            ArchiveRace::AcnetErrored { mut epics, error } => {
                match classify(&mut epics, ctxt) {
                    Classified::Win(item) => {
                        *this = ArchiveRace::Won(Either::Left(epics), false);
                        Poll::Ready(Some(item))
                    }
                    Classified::Error(e) => Poll::Ready(Some(Err(
                        combine_errors(Some(e), Some(error)),
                    ))),
                    Classified::Resolved(_) => Poll::Ready(Some(Err(
                        combine_errors(None, Some(error)),
                    ))),
                    Classified::Pending => {
                        *this = ArchiveRace::AcnetErrored { epics, error };
                        Poll::Pending
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::super::archive_race;
    use super::{Error, global, race_archives};
    use futures::{
        poll,
        stream::{self, StreamExt},
    };
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll},
    };
    use tokio_stream::wrappers::ReceiverStream;

    const NOT_FOUND: i16 = -3315;

    fn data_info(ts: f64) -> global::DataInfo {
        global::DataInfo {
            timestamp: ts,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: ts,
            }),
        }
    }

    fn status_info(code: i16) -> global::DataInfo {
        global::DataInfo {
            timestamp: 0.0,
            result: global::DataType::StatusReply(global::StatusReply {
                status: code,
            }),
        }
    }

    fn ok(ts: f64) -> super::DataReplyResult {
        Ok(global::DataReply {
            ref_id: 0,
            data: vec![data_info(ts)],
        })
    }

    fn empty() -> super::DataReplyResult {
        Ok(global::DataReply {
            ref_id: 0,
            data: vec![],
        })
    }

    fn status(code: i16) -> super::DataReplyResult {
        Ok(global::DataReply {
            ref_id: 0,
            data: vec![status_info(code)],
        })
    }

    fn not_found() -> super::DataReplyResult {
        status(NOT_FOUND)
    }

    // A stream wrapper that records, via a shared flag, the moment
    // it is dropped -- used to prove the losing side of a race is
    // actually abandoned rather than merely ignored.
    struct DropNotify<S> {
        inner: S,
        flag: Arc<AtomicBool>,
    }

    impl<S> DropNotify<S> {
        fn new(inner: S, flag: Arc<AtomicBool>) -> Self {
            DropNotify { inner, flag }
        }
    }

    impl<S: futures::Stream + Unpin> futures::Stream for DropNotify<S> {
        type Item = S::Item;

        fn poll_next(
            mut self: Pin<&mut Self>, ctxt: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            Pin::new(&mut self.inner).poll_next(ctxt)
        }
    }

    impl<S> Drop for DropNotify<S> {
        fn drop(&mut self) {
            self.flag.store(true, Ordering::SeqCst);
        }
    }

    // -----------------------------------------------------------------------
    // Winning / drop-detection

    #[tokio::test]
    async fn test_epics_wins_drops_acnet() {
        let epics = stream::iter(vec![ok(1.0), ok(2.0)]);
        let dropped = Arc::new(AtomicBool::new(false));
        let acnet = DropNotify::new(
            stream::pending::<archive_race::DataReplyResult>(),
            dropped.clone(),
        );

        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(
            dropped.load(Ordering::SeqCst),
            "ACNET side should have been dropped once EPICS won"
        );
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_acnet_wins_drops_epics() {
        let acnet = stream::iter(vec![ok(1.0), ok(2.0)]);
        let dropped = Arc::new(AtomicBool::new(false));
        let epics = DropNotify::new(
            stream::pending::<archive_race::DataReplyResult>(),
            dropped.clone(),
        );

        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(
            dropped.load(Ordering::SeqCst),
            "EPICS side should have been dropped once ACNET won"
        );
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_additional_items_continue_through_the_winner() {
        let epics = stream::iter(vec![ok(1.0), ok(2.0), ok(3.0)]);
        let acnet = stream::iter(Vec::<archive_race::DataReplyResult>::new());
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(3.0)]);
        // The winner closed without its own sentinel (like the
        // EPICS path), so the race synthesizes one before closing.
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    // A winner that already emits its own empty sentinel (the ACNET
    // path) must not get a second, synthesized one.
    #[tokio::test]
    async fn test_winner_with_own_sentinel_is_not_given_a_second_one() {
        let epics = stream::iter(vec![ok(1.0), empty()]);
        let acnet = stream::pending::<archive_race::DataReplyResult>();
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    // A winner that dies with an error is terminal: no sentinel is
    // synthesized after the `Err`.
    #[tokio::test]
    async fn test_winner_error_is_not_followed_by_a_synthesized_sentinel() {
        let epics = stream::iter(vec![ok(1.0), Err(Error::new("boom"))]);
        let acnet = stream::pending::<archive_race::DataReplyResult>();
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(s.next().await.unwrap().is_err());
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Not-found / empty semantics

    // "Device not found" is ordinary, successful data -- the same
    // in-band `StatusReply` shape DPM itself uses -- never a
    // transport-level `Err`. See `resolve_race`'s doc comment.
    #[tokio::test]
    async fn test_both_not_found_yields_not_found_status_reply() {
        let epics = stream::iter(vec![not_found()]);
        let acnet = stream::iter(vec![not_found()]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let item = s.next().await.unwrap().unwrap();
        assert_eq!(item.data, vec![status_info(NOT_FOUND)]);
        assert!(s.next().await.is_none());
    }

    // An empty result is still a *terminal item*, not a silent close:
    // the race must emit one final `DataReply` with an empty `data`
    // vec (the same sentinel `ArchiveStream` itself uses) before
    // closing, so that per-device consumers multiplexing several
    // devices' races together (see `DataMerge`/`StreamMap` in
    // `accelerator_data`) can tell this specific device's archive is
    // done rather than mistaking a bare close for "nothing happened
    // yet". See `resolve_race`'s doc comment and the regression test
    // below for the full failure mode this guards against.
    #[tokio::test]
    async fn test_both_empty_yields_successful_empty_stream() {
        let epics = stream::iter(Vec::<archive_race::DataReplyResult>::new());
        let acnet = stream::iter(Vec::<archive_race::DataReplyResult>::new());
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let item = s.next().await.unwrap().unwrap();
        assert!(item.data.is_empty());
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_epics_not_found_acnet_empty_is_successful_empty_stream() {
        let epics = stream::iter(vec![not_found()]);
        let acnet = stream::iter(vec![empty()]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let item = s.next().await.unwrap().unwrap();
        assert!(item.data.is_empty());
        assert!(s.next().await.is_none());
    }

    // Regression test (postmortem / bug report): EPICS almost always
    // classifies as `Empty`, never `NotFound`, since its HTTP
    // endpoint answers `200 OK`/empty for any PV it doesn't
    // recognize. The previous `resolve_race` required *both* sides to
    // agree on `NotFound`, so ACNET's authoritative verdict was
    // silently discarded whenever EPICS merely shrugged with an empty
    // response -- the subscription closed as a quiet, successful
    // empty stream instead of reporting "not found". ACNET's verdict
    // must be trusted alone, forwarded the same way DPM reports it:
    // an in-band `StatusReply`, not an `Err` (an earlier fix attempt
    // used `Err`, which the `StatusReply` union member would never
    // see).
    #[tokio::test]
    async fn test_epics_empty_acnet_not_found_yields_not_found_status_reply() {
        let epics = stream::iter(vec![empty()]);
        let acnet = stream::iter(vec![not_found()]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let item = s.next().await.unwrap().unwrap();
        assert_eq!(item.data, vec![status_info(NOT_FOUND)]);
        assert!(s.next().await.is_none());
    }

    // Regression test (bug report): ACNET answers a device that is
    // archived in EPICS with a failure status (-3312). That status
    // used to count as a "win", dropping the EPICS side and sending
    // the error to the client even though EPICS had the data. A
    // status is *not* data: it only settles ACNET's side, leaving
    // EPICS free to win.
    #[tokio::test]
    async fn test_acnet_status_does_not_beat_epics_data() {
        const ACNET_FAILURE: i16 = -3312;

        // ACNET settles first (EPICS isn't ready yet), then EPICS
        // delivers its archived data.
        let acnet = stream::iter(vec![status(ACNET_FAILURE)]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(2);
        let epics = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert!(poll!(s.next()).is_pending());

        tx.send(ok(1.0)).await.unwrap();
        tx.send(ok(2.0)).await.unwrap();
        drop(tx);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    // Same as above, but both sides answer in the very same poll.
    #[tokio::test]
    async fn test_acnet_status_does_not_beat_epics_data_in_the_same_poll() {
        let epics = stream::iter(vec![ok(1.0)]);
        let acnet = stream::iter(vec![status(-3312)]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert!(s.next().await.unwrap().unwrap().data.is_empty());
        assert!(s.next().await.is_none());
    }

    // If EPICS has nothing either, ACNET's status is the only
    // information available, so it is still forwarded (as in-band
    // data, like DPM reports it) rather than lost.
    #[tokio::test]
    async fn test_acnet_status_is_forwarded_when_epics_has_no_data() {
        let epics = stream::iter(vec![empty()]);
        let acnet = stream::iter(vec![status(42)]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert_eq!(
            s.next().await.unwrap().unwrap().data,
            vec![status_info(42)]
        );
        assert!(s.next().await.is_none());
    }

    // ACNET's status doesn't settle the race while EPICS is still
    // in flight.
    #[tokio::test]
    async fn test_acnet_status_waits_for_epics() {
        let epics = stream::pending::<archive_race::DataReplyResult>();
        let acnet = stream::iter(vec![status(42)]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert!(poll!(s.next()).is_pending());
    }

    // -----------------------------------------------------------------------
    // Transport errors -- a `Win` must always beat an `Err` from the
    // other side, and an `Err` must never resolve the race while the
    // other side could still win on a later poll. These reproduce a
    // real-world bug report: an EPICS connectivity error was
    // surfacing to the client even though the ACNET logger (the
    // winning side) had perfectly valid data for the device.

    #[tokio::test]
    async fn test_win_beats_error_from_other_side_in_the_same_poll() {
        let epics = stream::iter(vec![Err(Error::new("connection refused"))]);
        let acnet = stream::iter(vec![ok(1.0)]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        // ACNET's data must win outright -- the simultaneous EPICS
        // error must never surface to the client.
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
    }

    #[tokio::test]
    async fn test_error_does_not_resolve_race_while_other_side_still_pending() {
        let epics = stream::iter(vec![Err(Error::new("connection refused"))]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(1);
        let acnet = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        // EPICS's error alone must not resolve the race while ACNET
        // hasn't even reported anything yet -- it might still win.
        assert!(poll!(s.next()).is_pending());

        tx.send(ok(1.0)).await.unwrap();
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
    }

    #[tokio::test]
    async fn test_acnet_wins_on_a_later_poll_after_epics_already_errored() {
        let epics = stream::iter(vec![Err(Error::new("connection refused"))]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(2);
        let acnet = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        // Drive the EPICS error into the held `EpicsErrored` state.
        assert!(poll!(s.next()).is_pending());

        // ACNET answers afterwards -- its data must still win, and
        // keep winning for subsequent items too.
        tx.send(ok(1.0)).await.unwrap();
        tx.send(ok(2.0)).await.unwrap();
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(1.0)]);
        assert_eq!(s.next().await.unwrap().unwrap().data, vec![data_info(2.0)]);
    }

    #[tokio::test]
    async fn test_both_errors_are_combined_into_one_message() {
        let epics = stream::iter(vec![Err(Error::new("epics down"))]);
        let acnet = stream::iter(vec![Err(Error::new("acnet down"))]);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let e = s.next().await.unwrap().unwrap_err();
        assert!(
            e.message.contains("EPICS archiver unavailable: epics down"),
            "{}",
            e.message
        );
        assert!(
            e.message.contains("ACNET logger unavailable: acnet down"),
            "{}",
            e.message
        );
    }

    #[tokio::test]
    async fn test_epics_error_then_acnet_resolves_without_winning_reports_epics_error()
     {
        let epics = stream::iter(vec![Err(Error::new("connection refused"))]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(1);
        let acnet = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert!(poll!(s.next()).is_pending());

        // ACNET resolves to "not found" without winning -- that
        // can't be trusted without EPICS's agreement, so the
        // held-onto EPICS error is what gets reported.
        tx.send(not_found()).await.unwrap();
        let e = s.next().await.unwrap().unwrap_err();
        assert!(
            e.message.contains("EPICS archiver unavailable"),
            "{}",
            e.message
        );
        assert!(e.message.contains("connection refused"), "{}", e.message);
    }

    #[tokio::test]
    async fn test_acnet_error_then_epics_resolves_without_winning_reports_acnet_error()
     {
        let acnet = stream::iter(vec![Err(Error::new("connection refused"))]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(1);
        let epics = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert!(poll!(s.next()).is_pending());

        tx.send(empty()).await.unwrap();
        let e = s.next().await.unwrap().unwrap_err();
        assert!(
            e.message.contains("ACNET logger unavailable"),
            "{}",
            e.message
        );
        assert!(e.message.contains("connection refused"), "{}", e.message);
    }

    #[tokio::test]
    async fn test_settled_side_then_other_side_errors_reports_only_that_error()
    {
        // EPICS resolves first (no error, no win); ACNET errors
        // afterwards. Since EPICS never errored, only ACNET's
        // failure should be reported.
        let epics = stream::iter(vec![empty()]);
        let (tx, rx) =
            tokio::sync::mpsc::channel::<archive_race::DataReplyResult>(1);
        let acnet = ReceiverStream::new(rx);
        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        assert!(poll!(s.next()).is_pending());

        tx.send(Err(Error::new("acnet transport reset")))
            .await
            .unwrap();
        let e = s.next().await.unwrap().unwrap_err();
        assert!(
            e.message.contains("ACNET logger unavailable"),
            "{}",
            e.message
        );
        assert!(!e.message.contains("EPICS"), "{}", e.message);
    }

    // -----------------------------------------------------------------------
    // End-to-end pipeline tests: `race_archives` composed with the
    // other combinators exactly as `accelerator_data` wires them
    // together (as the archive leg of `merge`, then `end_stream_at`,
    // then `with_shutdown`). These confirm the race's output is
    // handled correctly by the rest of the pipeline in both the
    // winning and the "device not found" cases.

    use super::super::{end_stream_at, merge, with_shutdown};
    use tokio_util::sync::CancellationToken;

    // NOTE: `super` inside this `test` module refers to the
    // `archive_race` module itself, so `super::super` reaches the
    // parent `data_stream` module where `merge`/`end_stream_at`/
    // `with_shutdown` are re-exported.

    #[tokio::test]
    async fn test_e2e_winning_side_data_flows_through_full_pipeline() {
        let epics = stream::iter(vec![ok(1.0), ok(2.0), empty()]);
        let acnet = stream::pending::<archive_race::DataReplyResult>();
        let raced = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let merged = merge(
            Some(raced),
            None::<stream::Pending<archive_race::DataReplyResult>>,
        );
        let ended = end_stream_at(merged, 1, None);
        let token = CancellationToken::new();
        let mut s = with_shutdown(ended, token);

        let mut all_data = Vec::new();
        while let Some(item) = s.next().await {
            all_data.extend(item.unwrap().data);
        }

        assert_eq!(all_data, vec![data_info(1.0), data_info(2.0)]);
    }

    #[tokio::test]
    async fn test_e2e_both_not_found_yields_not_found_status_reply() {
        let epics = stream::iter(vec![not_found()]);
        let acnet = stream::iter(vec![not_found()]);
        let raced = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let merged = merge(
            Some(raced),
            None::<stream::Pending<archive_race::DataReplyResult>>,
        );
        let ended = end_stream_at(merged, 1, None);
        let token = CancellationToken::new();
        let mut s = with_shutdown(ended, token);

        let item = s.next().await.unwrap().unwrap();
        assert_eq!(item.data, vec![status_info(NOT_FOUND)]);
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn test_e2e_acnet_wins_despite_epics_error_flows_through_full_pipeline()
     {
        // This is the exact scenario from the bug report: a valid
        // ACNET device with real data in range, while EPICS can't be
        // reached. The client must see ACNET's data, not an error.
        let epics = stream::iter(vec![Err(Error::new("EPICS unreachable"))]);
        let acnet = stream::iter(vec![ok(1.0), empty()]);
        let raced = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        let merged = merge(
            Some(raced),
            None::<stream::Pending<archive_race::DataReplyResult>>,
        );
        let ended = end_stream_at(merged, 1, None);
        let token = CancellationToken::new();
        let mut s = with_shutdown(ended, token);

        let mut all_data = Vec::new();
        while let Some(item) = s.next().await {
            all_data.extend(item.unwrap().data);
        }

        assert_eq!(all_data, vec![data_info(1.0)]);
    }

    // -----------------------------------------------------------------------
    // Regression test (code-review finding): a successful-but-empty
    // race used to close with a bare `Ready(None)` instead of the
    // empty-`data` sentinel every other archive source emits (see
    // `ArchiveStream`). Harmless for a single device, but fatal once
    // several devices' races are multiplexed via `StreamMap` (as
    // `accelerator_data` does): `StreamMap` just drops the closed
    // entry, so `DataMerge` never sees a sentinel for that `ref_id`
    // and its `DataChannel` stays `Buffering` until every other
    // device's race also finishes -- silently accumulating live data
    // until the buffer overflows and tears down the whole merged
    // subscription.
    //
    // This test reproduces it directly: two devices share one
    // `StreamMap`. Device 0's race resolves "empty" immediately;
    // device 1's race never resolves (an archive query still in
    // flight). Device 0's live data must still arrive promptly,
    // without waiting on device 1.
    #[tokio::test]
    async fn test_empty_race_in_multi_device_streammap_does_not_starve_sibling_live_data()
     {
        // Each device's race is boxed into the same trait-object type
        // before being handed to `StreamMap`, exactly as
        // `accelerator_data` would need to if its devices' concrete
        // epics/acnet stream types ever differed -- `StreamMap`
        // requires every entry to share one concrete `Stream` type,
        // and `race_archives`'s own return type is an opaque `impl
        // Stream` whose identity depends on its input streams'
        // concrete types.

        // Device 0: both archivers resolve to "empty" immediately.
        let dev0_epics =
            stream::iter(Vec::<archive_race::DataReplyResult>::new());
        let dev0_acnet =
            stream::iter(Vec::<archive_race::DataReplyResult>::new());
        let dev0_race: Pin<
            Box<
                dyn futures::Stream<Item = archive_race::DataReplyResult>
                    + Send,
            >,
        > = Box::pin(race_archives::<NOT_FOUND, _, _>(dev0_epics, dev0_acnet));

        // Device 1: neither archiver ever resolves -- stands in for a
        // device whose archive query is still in flight.
        let dev1_epics = stream::pending::<archive_race::DataReplyResult>();
        let dev1_acnet = stream::pending::<archive_race::DataReplyResult>();
        let dev1_race: Pin<
            Box<
                dyn futures::Stream<Item = archive_race::DataReplyResult>
                    + Send,
            >,
        > = Box::pin(race_archives::<NOT_FOUND, _, _>(dev1_epics, dev1_acnet));

        // Multiplex both devices' races together keyed by `ref_id`,
        // exactly as `accelerator_data` does via `tokio_stream::
        // StreamMap`.
        let mut streams = tokio_stream::StreamMap::new();
        streams.insert(0i32, dev0_race);
        streams.insert(1i32, dev1_race);

        let archived =
            tokio_stream::StreamExt::map(
                streams,
                |(id, result)| match result {
                    Ok(mut reply) => {
                        reply.ref_id = id;
                        Ok(reply)
                    }
                    Err(e) => Err(e),
                },
            );

        // Device 0's live data arrives "concurrently" with the
        // archive race -- it must be buffered only until device 0's
        // own archive sentinel arrives, never until device 1 settles.
        let live_input = vec![Ok(global::DataReply {
            ref_id: 0,
            data: vec![data_info(1.0)],
        })];

        let mut s = merge(Some(archived), Some(stream::iter(live_input)));

        // Device 0's live data must be delivered -- proving its
        // empty archive sentinel reached `DataMerge` and flipped its
        // channel out of buffering, without ever waiting on device
        // 1's archive race (which never resolves). Before the fix,
        // this would hang forever (no sentinel ever reaches
        // `DataMerge` for device 0), so the bounded timeout is what
        // turns that hang into a clean test failure instead of a
        // stuck test suite.
        let item = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            s.next(),
        )
        .await
        .expect(
            "device 0's live data must not be starved by device 1's \
             still-pending archive race",
        )
        .unwrap()
        .unwrap();

        assert_eq!(item.ref_id, 0);
        assert_eq!(item.data, vec![data_info(1.0)]);
    }

    // -----------------------------------------------------------------------
    // Regression test (code-review finding): the sentinel contract
    // also applies when a race has a *winner*. The successful EPICS
    // path ends naturally after its data, with no empty sentinel, so
    // `ArchiveRace` used to forward that bare close. `StreamMap` then
    // silently dropped the device's entry, `DataMerge` never saw an
    // empty archive reply for that `ref_id`, and its live data stayed
    // buffered until *every* device's archive finished (delayed, or
    // overflowing and killing the whole subscription).
    //
    // Device 0: EPICS wins with finite data then closes; ACNET never
    // answers. Device 1: neither archiver ever answers. Device 0's
    // live data must still flow without waiting on device 1.
    #[tokio::test]
    async fn test_winning_finite_epics_stream_in_multi_device_streammap_does_not_starve_live_data()
     {
        type Boxed = Pin<
            Box<
                dyn futures::Stream<Item = archive_race::DataReplyResult>
                    + Send,
            >,
        >;

        let dev0: Boxed = Box::pin(race_archives::<NOT_FOUND, _, _>(
            stream::iter(vec![ok(1.0)]),
            stream::pending::<archive_race::DataReplyResult>(),
        ));
        let dev1: Boxed = Box::pin(race_archives::<NOT_FOUND, _, _>(
            stream::pending::<archive_race::DataReplyResult>(),
            stream::pending::<archive_race::DataReplyResult>(),
        ));

        let mut streams = tokio_stream::StreamMap::new();
        streams.insert(0i32, dev0);
        streams.insert(1i32, dev1);

        let archived = tokio_stream::StreamExt::map(streams, |(id, result)| {
            result.map(|mut reply| {
                reply.ref_id = id;
                reply
            })
        });

        let live_input = vec![Ok(global::DataReply {
            ref_id: 0,
            data: vec![data_info(2.0)],
        })];

        let mut s = merge(Some(archived), Some(stream::iter(live_input)));
        let next = std::time::Duration::from_millis(200);

        // Device 0's archived data comes first...
        let item = tokio::time::timeout(next, s.next())
            .await
            .expect("archived data should arrive")
            .unwrap()
            .unwrap();
        assert_eq!((item.ref_id, item.data), (0, vec![data_info(1.0)]));

        // ...then its live data, even though device 1's archive is
        // still in flight. Without the synthesized sentinel this
        // times out: the live reading sits in device 0's buffer.
        let item = tokio::time::timeout(next, s.next())
            .await
            .expect(
                "device 0's live data must not be starved by device 1's \
                 still-pending archive race",
            )
            .unwrap()
            .unwrap();
        assert_eq!((item.ref_id, item.data), (0, vec![data_info(2.0)]));
    }

    // -----------------------------------------------------------------------
    // Regression test: `archived_data_race` originally `.await`ed
    // both archivers' connect futures with `tokio::join!` before
    // constructing the race, so a slow-to-connect EPICS archiver
    // delayed the whole subscription even when ACNET was ready
    // instantly. The fix wraps each connect future in
    // `data_stream::lazy_connect` so `race_archives` polls both
    // sides' connect-then-stream pipeline on every wake-up instead of
    // requiring either to finish up front. This test proves it:
    // EPICS's connect future never resolves, yet ACNET still wins
    // well within a tight, bounded timeout.

    use super::super::lazy_connect;

    #[tokio::test]
    async fn test_lazy_connect_lets_fast_side_win_without_awaiting_slow_connect()
     {
        // Never resolves -- stands in for a slow/unreachable EPICS
        // archiver whose connect attempt hasn't timed out yet.
        let epics = lazy_connect(std::future::pending::<
            Result<stream::Pending<archive_race::DataReplyResult>, Error>,
        >());

        // Resolves immediately with real data, exactly like a healthy
        // ACNET logger connection.
        let acnet = lazy_connect(async { Ok(stream::iter(vec![ok(1.0)])) });

        let mut s = race_archives::<NOT_FOUND, _, _>(epics, acnet);

        // If `race_archives` ever went back to awaiting both connects
        // up front, this would hang forever and the surrounding
        // `timeout` would fire instead of the assertion below.
        let item = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            s.next(),
        )
        .await
        .expect("race should not wait on the stuck EPICS connect");

        assert_eq!(item.unwrap().unwrap().data, vec![data_info(1.0)]);
    }
}
