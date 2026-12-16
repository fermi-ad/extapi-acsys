use super::{DataReplyResult, global};
use futures::{Stream, future::Either};
use futures_util::StreamExt;
use std::{collections::HashSet, pin::Pin, task::Poll};

pub struct EndOnDate<S>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    s: S,
    end_date: f64,
    remaining: HashSet<i32>,

    // Set once a transport-level `Err` has been forwarded. Once set,
    // the inner stream (whose upstream has already closed/failed) is
    // never polled again.
    done: bool,
}

impl<S> EndOnDate<S>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    pub fn new(s: S, end_date: f64, total: i32) -> Self {
        EndOnDate {
            s,
            end_date,
            remaining: (0..total).collect(),
            done: false,
        }
    }
}

#[inline(never)]
pub fn end_stream_at(
    s: impl Stream<Item = DataReplyResult> + Send + 'static + Unpin,
    total: i32, end_date: Option<f64>,
) -> impl Stream<Item = DataReplyResult> + Send + 'static + Unpin {
    if let Some(ts) = end_date {
        Either::Left(EndOnDate::new(s, ts, total))
    } else {
        Either::Right(s)
    }
}

impl<S> Stream for EndOnDate<S>
where
    S: Stream<Item = DataReplyResult> + Send + 'static + Unpin,
{
    type Item = DataReplyResult;

    fn poll_next(
        mut self: Pin<&mut Self>, ctxt: &mut std::task::Context<'_>,
    ) -> Poll<Option<<Self as Stream>::Item>> {
        if self.done {
            return Poll::Ready(None);
        }

        loop {
            match self.s.poll_next_unpin(ctxt) {
                Poll::Ready(Some(Err(e))) => {
                    self.done = true;
                    break Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(Some(Ok(mut v))) => {
                    // Drop any reading past `end_date` -- except a
                    // `StatusReply`, which is DPM's in-band "device
                    // not found"/error notification (see
                    // `reading_to_reply`) rather than real device
                    // data. It's stamped with a synthetic `now()`
                    // timestamp, which for any historical/archived
                    // query (where `end_date` is necessarily in the
                    // past) is always later than `end_date` -- so
                    // without this exemption it would always be
                    // truncated away, silently discarding DPM's
                    // report and leaving the client with no data and
                    // no error at all. This mirrors the exemption
                    // `DataMerge::filter_and_update_latest` already
                    // applies one stage earlier in the pipeline.

                    v.data.retain(|info| {
                        info.timestamp <= self.end_date
                            || matches!(
                                info.result,
                                global::DataType::StatusReply(_)
                            )
                    });

                    // If the data is empty, then we need to remove the
                    // ref ID from our set to mark that device as complete.

                    if v.data.is_empty() {
                        self.remaining.remove(&v.ref_id);

                        // If all the devices have exceeded the end time,
                        // close the stream.

                        if self.remaining.is_empty() {
                            self.done = true;
                            break Poll::Ready(None);
                        }

                        // We pulled data from the stream but aren't
                        // forwarding it on. We have to loop again to
                        // poll the stream because there is currently
                        // no waker registered with it.

                        continue;
                    } else {
                        // A fatal (negative) `StatusReply` is that
                        // device's last word -- DPM sends nothing more
                        // for it (see `DataMerge::
                        // filter_and_update_latest`, which also stops
                        // at one) -- so it's finished, just as if it
                        // had run past `end_date`. Without this, a
                        // device that failed never leaves `remaining`
                        // and `end_date` can't close the stream while
                        // a live leg is attached. A warning
                        // (positive) status is not terminal: real
                        // data may follow it.
                        //
                        // The item itself is still forwarded; `done`
                        // makes the following poll close the stream.

                        if v.data.iter().any(|info| {
                            matches!(
                                info.result,
                                global::DataType::StatusReply(
                                    global::StatusReply { status }
                                ) if status < 0
                            )
                        }) {
                            self.remaining.remove(&v.ref_id);
                            self.done = self.remaining.is_empty();
                        }
                        break Poll::Ready(Some(Ok(v)));
                    }
                }
                Poll::Ready(None) => {
                    self.done = true;
                    break Poll::Ready(None);
                }
                Poll::Pending => break Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::global;

    fn data_info(ts: f64) -> global::DataInfo {
        global::DataInfo {
            timestamp: ts,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: ts / 2.0,
            }),
        }
    }

    fn ok(ref_id: i32, data: Vec<global::DataInfo>) -> super::DataReplyResult {
        Ok(global::DataReply { ref_id, data })
    }

    // -----------------------------------------------------------------------
    // Original tests (kept intact)

    #[tokio::test]
    async fn test_end_time() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            // device channel 0 receives two data points. These should
            // go through.
            ok(0, vec![data_info(100.0), data_info(110.0)]),
            // Another data point for device 0. This timestamp exceeds the
            // end time so it shouldn't get sent.
            ok(0, vec![data_info(120.0)]),
            // A different device has a data point. It should go through.
            ok(1, vec![data_info(100.0)]),
            // Shouldn't return the second element. And the stream should
            // close after sending this data.
            ok(1, vec![data_info(110.0), data_info(120.0)]),
            ok(0, vec![data_info(130.0)]),
        ];

        {
            let mut s = super::end_stream_at(
                stream::iter(input.clone()),
                2,
                Some(115.0),
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 0,
                    data: vec![data_info(100.0), data_info(110.0)]
                }
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 1,
                    data: vec![data_info(100.0)]
                },
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 1,
                    data: vec![data_info(110.0)]
                },
            );

            assert!(s.next().await.is_none());
        }
        {
            let mut s =
                super::end_stream_at(stream::iter(input.clone()), 2, None);

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 0,
                    data: vec![data_info(100.0), data_info(110.0)]
                }
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 0,
                    data: vec![data_info(120.0)]
                },
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 1,
                    data: vec![data_info(100.0)]
                },
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 1,
                    data: vec![data_info(110.0), data_info(120.0)]
                },
            );

            assert_eq!(
                s.next().await.unwrap().unwrap(),
                global::DataReply {
                    ref_id: 0,
                    data: vec![data_info(130.0)]
                },
            );

            assert!(s.next().await.is_none());
        }
    }

    #[test]
    fn test_pending() {
        use futures::FutureExt;
        use futures::stream::{self, StreamExt};

        let mut s = super::end_stream_at(stream::pending(), 2, Some(115.0));

        assert!(s.next().now_or_never().is_none());
    }

    // -----------------------------------------------------------------------
    // end_date = None (Either::Right pass-through path)

    // With no end_date the stream is a transparent pass-through.
    #[tokio::test]
    async fn test_no_end_date_passes_all_data_through() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            ok(0, vec![data_info(1.0), data_info(2.0)]),
            ok(0, vec![data_info(3.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, None);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(1.0), data_info(2.0)]);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(3.0)]);

        assert!(s.next().await.is_none());
    }

    // With no end_date and an empty source the stream closes immediately.
    #[tokio::test]
    async fn test_no_end_date_empty_source_closes_immediately() {
        use futures::stream::{self, StreamExt};

        let input: Vec<super::DataReplyResult> = vec![];
        let mut s = super::end_stream_at(stream::iter(input), 1, None);

        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Empty source stream

    // An empty source with an end_date closes immediately.
    #[tokio::test]
    async fn test_empty_source_with_end_date_closes_immediately() {
        use futures::stream::{self, StreamExt};

        let input: Vec<super::DataReplyResult> = vec![];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(100.0));

        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Single-device scenarios

    // Single device, all data within end_date → all forwarded; stream closes
    // when the source closes naturally.
    #[tokio::test]
    async fn test_single_device_all_within_end_date() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            ok(0, vec![data_info(10.0), data_info(20.0)]),
            ok(0, vec![data_info(30.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(100.0));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(10.0), data_info(20.0)]);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(30.0)]);

        assert!(s.next().await.is_none());
    }

    // Single device, first packet entirely exceeds end_date → data truncated
    // to empty, device removed, stream closes immediately.
    #[tokio::test]
    async fn test_single_device_first_packet_entirely_beyond_end_date() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            // All timestamps exceed end_date of 5.0.
            ok(0, vec![data_info(10.0), data_info(20.0)]),
            // Must never be delivered.
            ok(0, vec![data_info(30.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(5.0));

        // The packet is truncated to empty → device removed → stream closes.
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Timestamp boundary tests

    // A timestamp exactly equal to end_date must be included (`<=`).
    #[tokio::test]
    async fn test_timestamp_exactly_at_end_date_is_included() {
        use futures::stream::{self, StreamExt};

        let input = vec![ok(0, vec![data_info(100.0), data_info(115.0)])];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(115.0));

        let r = s.next().await.unwrap().unwrap();
        // Both points must be present (115.0 == end_date).
        assert_eq!(r.data, vec![data_info(100.0), data_info(115.0)]);

        assert!(s.next().await.is_none());
    }

    // A timestamp one epsilon above end_date must be excluded.
    #[tokio::test]
    async fn test_timestamp_just_above_end_date_is_excluded() {
        use futures::stream::{self, StreamExt};

        let end = 115.0_f64;
        let just_above = end + f64::EPSILON * end; // next representable f64 above 115.0

        let input = vec![ok(0, vec![data_info(100.0), data_info(just_above)])];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(end));

        let r = s.next().await.unwrap().unwrap();
        // Only 100.0 survives; just_above is truncated.
        assert_eq!(r.data, vec![data_info(100.0)]);

        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Multi-device scenarios

    // Two devices: device 0 exceeds end_date first; stream stays open until
    // device 1 also exceeds it.
    #[tokio::test]
    async fn test_two_devices_one_exceeds_before_other() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            // Device 0 exceeds end_date immediately.
            ok(0, vec![data_info(200.0)]),
            // Device 1 still has valid data.
            ok(1, vec![data_info(50.0), data_info(100.0)]),
            // Device 1 now exceeds end_date → stream closes.
            ok(1, vec![data_info(200.0)]),
            // Must never be delivered.
            ok(0, vec![data_info(300.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 2, Some(150.0));

        // Device 0's packet is entirely beyond end_date → silently dropped.
        // Device 1's first packet passes through.
        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.ref_id, 1);
        assert_eq!(r.data, vec![data_info(50.0), data_info(100.0)]);

        // Device 1's second packet exceeds end_date → both devices done → close.
        assert!(s.next().await.is_none());
    }

    // A packet that is partially within and partially beyond end_date is
    // truncated at the boundary.
    #[tokio::test]
    async fn test_partial_packet_truncated_at_end_date() {
        use futures::stream::{self, StreamExt};

        let input = vec![ok(
            0,
            vec![
                data_info(10.0),
                data_info(20.0),
                data_info(30.0), // beyond end_date of 25.0
                data_info(40.0), // beyond end_date of 25.0
            ],
        )];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(25.0));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(10.0), data_info(20.0)]);

        // Device 0 is now done → stream closes.
        assert!(s.next().await.is_none());
    }

    // Source closes naturally before any device exceeds end_date → stream
    // closes too (the `Poll::Ready(None)` arm).
    #[tokio::test]
    async fn test_source_closes_naturally_before_end_date() {
        use futures::stream::{self, StreamExt};

        let input =
            vec![ok(0, vec![data_info(1.0)]), ok(1, vec![data_info(2.0)])];
        // end_date is far in the future — source will close first.
        let mut s = super::end_stream_at(stream::iter(input), 2, Some(9999.0));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.ref_id, 0);
        assert_eq!(r.data, vec![data_info(1.0)]);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.ref_id, 1);
        assert_eq!(r.data, vec![data_info(2.0)]);

        // Source exhausted → stream closes.
        assert!(s.next().await.is_none());
    }

    // A device sends multiple packets all within end_date, then one that
    // exceeds it — only the exceeding packet triggers device removal.
    #[tokio::test]
    async fn test_device_sends_multiple_valid_packets_then_exceeds() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            ok(0, vec![data_info(10.0)]),
            ok(0, vec![data_info(20.0)]),
            ok(0, vec![data_info(30.0)]),
            // This packet exceeds end_date of 25.0.
            ok(0, vec![data_info(40.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(25.0));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(10.0)]);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(20.0)]);

        // 30.0 > 25.0 → truncated to empty → device removed → stream closes.
        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Error-propagation / resource-leak tests

    // A transport-level `Err` is forwarded immediately, bypassing the
    // ref_id/end-date bookkeeping entirely, and the stream closes for
    // good -- the inner stream must never be polled again.
    #[tokio::test]
    async fn test_transport_error_is_forwarded_and_closes_stream() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            ok(0, vec![data_info(1.0)]),
            Err(async_graphql::Error::new("upstream transport failed")),
            // Must never be delivered.
            ok(0, vec![data_info(2.0)]),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, Some(100.0));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(1.0)]);

        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.message, "upstream transport failed");

        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
    }

    // The same, but on the `end_date = None` pass-through path.
    #[tokio::test]
    async fn test_transport_error_on_pass_through_path() {
        use futures::stream::{self, StreamExt};

        let input = vec![
            ok(0, vec![data_info(1.0)]),
            Err(async_graphql::Error::new("pass-through failure")),
        ];
        let mut s = super::end_stream_at(stream::iter(input), 1, None);

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![data_info(1.0)]);

        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.message, "pass-through failure");

        assert!(s.next().await.is_none());
    }

    // -----------------------------------------------------------------------
    // Regression test for a real bug (see postmortem / live-reproduction):
    // DPM's in-band "device not found"/error `StatusReply` (see
    // `reading_to_reply`) is stamped with a synthetic `now()` timestamp,
    // not a real data timestamp. For any historical/archived query --
    // where `end_date` is necessarily in the past -- that synthetic
    // "now" timestamp is always *greater* than `end_date`, so this
    // stage's `partition_point(|info| info.timestamp <= self.end_date)`
    // truncates it away just like genuinely-too-late real data. The
    // whole item becomes empty and is silently dropped, and the client
    // sees the subscription quietly `complete` with no items and no
    // error at all -- even though DPM clearly reported a problem.
    //
    // `StatusReply` items must be exempt from this truncation, exactly
    // like `DataMerge::filter_and_update_latest` already exempts them
    // one stage earlier in the pipeline.
    // Stands in for `reading_to_reply`'s synthetic `now()` timestamp:
    // any value far later than every `end_date` used by these tests.
    const SYNTHETIC_NOW: f64 = 1_000_000_000.0;

    fn status_info(code: i16) -> global::DataInfo {
        global::DataInfo {
            timestamp: SYNTHETIC_NOW,
            result: global::DataType::StatusReply(global::StatusReply {
                status: code,
            }),
        }
    }

    #[tokio::test]
    async fn test_status_reply_survives_past_end_date() {
        use futures::stream::{self, StreamExt};

        // end_date is far in the past; the StatusReply's synthetic
        // `now()` timestamp is necessarily far later than it.
        let past_end_date = 100.0;
        let input = vec![ok(0, vec![status_info(-3312)])];
        let mut s =
            super::end_stream_at(stream::iter(input), 1, Some(past_end_date));

        let r = s
            .next()
            .await
            .expect("a StatusReply must never be silently dropped")
            .unwrap();
        assert_eq!(r.data, vec![status_info(-3312)]);
    }

    // A `StatusReply` mixed in with real, too-late data: the real data
    // is still truncated away, but the status survives.
    #[tokio::test]
    async fn test_status_reply_survives_alongside_truncated_real_data() {
        use futures::stream::{self, StreamExt};

        let past_end_date = 100.0;
        let input =
            vec![ok(0, vec![data_info(1_000_000.0), status_info(-3312)])];
        let mut s =
            super::end_stream_at(stream::iter(input), 1, Some(past_end_date));

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![status_info(-3312)]);
    }

    // -----------------------------------------------------------------------
    // Regression tests for H3: a device that reports a fatal
    // `StatusReply` is finished -- DPM never sends it anything else --
    // so it must be removed from `remaining`. Otherwise `endTime` can
    // never close the stream while a live leg (which, unlike
    // `stream::iter`, doesn't close by itself) is still attached.
    //
    // `source` below is `input` followed by a stream that never
    // yields or closes, standing in for an open live-data leg.

    use futures::stream::{self, Stream, StreamExt};
    use std::time::Duration;

    const SHORT: Duration = Duration::from_millis(200);

    fn then_open(
        input: Vec<super::DataReplyResult>,
    ) -> impl Stream<Item = super::DataReplyResult> + Send + Unpin + 'static
    {
        stream::iter(input).chain(stream::pending())
    }

    // The only device reports a fatal status: it's forwarded, then the
    // stream must close rather than wait for the (open) source.
    #[tokio::test]
    async fn test_fatal_status_from_only_device_closes_stream() {
        let mut s = super::end_stream_at(
            then_open(vec![ok(0, vec![status_info(-3312)])]),
            1,
            Some(100.0),
        );

        let r = s.next().await.unwrap().unwrap();
        assert_eq!(r.data, vec![status_info(-3312)]);

        let next = tokio::time::timeout(SHORT, s.next())
            .await
            .expect("stream stayed open after every device was finished");
        assert!(next.is_none());
    }

    // One device reports a fatal status, the other runs past
    // `end_date`: both are finished, so the stream must close.
    #[tokio::test]
    async fn test_fatal_status_device_counts_as_finished() {
        let mut s = super::end_stream_at(
            then_open(vec![
                ok(0, vec![status_info(-3312)]),
                ok(1, vec![data_info(50.0)]),
                // Past `end_date`: device 1 is finished.
                ok(1, vec![data_info(200.0)]),
            ]),
            2,
            Some(100.0),
        );

        assert_eq!(s.next().await.unwrap().unwrap().ref_id, 0);
        assert_eq!(s.next().await.unwrap().unwrap().ref_id, 1);

        let next = tokio::time::timeout(SHORT, s.next())
            .await
            .expect("fatal-status device was never marked finished");
        assert!(next.is_none());
    }

    // A warning (positive) status is not terminal -- DPM may follow it
    // with real data (see `DataMerge::filter_and_update_latest`) -- so
    // it must NOT finish the device.
    #[tokio::test]
    async fn test_warning_status_does_not_finish_device() {
        let mut s = super::end_stream_at(
            then_open(vec![ok(0, vec![status_info(5)])]),
            1,
            Some(100.0),
        );

        assert_eq!(s.next().await.unwrap().unwrap().data, vec![status_info(5)]);
        assert!(
            tokio::time::timeout(SHORT, s.next()).await.is_err(),
            "a warning status must leave the stream open"
        );
    }
}
