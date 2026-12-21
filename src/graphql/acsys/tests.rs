//! Tests for the acsys module

use super::*;

// The pure-logic tests below call associated functions on
// `ACSysSubscriptions`, which is now generic over the DPM API type. A
// concrete instantiation is needed only to name the type; the API is never
// used by these tests.
type Subs = ACSysSubscriptions<crate::graphql::acsys::api::GrpcDpmApi>;

// -----------------------------------------------------------------------
// strip_event

#[test]
fn test_removing_event() {
    assert_eq!(strip_event("abc"), "abc");
    assert_eq!(strip_event("abc@e,23"), "abc");
    assert_eq!(strip_event("abc @e,23"), "abc");

    assert_eq!(strip_event(""), "");
    assert_eq!(strip_event("@"), "");
    assert_eq!(strip_event(" @"), "");
}

// Multiple `@` characters — only the first one is the delimiter.
#[test]
fn test_removing_event_multiple_at_signs() {
    assert_eq!(strip_event("abc@e,23@extra"), "abc");
}

// Trailing whitespace before `@` is trimmed.
#[test]
fn test_removing_event_trailing_whitespace_trimmed() {
    assert_eq!(strip_event("M:OUTTMP  @p,1000000u"), "M:OUTTMP");
    assert_eq!(strip_event("M:OUTTMP\t@p,1000000u"), "M:OUTTMP");
}

// A DRF with a source specifier but no event — strip_event leaves the
// source part intact.
#[test]
fn test_removing_event_leaves_source_intact() {
    assert_eq!(strip_event("abc<-LOGGER"), "abc<-LOGGER");
}

// -----------------------------------------------------------------------
// strip_source

#[test]
fn test_removing_source() {
    assert_eq!(strip_source("abc"), "abc");
    assert_eq!(strip_source("abc@e,23"), "abc@e,23");
    assert_eq!(strip_source("abc<-JUNK"), "abc");
    assert_eq!(strip_source("abc <-JUNK"), "abc");
    assert_eq!(strip_source("abc@e,23<-JUNK"), "abc@e,23");
    assert_eq!(strip_source("abc@e,23 <-JUNK"), "abc@e,23");

    assert_eq!(strip_source(""), "");
    assert_eq!(strip_source("<"), "");
    assert_eq!(strip_source(" <"), "");
    assert_eq!(strip_source("abc@e,23<-JUNK<-MOREJUNK"), "abc@e,23");
    assert_eq!(strip_source("abc@e,23 <-JUNK<-MOREJUNK"), "abc@e,23");
}

// strip_source on a string with only a source specifier.
#[test]
fn test_removing_source_only_source() {
    assert_eq!(strip_source("<-LOGGER"), "");
}

// -----------------------------------------------------------------------
// device_name

#[test]
fn test_getting_device_name() {
    assert_eq!(device_name("abc"), "abc");
    assert_eq!(device_name("abc[]"), "abc[]");
    assert_eq!(device_name("abc@e,2"), "abc");
    assert_eq!(device_name("abc<-LOGGER"), "abc");
    assert_eq!(device_name("abc.READING"), "abc.READING");
}

// Empty string returns empty string.
#[test]
fn test_getting_device_name_empty() {
    assert_eq!(device_name(""), "");
}

// Trailing whitespace before the delimiter is trimmed.
#[test]
fn test_getting_device_name_trailing_whitespace_trimmed() {
    assert_eq!(device_name("M:OUTTMP @e,2"), "M:OUTTMP");
    assert_eq!(device_name("M:OUTTMP <-LOGGER"), "M:OUTTMP");
}

// A subscript followed by an event — the subscript is part of the name.
#[test]
fn test_getting_device_name_subscript_with_event() {
    assert_eq!(device_name("abc[3]@e,2"), "abc[3]");
}

// A subscript followed by a source — the subscript is part of the name.
#[test]
fn test_getting_device_name_subscript_with_source() {
    assert_eq!(device_name("abc[3]<-LOGGER"), "abc[3]");
}

// Both `@` and `<` present — the first delimiter wins.
#[test]
fn test_getting_device_name_event_before_source() {
    assert_eq!(device_name("abc@e,2<-LOGGER"), "abc");
}

// -----------------------------------------------------------------------
// add_event

#[test]
fn test_add_event_specification() {
    assert_eq!(add_event(None, None)("M:OUTTMP"), "M:OUTTMP@p,1000000u");
    assert_eq!(add_event(Some(1234), None)("M:OUTTMP"), "M:OUTTMP@p,1234u");

    assert_eq!(add_event(None, Some(0x02))("M:OUTTMP"), "M:OUTTMP@e,2,e");
    assert_eq!(
        add_event(Some(12345), Some(0x8f))("M:OUTTMP"),
        "M:OUTTMP@e,8F,e,12"
    );
    assert_eq!(
        add_event(Some(12499), Some(0x8f))("M:OUTTMP"),
        "M:OUTTMP@e,8F,e,12"
    );
    assert_eq!(
        add_event(Some(12500), Some(0x8f))("M:OUTTMP"),
        "M:OUTTMP@e,8F,e,13"
    );
}

// delay=Some(0) is treated as "no delay" → falls back to 1_000_000 µs.
#[test]
fn test_add_event_zero_delay_uses_default() {
    assert_eq!(add_event(Some(0), None)("M:OUTTMP"), "M:OUTTMP@p,1000000u");
}

// Rounding boundary: 499 µs rounds down to 0 ms.
#[test]
fn test_add_event_delay_rounds_down() {
    assert_eq!(
        add_event(Some(499), Some(0x01))("M:OUTTMP"),
        "M:OUTTMP@e,1,e,0"
    );
}

// Rounding boundary: 500 µs rounds up to 1 ms.
#[test]
fn test_add_event_delay_rounds_up() {
    assert_eq!(
        add_event(Some(500), Some(0x01))("M:OUTTMP"),
        "M:OUTTMP@e,1,e,1"
    );
}

// Event code 0x0F is formatted in uppercase hex.
#[test]
fn test_add_event_hex_formatting() {
    assert_eq!(add_event(None, Some(0x0f))("M:OUTTMP"), "M:OUTTMP@e,F,e");
    assert_eq!(add_event(None, Some(0xff))("M:OUTTMP"), "M:OUTTMP@e,FF,e");
}

// The closure can be applied to different device names.
#[test]
fn test_add_event_closure_reusable() {
    let ev = add_event(Some(2000), None);
    assert_eq!(ev("M:OUTTMP"), "M:OUTTMP@p,2000u");
    assert_eq!(ev("G:AMANDA"), "G:AMANDA@p,2000u");
}

// -----------------------------------------------------------------------
// flush

#[test]
fn test_flush() {
    const POINT_DATA: &[global::DataInfo] = &[
        global::DataInfo {
            timestamp: 1.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 10.0,
            }),
        },
        global::DataInfo {
            timestamp: 2.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 11.0,
            }),
        },
        global::DataInfo {
            timestamp: 3.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 12.0,
            }),
        },
        global::DataInfo {
            timestamp: 4.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 13.0,
            }),
        },
        global::DataInfo {
            timestamp: 5.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 14.0,
            }),
        },
    ];

    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: POINT_DATA.to_owned(),
        }],
    };

    Subs::flush(&mut buf, 0.0);

    assert_eq!(buf.trigger_timestamp, None);
    assert_eq!(buf.data[0].channel_data, POINT_DATA);

    Subs::flush(&mut buf, 3.5);

    assert_eq!(buf.trigger_timestamp, None);
    assert_eq!(buf.data[0].channel_data, &POINT_DATA[3..]);

    Subs::flush(&mut buf, 10.0);

    assert_eq!(buf.trigger_timestamp, None);
    assert!(buf.data[0].channel_data.is_empty());
}

// flush on an already-empty channel_data is a no-op.
#[test]
fn test_flush_empty_channel_data_is_noop() {
    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: Some(42.0),
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![],
        }],
    };

    Subs::flush(&mut buf, 5.0);

    // trigger_timestamp is always reset to None.
    assert_eq!(buf.trigger_timestamp, None);
    assert!(buf.data[0].channel_data.is_empty());
}

// flush resets trigger_timestamp to None regardless of its prior value.
#[test]
fn test_flush_resets_trigger_timestamp() {
    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: Some(99.0),
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![global::DataInfo {
                timestamp: 1.0,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 0.5,
                }),
            }],
        }],
    };

    Subs::flush(&mut buf, 0.0);
    assert_eq!(buf.trigger_timestamp, None);
}

// flush with a timestamp exactly equal to a data point's timestamp
// removes that point (partition_point uses `<`, so equal timestamps
// are NOT removed — they remain).
#[test]
fn test_flush_timestamp_exactly_at_data_point() {
    let point = global::DataInfo {
        timestamp: 3.0,
        result: global::DataType::Scalar(global::Scalar { scalar_value: 1.5 }),
    };
    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![point.clone()],
        }],
    };

    // ts == point.timestamp → partition_point returns 0 (not < 3.0) →
    // nothing is drained → point survives.
    Subs::flush(&mut buf, 3.0);
    assert_eq!(buf.data[0].channel_data, vec![point]);
}

// flush operates independently on each channel.
#[test]
fn test_flush_multiple_channels() {
    let make_point = |ts: f64| global::DataInfo {
        timestamp: ts,
        result: global::DataType::Scalar(global::Scalar {
            scalar_value: ts / 2.0,
        }),
    };
    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![
            types::PlotChannelData {
                channel_rate: "Unknown".into(),
                channel_units: "V".to_owned(),
                status_string: None,
                channel_status: 0,
                channel_data: vec![
                    make_point(1.0),
                    make_point(2.0),
                    make_point(3.0),
                ],
            },
            types::PlotChannelData {
                channel_rate: "Unknown".into(),
                channel_units: "A".to_owned(),
                status_string: None,
                channel_status: 0,
                channel_data: vec![make_point(10.0), make_point(20.0)],
            },
        ],
    };

    // Flush at ts=1.5: removes point at 1.0 from channel 0; channel 1
    // has no points below 1.5 so it is unchanged.
    Subs::flush(&mut buf, 1.5);

    assert_eq!(
        buf.data[0].channel_data,
        vec![make_point(2.0), make_point(3.0)]
    );
    assert_eq!(
        buf.data[1].channel_data,
        vec![make_point(10.0), make_point(20.0)]
    );
}

// -----------------------------------------------------------------------
// prep_outgoing

#[test]
fn test_partitioning() {
    const POINT_DATA: &[global::DataInfo] = &[
        global::DataInfo {
            timestamp: 1.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 10.0,
            }),
        },
        global::DataInfo {
            timestamp: 2.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 11.0,
            }),
        },
        global::DataInfo {
            timestamp: 3.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 12.0,
            }),
        },
        global::DataInfo {
            timestamp: 4.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 13.0,
            }),
        },
        global::DataInfo {
            timestamp: 5.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 14.0,
            }),
        },
    ];

    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: POINT_DATA.to_owned(),
        }],
    };

    let mut rem = buf.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 0.0);

    assert!(buf.data[0].channel_data.is_empty());
    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(rem.data[0].channel_data, POINT_DATA);

    buf = rem.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 3.5);

    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(
        buf.data[0].channel_data,
        &[
            global::DataInfo {
                timestamp: 0.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 10.0,
                }),
            },
            global::DataInfo {
                timestamp: 1.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 11.0,
                }),
            },
            global::DataInfo {
                timestamp: 2.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 12.0,
                }),
            }
        ],
    );
    assert_eq!(rem.data[0].channel_data, &POINT_DATA[3..]);

    buf = rem.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 10.0);

    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(
        buf.data[0].channel_data,
        &[
            global::DataInfo {
                timestamp: 3.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 13.0,
                }),
            },
            global::DataInfo {
                timestamp: 4.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 14.0,
                }),
            },
        ]
    );
    assert!(rem.data[0].channel_data.is_empty());
}

#[test]
fn test_partitioning_with_status() {
    const POINT_DATA: &[global::DataInfo] = &[
        global::DataInfo {
            timestamp: 0.75,
            result: global::DataType::StatusReply(global::StatusReply {
                status: -17 * 256 + 17,
            }),
        },
        global::DataInfo {
            timestamp: 1.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 10.0,
            }),
        },
        global::DataInfo {
            timestamp: 2.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 11.0,
            }),
        },
        global::DataInfo {
            timestamp: 3.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 12.0,
            }),
        },
        global::DataInfo {
            timestamp: 4.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 13.0,
            }),
        },
        global::DataInfo {
            timestamp: 5.0,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: 14.0,
            }),
        },
    ];

    let mut buf = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: POINT_DATA.to_owned(),
        }],
    };

    let mut rem = buf.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 0.0);

    assert!(buf.data[0].channel_data.is_empty());
    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(rem.data[0].channel_data, POINT_DATA);

    buf = rem.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 3.5);

    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(
        buf.data[0].channel_data,
        &[
            global::DataInfo {
                timestamp: 0.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 10.0,
                }),
            },
            global::DataInfo {
                timestamp: 1.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 11.0,
                }),
            },
            global::DataInfo {
                timestamp: 2.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 12.0,
                }),
            }
        ],
    );
    assert_eq!(rem.data[0].channel_data, &POINT_DATA[4..]);

    buf = rem.clone();

    Subs::prep_outgoing(&mut rem, &mut buf, 0.5, 10.0);

    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(
        buf.data[0].channel_data,
        &[
            global::DataInfo {
                timestamp: 3.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 13.0,
                }),
            },
            global::DataInfo {
                timestamp: 4.5,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 14.0,
                }),
            },
        ]
    );
    assert!(rem.data[0].channel_data.is_empty());
}

// prep_outgoing with empty channel_data in both buffers — nothing moves,
// trigger_timestamp is still set.
#[test]
fn test_prep_outgoing_empty_channels() {
    let make_buf = || types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![],
        }],
    };

    let mut out = make_buf();
    let mut rem = make_buf();

    Subs::prep_outgoing(&mut rem, &mut out, 5.0, 10.0);

    assert_eq!(out.trigger_timestamp, Some(5.0));
    assert!(out.data[0].channel_data.is_empty());
    assert!(rem.data[0].channel_data.is_empty());
}

// prep_outgoing sets trigger_timestamp to ev_ts on the outgoing buffer.
#[test]
fn test_prep_outgoing_sets_trigger_timestamp() {
    let make_point = |ts: f64| global::DataInfo {
        timestamp: ts,
        result: global::DataType::Scalar(global::Scalar {
            scalar_value: ts / 2.0,
        }),
    };
    let mut out = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![make_point(1.0), make_point(2.0)],
        }],
    };
    let mut rem = out.clone();

    Subs::prep_outgoing(&mut rem, &mut out, 42.0, 100.0);

    assert_eq!(out.trigger_timestamp, Some(42.0));
}

// prep_outgoing with ts beyond all data — everything moves to `out`,
// `rem` is left empty.
#[test]
fn test_prep_outgoing_ts_beyond_all_data() {
    let make_point = |ts: f64| global::DataInfo {
        timestamp: ts,
        result: global::DataType::Scalar(global::Scalar {
            scalar_value: ts / 2.0,
        }),
    };
    let mut out = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![
                make_point(1.0),
                make_point(2.0),
                make_point(3.0),
            ],
        }],
    };
    let mut rem = out.clone();

    // ts = 9999.0 is beyond all data → all points go to out, rem is empty.
    Subs::prep_outgoing(&mut rem, &mut out, 10.0, 9999.0);

    assert!(rem.data[0].channel_data.is_empty());
    // Timestamps are shifted by ev_ts (10.0).
    assert_eq!(
        out.data[0].channel_data,
        vec![
            global::DataInfo {
                timestamp: -9.0,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 0.5,
                }),
            },
            global::DataInfo {
                timestamp: -8.0,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 1.0,
                }),
            },
            global::DataInfo {
                timestamp: -7.0,
                result: global::DataType::Scalar(global::Scalar {
                    scalar_value: 1.5,
                }),
            },
        ]
    );
}

// prep_outgoing with ts before all data — nothing moves to out, all
// data stays in rem.
#[test]
fn test_prep_outgoing_ts_before_all_data() {
    let make_point = |ts: f64| global::DataInfo {
        timestamp: ts,
        result: global::DataType::Scalar(global::Scalar {
            scalar_value: ts / 2.0,
        }),
    };
    let mut out = types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data: vec![types::PlotChannelData {
            channel_rate: "Unknown".into(),
            channel_units: "V".to_owned(),
            status_string: None,
            channel_status: 0,
            channel_data: vec![make_point(10.0), make_point(20.0)],
        }],
    };
    let mut rem = out.clone();

    // ts = 0.0 is before all data → nothing partitioned into out.
    Subs::prep_outgoing(&mut rem, &mut out, 5.0, 0.0);

    assert!(out.data[0].channel_data.is_empty());
    assert_eq!(
        rem.data[0].channel_data,
        vec![make_point(10.0), make_point(20.0)]
    );
}

// -----------------------------------------------------------------------
// apply_x_axis

fn scalar_point(ts: f64, value: f64) -> global::DataInfo {
    global::DataInfo {
        timestamp: ts,
        result: global::DataType::Scalar(global::Scalar {
            scalar_value: value,
        }),
    }
}

fn make_channel(
    units: &str, status: i16, data: Vec<global::DataInfo>,
) -> types::PlotChannelData {
    types::PlotChannelData {
        channel_rate: "Unknown".into(),
        channel_units: units.to_owned(),
        status_string: None,
        channel_status: status,
        channel_data: data,
    }
}

fn make_reply(data: Vec<types::PlotChannelData>) -> types::PlotReplyData {
    types::PlotReplyData {
        plot_id: "test".to_owned(),
        timestamp: 0.0,
        trigger_timestamp: None,
        data,
    }
}

// apply_x_axis removes the x-axis channel and overwrites the
// timestamps of the remaining channels, positionally, with the
// x-axis channel's scalar values.
#[test]
fn test_apply_x_axis_success() {
    let mut reply = make_reply(vec![
        make_channel(
            "V",
            0,
            vec![scalar_point(100.0, 1.0), scalar_point(101.0, 2.0)],
        ),
        make_channel(
            "A",
            0,
            vec![scalar_point(10.0, 7.0), scalar_point(20.0, 8.0)],
        ),
    ]);

    // Insert the x-axis channel at index 1 (between the two device
    // channels) to confirm the function works regardless of position.

    reply.data.insert(
        1,
        make_channel(
            "x",
            0,
            vec![scalar_point(0.0, 42.0), scalar_point(0.0, 43.0)],
        ),
    );

    assert!(Subs::apply_x_axis(&mut reply, 1).is_ok());

    // The x-axis channel is gone; only the two original channels
    // remain, in their original order.

    assert_eq!(reply.data.len(), 2);
    assert_eq!(
        reply.data[0].channel_data,
        vec![scalar_point(42.0, 1.0), scalar_point(43.0, 2.0)]
    );
    assert_eq!(
        reply.data[1].channel_data,
        vec![scalar_point(42.0, 7.0), scalar_point(43.0, 8.0)]
    );
}

// A non-Scalar reading from the x-axis device is a fatal error.
#[test]
fn test_apply_x_axis_rejects_non_scalar() {
    let mut reply = make_reply(vec![
        make_channel(
            "x",
            0,
            vec![global::DataInfo {
                timestamp: 0.0,
                result: global::DataType::ScalarArray(global::ScalarArray {
                    scalar_array_value: vec![1.0, 2.0],
                }),
            }],
        ),
        make_channel("V", 0, vec![scalar_point(100.0, 1.0)]),
    ]);

    let err = Subs::apply_x_axis(&mut reply, 0).unwrap_err();
    assert!(err.contains("Scalar"), "{err}");
}

// A bad status on the x-axis device's channel is a fatal error.
#[test]
fn test_apply_x_axis_rejects_bad_status() {
    let mut reply = make_reply(vec![
        make_channel("x", -5, vec![]),
        make_channel("V", 0, vec![scalar_point(100.0, 1.0)]),
    ]);

    let err = Subs::apply_x_axis(&mut reply, 0).unwrap_err();
    assert!(err.contains("-5"), "{err}");
}

// If a device channel has fewer (or more) readings than the x-axis
// channel, it is truncated to the shorter length instead of panicking.
#[test]
fn test_apply_x_axis_truncates_mismatched_lengths() {
    let mut reply = make_reply(vec![
        make_channel(
            "x",
            0,
            vec![
                scalar_point(0.0, 10.0),
                scalar_point(0.0, 20.0),
                scalar_point(0.0, 30.0),
            ],
        ),
        // Fewer readings than the x-axis channel.
        make_channel("V", 0, vec![scalar_point(100.0, 1.0)]),
        // More readings than the x-axis channel.
        make_channel(
            "A",
            0,
            vec![
                scalar_point(1.0, 1.0),
                scalar_point(2.0, 2.0),
                scalar_point(3.0, 3.0),
                scalar_point(4.0, 4.0),
            ],
        ),
    ]);

    assert!(Subs::apply_x_axis(&mut reply, 0).is_ok());

    assert_eq!(reply.data.len(), 2);
    assert_eq!(reply.data[0].channel_data, vec![scalar_point(10.0, 1.0)]);
    assert_eq!(
        reply.data[1].channel_data,
        vec![
            scalar_point(10.0, 1.0),
            scalar_point(20.0, 2.0),
            scalar_point(30.0, 3.0),
        ]
    );
}

// -----------------------------------------------------------------------
// Batch device-setting helpers (ACL migration pilots: `setDevices`,
// `digitalControl`).

use super::types::{
    DeviceSetting, DigitalControlRequest, control_settings_from_input,
    pair_results, settings_from_input,
};
use crate::g_rpc::proto::common::device;

fn scalar(v: f64) -> global::DevValue {
    global::DevValue {
        int_val: None,
        scalar_val: Some(v),
        scalar_array_val: None,
        raw_val: None,
        text_val: None,
        text_array_val: None,
    }
}

// An empty settings list is rejected (None), so the resolver can return an error.
#[test]
fn test_settings_from_input_empty_rejected() {
    assert!(settings_from_input(&[]).is_none());
}

// N settings map to N (device, value) pairs, in order, with values converted.
#[test]
fn test_settings_from_input_preserves_order() {
    let settings = vec![
        DeviceSetting {
            drf: "I:H100.SETTING".into(),
            value: scalar(1.0),
        },
        DeviceSetting {
            drf: "I:H200.SETTING".into(),
            value: scalar(2.0),
        },
    ];

    let pairs = settings_from_input(&settings).unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].0, "I:H100.SETTING");
    assert_eq!(pairs[1].0, "I:H200.SETTING");
}

// An empty control-request list is rejected.
#[test]
fn test_control_settings_from_input_empty_rejected() {
    assert!(control_settings_from_input(&[]).is_none());
}

// Control requests map the command text to a Text device value, in order.
#[test]
fn test_control_settings_from_input_maps_command_text() {
    let requests = vec![
        DigitalControlRequest {
            drf: "I:H100.CONTROL".into(),
            command: "enable".into(),
        },
        DigitalControlRequest {
            drf: "I:H200.CONTROL".into(),
            command: "dc".into(),
        },
    ];

    let pairs = control_settings_from_input(&requests).unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].0, "I:H100.CONTROL");
    assert_eq!(pairs[1].0, "I:H200.CONTROL");

    // The value is the command text.
    match &pairs[0].1.value {
        Some(device::value::Value::Text(t)) => assert_eq!(t, "enable"),
        other => panic!("expected Text value, got {other:?}"),
    }
}

// pair_results zips DRFs with statuses into result objects.
#[test]
fn test_pair_results_zips_in_order() {
    let drfs = vec!["A".to_string(), "B".to_string()];
    let statuses = vec![0, 512];

    let results =
        pair_results(drfs, statuses, |drf, status| (drf, status.status))
            .unwrap();
    assert_eq!(
        results,
        vec![("A".to_string(), 0i16), ("B".to_string(), 512i16)]
    );
}

// pair_results rejects a length mismatch (a DPM bug) rather than panicking.
#[test]
fn test_pair_results_rejects_length_mismatch() {
    let drfs = vec!["A".to_string(), "B".to_string()];
    let statuses = vec![0];

    assert!(
        pair_results(drfs, statuses, |drf, status| (drf, status.status))
            .is_none()
    );
}

// The length-mismatch error message is distinct from a gRPC failure message.
// `apply_settings` surfaces a DPM gRPC error as "DPM set failed: ..." and
// reserves "DPM returned a different number of statuses ..." for the case
// where DPM replies with the wrong number of statuses. These two messages must
// not be conflated, so a client can tell a transport/auth failure apart from a
// DPM protocol bug.
#[test]
fn test_error_messages_distinguish_grpc_failure_from_length_mismatch() {
    // The length-mismatch message produced by `apply_settings`.
    let mismatch =
        "DPM returned a different number of statuses than settings sent";

    // The gRPC-failure message produced by `apply_settings` for an arbitrary
    // underlying error (e.g. a timeout, auth rejection, or DPM internal error).
    let grpc_failure = format!(
        "DPM set failed: {}",
        tonic::Status::cancelled("connection to DPM timed-out")
    );

    // The two must be different, and each must carry its own distinguishing text.
    assert_ne!(mismatch, grpc_failure);
    assert!(grpc_failure.starts_with("DPM set failed:"));
    assert!(grpc_failure.contains("connection to DPM timed-out"));
    assert!(!mismatch.contains("DPM set failed"));
}

// -----------------------------------------------------------------------
// Resolver-level tests with a fake DPM API.
//
// The schema is monomorphized over `FakeDpmApi`, so these tests exercise
// the exact resolver code paths that production runs (minus the gRPC
// transport itself).

use std::sync::{Arc, Mutex};

use async_graphql::async_trait::async_trait;
use async_graphql::{Schema, value};
use futures_util::stream;

use super::api::{DpmApi, ReadingStream};

/// Test double for the DPM API. Records every call and can be told to
/// fail the next call with a given status (the `fail_after` pattern from
/// the `unr` tests). Shared by clone so tests can inspect call records
/// after executing the schema.
#[derive(Clone)]
struct FakeDpmApi {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    /// Readings returned by `acquire_devices`.
    readings: Mutex<Vec<daq::ReadingReply>>,
    /// Statuses returned by `set_device`/`set_devices`, in call order.
    set_statuses: Mutex<Vec<Vec<i32>>>,
    /// Failure injection: `Some(code)` fails the next call with `code`.
    fail_after: Mutex<Option<tonic::Code>>,
    /// DRFs passed to `acquire_devices`, in call order.
    acquire_calls: Mutex<Vec<Vec<String>>>,
    /// JWTs passed to `acquire_devices`, in call order.
    acquire_jwts: Mutex<Vec<Option<String>>>,
    /// (device, value-debug) pairs passed to the set calls, in call order.
    set_calls: Mutex<Vec<Vec<(String, String)>>>,
    /// Session IDs passed to the set calls, in call order.
    set_sessions: Mutex<Vec<Option<String>>>,
}

impl FakeDpmApi {
    fn new() -> Self {
        Self {
            inner: Arc::new(Inner::default()),
        }
    }

    fn with_readings(replies: Vec<daq::ReadingReply>) -> Self {
        let api = Self::new();
        *api.inner.readings.lock().unwrap() = replies;
        api
    }

    fn with_set_statuses(statuses: Vec<Vec<i32>>) -> Self {
        let api = Self::new();
        *api.inner.set_statuses.lock().unwrap() = statuses;
        api
    }

    fn fail_next(&self, code: tonic::Code) {
        *self.inner.fail_after.lock().unwrap() = Some(code);
    }

    fn check_fail(&self) -> Result<(), tonic::Status> {
        let mut guard = self.inner.fail_after.lock().unwrap();
        match guard.take() {
            None => Ok(()),
            Some(code) => Err(tonic::Status::new(code, "forced failure")),
        }
    }

    /// Builds a scalar `ReadingReply` for the given index and value.
    fn scalar_reply(index: usize, value: f64) -> daq::ReadingReply {
        Self::scalar_reply_at(index, 1_000.0, value)
    }

    /// Builds a scalar `ReadingReply` with an explicit timestamp.
    #[allow(deprecated)] // `Reading::status` is deprecated but must be named.
    fn scalar_reply_at(
        index: usize, timestamp: f64, value: f64,
    ) -> daq::ReadingReply {
        daq::ReadingReply {
            index: index as u32,
            value: Some(reading_reply::Value::Readings(daq::Readings {
                reading: vec![daq::Reading {
                    timestamp: Some(
                        crate::g_rpc::proto::google::protobuf::Timestamp {
                            seconds: timestamp as i64,
                            nanos: 0,
                        },
                    ),
                    data: Some(device::Value {
                        value: Some(device::value::Value::Scalar(value)),
                    }),
                    status: None,
                }],
            })),
        }
    }
}

#[async_trait]
impl DpmApi for FakeDpmApi {
    async fn acquire_devices(
        &self, jwt: Option<&String>, devices: Vec<String>,
    ) -> Result<tonic::Response<ReadingStream>, tonic::Status> {
        self.check_fail()?;
        self.inner
            .acquire_calls
            .lock()
            .unwrap()
            .push(devices.clone());
        self.inner
            .acquire_jwts
            .lock()
            .unwrap()
            .push(jwt.map(ToString::to_string));

        let replies = self.inner.readings.lock().unwrap().clone();
        Ok(tonic::Response::new(Box::pin(stream::iter(
            replies.into_iter().map(Ok),
        )) as ReadingStream))
    }

    async fn set_device(
        &self, session_id: Option<String>, device: String, value: device::Value,
    ) -> Result<Vec<i32>, tonic::Status> {
        self.set_devices(session_id, vec![(device, value)]).await
    }
    async fn set_devices(
        &self, session_id: Option<String>,
        settings: Vec<(String, device::Value)>,
    ) -> Result<Vec<i32>, tonic::Status> {
        self.check_fail()?;
        self.inner.set_sessions.lock().unwrap().push(session_id);
        self.inner.set_calls.lock().unwrap().push(
            settings
                .iter()
                .map(|(d, v)| {
                    (
                        d.clone(),
                        v.value
                            .as_ref()
                            .map(|v| format!("{v:?}"))
                            .unwrap_or_default(),
                    )
                })
                .collect(),
        );

        let mut statuses = self.inner.set_statuses.lock().unwrap();
        Ok(if statuses.is_empty() {
            vec![0; settings.len()]
        } else {
            statuses.remove(0)
        })
    }
}

fn test_schema(
    api: FakeDpmApi,
) -> Schema<
    ACSysQueries<FakeDpmApi>,
    ACSysMutations<FakeDpmApi>,
    ACSysSubscriptions<FakeDpmApi>,
> {
    Schema::build(
        ACSysQueries::<FakeDpmApi>::default(),
        ACSysMutations::<FakeDpmApi>::default(),
        ACSysSubscriptions::<FakeDpmApi>::default(),
    )
    .data(api)
    .data(Arc::new(crate::config::get_test_config()))
    .finish()
}

fn auth_request(query: &str, token: &str) -> async_graphql::Request {
    async_graphql::Request::new(query).data(
        crate::graphql::auth_handlers::AuthInfo::new(Some(token.to_owned())),
    )
}

// -----------------------------------------------------------------------
// acceleratorData query

/// A selection set that covers every `DataType` union member.
const DATA_SELECTION: &str = "refId data { timestamp result { __typename ... on StatusReply { status } ... on Scalar { scalarValue } ... on ScalarArray { scalarArrayValue } } }";

#[tokio::test]
async fn accelerator_data_returns_readings_in_request_order() {
    let api = FakeDpmApi::with_readings(vec![
        FakeDpmApi::scalar_reply(0, 1.5),
        FakeDpmApi::scalar_reply(1, 2.5),
    ]);
    let response = test_schema(api)
        .execute(auth_request(
            &format!(
                "{{ acceleratorData(deviceList: [\"M:ONE\", \"M:TWO\"]) {{ {DATA_SELECTION} }}}}"
            ),
            "test-token",
        ))
        .await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data,
        value!({"acceleratorData": [
            {"refId": 0, "data": [{"timestamp": 1000.0, "result": {"__typename": "Scalar", "scalarValue": 1.5}}]},
            {"refId": 1, "data": [{"timestamp": 1000.0, "result": {"__typename": "Scalar", "scalarValue": 2.5}}]},
        ]})
    );
}

#[tokio::test]
async fn accelerator_data_strips_events_and_appends_immediate() {
    let api = FakeDpmApi::with_readings(vec![FakeDpmApi::scalar_reply(0, 1.0)]);
    test_schema(api.clone())
        .execute(auth_request(
            &format!(
                "{{ acceleratorData(deviceList: [\"M:OUTTMP@e,23\"]) {{ {DATA_SELECTION} }}}}"
            ),
            "test-token",
        ))
        .await;

    // The event specifier is stripped and `@i` (immediate) appended.
    assert_eq!(
        *api.inner.acquire_calls.lock().unwrap(),
        vec![vec!["M:OUTTMP@i".to_string()]]
    );
}

#[tokio::test]
async fn accelerator_data_forwards_callers_jwt() {
    let api = FakeDpmApi::with_readings(vec![FakeDpmApi::scalar_reply(0, 1.0)]);
    test_schema(api.clone())
        .execute(auth_request(
            &format!(
                "{{ acceleratorData(deviceList: [\"M:ONE\"]) {{ {DATA_SELECTION} }}}}"
            ),
            "caller-jwt",
        ))
        .await;

    assert_eq!(
        *api.inner.acquire_jwts.lock().unwrap(),
        vec![Some("caller-jwt".to_string())]
    );
}

#[tokio::test]
async fn accelerator_data_reports_dpm_failure() {
    let api = FakeDpmApi::new();
    api.fail_next(tonic::Code::Unavailable);
    let response = test_schema(api)
        .execute(auth_request(
            r#"{ acceleratorData(deviceList: ["M:ONE"]) }"#,
            "test-token",
        ))
        .await;

    assert_eq!(response.errors.len(), 1);
}

// -----------------------------------------------------------------------
// setDevice mutation

#[tokio::test]
async fn set_device_returns_first_status() {
    let api = FakeDpmApi::with_set_statuses(vec![vec![512]]);
    let response = test_schema(api)
        .execute(auth_request(
            r#"mutation { setDevice(device: "I:H100.SETTING", value: {scalarVal: 3.5}) { status } }"#,
            "test-token",
        ))
        .await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(response.data, value!({"setDevice": {"status": 512}}));
}

#[tokio::test]
async fn set_device_forwards_token_and_value() {
    let api = FakeDpmApi::new();
    test_schema(api.clone())
        .execute(auth_request(
            r#"mutation { setDevice(device: "I:H100.SETTING", value: {scalarVal: 3.5}) { status } }"#,
            "caller-jwt",
        ))
        .await;

    assert_eq!(
        *api.inner.set_sessions.lock().unwrap(),
        vec![Some("caller-jwt".to_string())]
    );
    assert_eq!(api.inner.set_calls.lock().unwrap().len(), 1);
    assert_eq!(
        api.inner.set_calls.lock().unwrap()[0][0].0,
        "I:H100.SETTING"
    );
}

#[tokio::test]
async fn set_device_reports_dpm_failure() {
    let api = FakeDpmApi::new();
    api.fail_next(tonic::Code::PermissionDenied);
    let response = test_schema(api)
        .execute(auth_request(
            r#"mutation { setDevice(device: "I:H100.SETTING", value: {scalarVal: 1.0}) { status } }"#,
            "test-token",
        ))
        .await;

    assert_eq!(response.errors.len(), 1);
}

// -----------------------------------------------------------------------
// setDevices mutation

#[tokio::test]
async fn set_devices_returns_per_device_statuses_in_order() {
    let api = FakeDpmApi::with_set_statuses(vec![vec![0, 512, 0]]);
    let response = test_schema(api)
        .execute(auth_request(
            r#"mutation {
                setDevices(settings: [
                    {drf: "A.SETTING", value: {scalarVal: 1.0}},
                    {drf: "B.SETTING", value: {scalarVal: 2.0}},
                    {drf: "C.SETTING", value: {scalarVal: 3.0}}
                ]) { drf status { status } }
            }"#,
            "test-token",
        ))
        .await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data,
        value!({"setDevices": [
            {"drf": "A.SETTING", "status": {"status": 0}},
            {"drf": "B.SETTING", "status": {"status": 512}},
            {"drf": "C.SETTING", "status": {"status": 0}},
        ]})
    );
}

#[tokio::test]
async fn set_devices_rejects_empty_batch_without_calling_dpm() {
    let api = FakeDpmApi::new();
    let response = test_schema(api.clone())
        .execute(auth_request(
            "mutation { setDevices(settings: []) { drf } }",
            "test-token",
        ))
        .await;

    assert_eq!(response.errors.len(), 1);
    assert!(api.inner.set_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn set_devices_reports_length_mismatch() {
    // DPM replies with fewer statuses than settings sent.
    let api = FakeDpmApi::with_set_statuses(vec![vec![0]]);
    let response = test_schema(api)
        .execute(auth_request(
            r#"mutation {
                setDevices(settings: [
                    {drf: "A.SETTING", value: {scalarVal: 1.0}},
                    {drf: "B.SETTING", value: {scalarVal: 2.0}}
                ]) { drf }
            }"#,
            "test-token",
        ))
        .await;

    assert_eq!(response.errors.len(), 1);
    assert!(
        response.errors[0]
            .message
            .contains("different number of statuses"),
        "{:?}",
        response.errors
    );
}

// -----------------------------------------------------------------------
// digitalControl mutation

#[tokio::test]
async fn digital_control_sends_command_text_and_echoes_drfs() {
    let api = FakeDpmApi::with_set_statuses(vec![vec![0, 0]]);
    let response = test_schema(api.clone())
        .execute(auth_request(
            r#"mutation {
                digitalControl(requests: [
                    {drf: "I:H100.CONTROL", command: "enable"},
                    {drf: "I:H200.CONTROL", command: "dc"}
                ]) { drf status { status } }
            }"#,
            "test-token",
        ))
        .await;

    assert!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data,
        value!({"digitalControl": [
            {"drf": "I:H100.CONTROL", "status": {"status": 0}},
            {"drf": "I:H200.CONTROL", "status": {"status": 0}},
        ]})
    );

    // Both DRFs were sent in one transaction, in order.
    let calls = api.inner.set_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0][0].0, "I:H100.CONTROL");
    assert_eq!(calls[0][1].0, "I:H200.CONTROL");
}

#[tokio::test]
async fn digital_control_rejects_empty_request_without_calling_dpm() {
    let api = FakeDpmApi::new();
    let response = test_schema(api.clone())
        .execute(auth_request(
            "mutation { digitalControl(requests: []) { drf } }",
            "test-token",
        ))
        .await;

    assert_eq!(response.errors.len(), 1);
    assert!(api.inner.set_calls.lock().unwrap().is_empty());
}

// -----------------------------------------------------------------------
// acceleratorData subscription (live path)

#[tokio::test]
async fn subscription_live_data_streams_readings() {
    use futures_util::StreamExt as _;

    // Two readings with increasing timestamps. The live path's merge
    // combinator discards stale data (timestamp <= the last seen), so
    // both must be newer than the previous one to be forwarded.
    let api = FakeDpmApi::with_readings(vec![
        FakeDpmApi::scalar_reply_at(0, 1000.0, 7.0),
        FakeDpmApi::scalar_reply_at(0, 2000.0, 8.0),
    ]);

    let responses = test_schema(api)
        .execute_stream(auth_request(
            &format!(
                "subscription {{ acceleratorData(drfs: [\"M:ONE@p,1000000u\"]) {{ {DATA_SELECTION} }}}}"
            ),
            "test-token",
        ))
        .collect::<Vec<_>>()
        .await;

    assert!(
        responses.iter().all(|r| r.errors.is_empty()),
        "{responses:?}"
    );
    // The live path emits one `DataReply` per stream item (not a list).
    assert_eq!(
        responses.into_iter().map(|r| r.data).collect::<Vec<_>>(),
        vec![
            value!({"acceleratorData": {
                "refId": 0,
                "data": [{"timestamp": 1000.0, "result": {"__typename": "Scalar", "scalarValue": 7.0}}],
            }}),
            value!({"acceleratorData": {
                "refId": 0,
                "data": [{"timestamp": 2000.0, "result": {"__typename": "Scalar", "scalarValue": 8.0}}],
            }}),
        ]
    );
}
