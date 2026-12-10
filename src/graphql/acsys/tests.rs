//! Tests for the acsys module

use super::*;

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

    ACSysSubscriptions::flush(&mut buf, 0.0);

    assert_eq!(buf.trigger_timestamp, None);
    assert_eq!(buf.data[0].channel_data, POINT_DATA);

    ACSysSubscriptions::flush(&mut buf, 3.5);

    assert_eq!(buf.trigger_timestamp, None);
    assert_eq!(buf.data[0].channel_data, &POINT_DATA[3..]);

    ACSysSubscriptions::flush(&mut buf, 10.0);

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

    ACSysSubscriptions::flush(&mut buf, 5.0);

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

    ACSysSubscriptions::flush(&mut buf, 0.0);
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
    ACSysSubscriptions::flush(&mut buf, 3.0);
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
    ACSysSubscriptions::flush(&mut buf, 1.5);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 0.0);

    assert!(buf.data[0].channel_data.is_empty());
    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(rem.data[0].channel_data, POINT_DATA);

    buf = rem.clone();

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 3.5);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 10.0);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 0.0);

    assert!(buf.data[0].channel_data.is_empty());
    assert_eq!(buf.trigger_timestamp, Some(0.5));
    assert_eq!(rem.data[0].channel_data, POINT_DATA);

    buf = rem.clone();

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 3.5);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut buf, 0.5, 10.0);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut out, 5.0, 10.0);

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

    ACSysSubscriptions::prep_outgoing(&mut rem, &mut out, 42.0, 100.0);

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
    ACSysSubscriptions::prep_outgoing(&mut rem, &mut out, 10.0, 9999.0);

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
    ACSysSubscriptions::prep_outgoing(&mut rem, &mut out, 5.0, 0.0);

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

    assert!(ACSysSubscriptions::apply_x_axis(&mut reply, 1).is_ok());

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

    let err = ACSysSubscriptions::apply_x_axis(&mut reply, 0).unwrap_err();
    assert!(err.contains("Scalar"), "{err}");
}

// A bad status on the x-axis device's channel is a fatal error.
#[test]
fn test_apply_x_axis_rejects_bad_status() {
    let mut reply = make_reply(vec![
        make_channel("x", -5, vec![]),
        make_channel("V", 0, vec![scalar_point(100.0, 1.0)]),
    ]);

    let err = ACSysSubscriptions::apply_x_axis(&mut reply, 0).unwrap_err();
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

    assert!(ACSysSubscriptions::apply_x_axis(&mut reply, 0).is_ok());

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
// reading_to_reply / xlat_reply
//
// Regression tests for a panic found in production: a DPM reading
// whose `data` payload is a device type that `DataType::try_from`
// doesn't translate (or is simply missing required fields) must
// produce a `DataReplyResult::Err`, never panic the subscription
// task via `.unwrap()`.

use crate::g_rpc::proto::{
    common::device,
    google::protobuf::Timestamp,
    services::daq::{Reading, ReadingReply, Readings, reading_reply},
};

#[allow(deprecated)]
fn reading_with(
    timestamp: Option<Timestamp>, data: Option<device::Value>,
) -> ReadingReply {
    ReadingReply {
        index: 0,
        value: Some(reading_reply::Value::Readings(Readings {
            reading: vec![Reading {
                timestamp,
                data,
                status: None,
            }],
        })),
    }
}

fn ts(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

fn analog_alarm() -> device::value::AnalogAlarm {
    device::value::AnalogAlarm {
        minimum: 0.0,
        maximum: 0.0,
        alarm_enable: false,
        alarm_status: false,
        abort: false,
        abort_inhibit: false,
        tries_needed: 0,
        tries_now: 0,
    }
}

// A device type that `DataType::try_from` doesn't yet translate
// (e.g. an analog-alarm payload) must surface as an `Err`, not panic.
#[test]
fn test_reading_to_reply_untranslated_device_type_is_err() {
    let rdg = reading_with(
        Some(ts(100)),
        Some(device::Value {
            value: Some(device::value::Value::AnaAlarm(analog_alarm())),
        }),
    );

    let err = reading_to_reply(rdg).unwrap_err();
    assert!(
        err.message.contains("don't yet translate"),
        "{}",
        err.message
    );
}

// A reading with no timestamp must be an `Err`, not a panic on
// `.unwrap()`.
#[test]
fn test_reading_to_reply_missing_timestamp_is_err() {
    let rdg = reading_with(
        None,
        Some(device::Value {
            value: Some(device::value::Value::Scalar(1.0)),
        }),
    );

    let err = reading_to_reply(rdg).unwrap_err();
    assert!(err.message.contains("timestamp"), "{}", err.message);
}

// A reading with no `data` payload at all must be an `Err`.
#[test]
fn test_reading_to_reply_missing_data_is_err() {
    let rdg = reading_with(Some(ts(100)), None);

    let err = reading_to_reply(rdg).unwrap_err();
    assert!(err.message.contains("no data"), "{}", err.message);
}

// A `ReadingReply` with neither `Readings` nor `Status` set (the
// `None` arm, previously `unreachable!()`) must be an `Err`.
#[test]
fn test_reading_to_reply_missing_value_is_err() {
    let rdg = ReadingReply {
        index: 0,
        value: None,
    };

    let err = reading_to_reply(rdg).unwrap_err();
    assert!(err.message.contains("missing"), "{}", err.message);
}

// A well-formed Scalar reading still succeeds (no regression on the
// happy path).
#[test]
fn test_reading_to_reply_scalar_succeeds() {
    let rdg = reading_with(
        Some(ts(100)),
        Some(device::Value {
            value: Some(device::value::Value::Scalar(42.0)),
        }),
    );

    let reply = reading_to_reply(rdg).unwrap();
    assert_eq!(reply.ref_id, 0);
    assert_eq!(reply.data.len(), 1);
    assert_eq!(reply.data[0].timestamp, 100.0);
}

// `xlat_reply` must propagate a `reading_to_reply` failure as an
// `Err` rather than panicking when the gRPC call itself succeeded
// but returned a malformed payload.
#[test]
fn test_xlat_reply_propagates_malformed_payload_error() {
    let rdg = reading_with(
        Some(ts(1)),
        Some(device::Value {
            value: Some(device::value::Value::AnaAlarm(analog_alarm())),
        }),
    );

    let result = xlat_reply(Ok(rdg));
    assert!(result.is_err());
}

// -----------------------------------------------------------------------
// trim_stale_live_data
//
// Regression test for the bug reported in the postmortem: DPM's
// "device not found" notification arrives in-band as a `StatusReply`
// stamped with a synthetic `now()` timestamp (see `reading_to_reply`).
// When the live leg's `start_time` cutoff is in the future (an
// explicit future `start_time`, or `validate_timestamp: true`), that
// synthetic stamp is always "stale" relative to the cutoff, so
// `connect_live`'s timestamp filter must not silently drop it --
// doing so leaves the client with no error at all, just a
// subscription that quietly ends (DPM never sends another reply for
// that index once a status has been returned).

fn status_reply(status: i16) -> global::DataReply {
    global::DataReply {
        ref_id: 0,
        data: vec![global::DataInfo {
            timestamp: now(),
            result: global::DataType::StatusReply(global::StatusReply {
                status,
            }),
        }],
    }
}

fn scalar_reply(timestamp: f64, value: f64) -> global::DataReply {
    global::DataReply {
        ref_id: 0,
        data: vec![global::DataInfo {
            timestamp,
            result: global::DataType::Scalar(global::Scalar {
                scalar_value: value,
            }),
        }],
    }
}

// A `StatusReply` (e.g. "device not found") must always be forwarded
// to the client, even when its synthetic `now()` timestamp falls
// before a future `start_time` cutoff -- it must never be silently
// trimmed away like stale real data would be.
#[test]
fn test_trim_stale_live_data_forwards_status_reply_past_future_cutoff() {
    let future_cutoff = now() + 3_600.0; // one hour in the future
    let reply = Ok(status_reply(-3315));

    let result = trim_stale_live_data(reply, future_cutoff);

    let reply = result
        .expect("a StatusReply must never be dropped by the stale filter")
        .expect("a StatusReply is not a transport error");

    assert_eq!(reply.data.len(), 1);
    assert!(matches!(
        reply.data[0].result,
        global::DataType::StatusReply(global::StatusReply { status: -3315 })
    ));
}

// Normal (non-status) data that genuinely predates the cutoff must
// still be trimmed -- no regression on the happy path this filter
// exists for.
#[test]
fn test_trim_stale_live_data_still_trims_stale_scalar_data() {
    let cutoff = 100.0;
    let reply = Ok(scalar_reply(50.0, 1.0));

    let result = trim_stale_live_data(reply, cutoff);

    assert!(result.is_none());
}

// Scalar data at or after the cutoff is forwarded unchanged.
#[test]
fn test_trim_stale_live_data_forwards_fresh_scalar_data() {
    let cutoff = 100.0;
    let reply = Ok(scalar_reply(150.0, 1.0));

    let result = trim_stale_live_data(reply, cutoff);

    let reply = result.unwrap().unwrap();
    assert_eq!(reply.data.len(), 1);
}

// A transport-level error must always be forwarded immediately,
// regardless of `start_time`.
#[test]
fn test_trim_stale_live_data_forwards_transport_error() {
    let reply: DataReplyResult = Err(Error::new("boom"));

    let result = trim_stale_live_data(reply, 100.0);

    assert_eq!(result.unwrap().unwrap_err().message, "boom");
}

// -----------------------------------------------------------------------
// is_epics_transport_failure
//
// Code-review finding: classifying EPICS 5xx/401/403 responses as
// the "device not found" sentinel lets a genuine EPICS outage or bad
// credential hide behind a successful-looking empty race result
// whenever ACNET also comes back empty. These tests pin down the
// exact status-code boundary `is_epics_transport_failure` must
// enforce so that regression can't creep back in silently.

#[test]
fn test_is_epics_transport_failure_server_errors_are_failures() {
    for code in [500u16, 502, 503, 599] {
        let status = reqwest::StatusCode::from_u16(code).unwrap();
        assert!(
            is_epics_transport_failure(status),
            "HTTP {code} must be treated as a transport failure"
        );
    }
}

#[test]
fn test_is_epics_transport_failure_auth_failures_are_failures() {
    for code in [401u16, 403] {
        let status = reqwest::StatusCode::from_u16(code).unwrap();
        assert!(
            is_epics_transport_failure(status),
            "HTTP {code} must be treated as a transport failure"
        );
    }
}

// A non-2xx status that is neither a server error nor an auth
// failure (e.g. 404, the conventional "no such PV" response) must
// still be classified as the "not found" sentinel, not a transport
// failure -- this is the normal, successful "unknown device" path
// this function must not disturb.
#[test]
fn test_is_epics_transport_failure_not_found_style_codes_are_not_failures() {
    for code in [400u16, 404, 429] {
        let status = reqwest::StatusCode::from_u16(code).unwrap();
        assert!(
            !is_epics_transport_failure(status),
            "HTTP {code} must NOT be treated as a transport failure"
        );
    }
}

// A successful status is never a transport failure (the function is
// only ever called on the non-2xx path, but this guards the
// boundary explicitly).
#[test]
fn test_is_epics_transport_failure_success_is_not_a_failure() {
    assert!(!is_epics_transport_failure(reqwest::StatusCode::OK));
}

// -----------------------------------------------------------------------
// seek_to_data_array

// Runs `seek_to_data_array` over `body`, served `cap` bytes at a time,
// and returns the outcome plus the byte that follows the opening `[`
// of the data array. It runs on its own thread because the original
// bug was a busy loop that never yields: a `tokio::time::timeout`
// can't interrupt that, but a channel timeout can fail the test
// instead of hanging the whole suite.
fn seek_in_chunks(
    body: &[u8], cap: usize,
) -> (std::io::Result<bool>, Option<u8>) {
    let (tx, rx) = std::sync::mpsc::channel();
    let body = body.to_vec();

    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let result = rt.block_on(async {
            let mut r =
                BufReader::with_capacity(cap, std::io::Cursor::new(body));
            let res = ACSysSubscriptions::seek_to_data_array(&mut r).await;
            let next = if res.is_ok() {
                r.read_u8().await.ok()
            } else {
                None
            };

            (res, next)
        });

        let _ = tx.send(result);
    });

    rx.recv_timeout(Duration::from_secs(5))
        .unwrap_or_else(|_| panic!("seek_to_data_array hung (cap = {cap})"))
}

// The key may straddle any chunk boundary, however small the chunks.
#[test]
fn test_seek_to_data_array_key_split_across_chunks() {
    for cap in 1..=40 {
        let (res, next) =
            seek_in_chunks(br#"{"meta":{"pv":"x"},"data":[{"secs":1}]}"#, cap);

        assert!(
            res.unwrap_or_else(|e| panic!("cap {cap}: {e}")),
            "cap {cap}: key not found"
        );
        assert_eq!(next, Some(b'{'), "cap {cap}");
    }
}

// A body that ends cleanly without the key (including one shorter
// than the key, such as `[]`) used to spin forever. It must report
// "no data array" -- `Ok(false)` -- not an error: see H2.
#[test]
fn test_seek_to_data_array_without_key_reports_no_array() {
    let bodies: [&[u8]; 4] = [b"[]", b"", b"{}", br#"{"dat":[1]}"#];

    for body in bodies {
        for cap in 1..=8 {
            let (res, _) = seek_in_chunks(body, cap);

            assert!(
                !res.unwrap_or_else(|e| panic!(
                    "body {:?}, cap {cap}: {e}",
                    String::from_utf8_lossy(body)
                )),
                "body {:?}, cap {cap}",
                String::from_utf8_lossy(body)
            );
        }
    }
}

// A body that ends after the key but before the array's `[` is
// truncated/malformed and must stay an error.
#[test]
fn test_seek_to_data_array_eof_after_key_is_an_error() {
    for cap in 1..=8 {
        let (res, _) = seek_in_chunks(br#"{"data":"#, cap);

        assert_eq!(
            res.unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof,
            "cap {cap}"
        );
    }
}

// A failed partial match must restart correctly: here the first `"`
// of the real key directly follows a failed attempt (`""data"`).
#[test]
fn test_seek_to_data_array_restarts_partial_match() {
    for cap in 1..=8 {
        let (res, next) = seek_in_chunks(br#"{"x":""data":[7]}"#, cap);

        assert!(
            res.unwrap_or_else(|e| panic!("cap {cap}: {e}")),
            "cap {cap}: key not found"
        );
        assert_eq!(next, Some(b'7'), "cap {cap}");
    }
}

// -----------------------------------------------------------------------
// H2: an EPICS response with no `"data"` key is an *empty* result

// EPICS answers `200 OK` with a bare `[]` for a PV it doesn't know.
// That is a normal "no data" outcome, not a transport failure, so the
// event stream must simply close without yielding anything.
#[tokio::test]
async fn test_archiver_events_body_without_data_key_is_empty_not_error() {
    for body in ["[]", "[ ]\n"] {
        let items = ACSysSubscriptions::archiver_events(std::io::Cursor::new(
            body.as_bytes().to_vec(),
        ))
        .collect::<Vec<_>>()
        .await;

        assert!(
            items.is_empty(),
            "body {body:?} should yield no items, got {items:?}"
        );
    }
}

// The user-visible symptom: ACNET authoritatively reports "not found"
// while EPICS answers `[]`. The client must receive ACNET's in-band
// `StatusReply`, not an "EPICS archiver unavailable" error.
#[tokio::test]
async fn test_race_epics_empty_body_acnet_not_found_yields_not_found_status() {
    let epics = data_stream::group_scalars::<500, _>(
        ACSysSubscriptions::archiver_events(std::io::Cursor::new(
            b"[]".to_vec(),
        )),
    );
    let acnet = stream::iter(vec![Ok(global::DataReply {
        ref_id: 0,
        data: vec![global::DataInfo {
            timestamp: 0.0,
            result: global::DataType::StatusReply(global::StatusReply {
                status: ACNET_DEVICE_NOT_FOUND_STATUS,
            }),
        }],
    })]);
    let mut s = data_stream::race_archives::<ACNET_DEVICE_NOT_FOUND_STATUS, _, _>(
        epics, acnet,
    );

    let item = s
        .next()
        .await
        .expect("race must produce a result")
        .expect("an empty EPICS body must not surface as an error");

    assert!(
        matches!(
            item.data.as_slice(),
            [global::DataInfo {
                result: global::DataType::StatusReply(global::StatusReply {
                    status: ACNET_DEVICE_NOT_FOUND_STATUS
                }),
                ..
            }]
        ),
        "expected ACNET's NOT_FOUND status, got {item:?}"
    );
    assert!(s.next().await.is_none());
}
