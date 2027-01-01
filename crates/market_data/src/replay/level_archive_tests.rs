use super::*;

fn level(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn updates(kind: LevelEventKind) -> Vec<MarketDataUpdate> {
    LevelEvent {
        timestamp_ns: 1,
        venue_timestamp_ns: None,
        source_sequence: None,
        kind,
    }
    .into_updates(InstrumentId::from("TEST.MONUSD"))
    .unwrap()
}

#[test]
fn snapshot_replays_as_the_venue_sent_it() {
    let updates = updates(LevelEventKind::Snapshot {
        snapshot_kind: 0,
        bids: vec![level(99.0, 2.0), level(100.0, 1.0)],
        asks: vec![level(102.0, 4.0), level(101.0, 3.0)],
    });
    let snapshot = updates[0]
        .as_book_snapshot()
        .unwrap_or_else(|| panic!("expected snapshot, got {:?}", updates[0]));
    // As live: aggregate levels in the venue's order, which the feed sorts.
    assert_eq!(
        snapshot.bids,
        vec![
            FeedBookLevel::aggregate(99.0, 2.0),
            FeedBookLevel::aggregate(100.0, 1.0)
        ]
    );
    assert_eq!(
        snapshot.asks,
        vec![
            FeedBookLevel::aggregate(102.0, 4.0),
            FeedBookLevel::aggregate(101.0, 3.0)
        ]
    );
}

#[test]
fn l2_update_replays_the_quantity_after_and_nothing_else() {
    let updates = updates(LevelEventKind::L2Update {
        changes: vec![
            LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 5.0,
            },
            LevelChange {
                side: Side::Sell,
                price: 102.0,
                size: 0.0,
            },
        ],
    });
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].as_multi_level_book_update().unwrap().updates,
        vec![
            BookUpdate::new(1, Side::Buy, 99.0, 0.0, 5.0),
            BookUpdate::new(1, Side::Sell, 102.0, 0.0, 0.0),
        ]
    );
}

#[test]
fn l2_update_with_no_changes_emits_no_updates() {
    assert!(
        updates(LevelEventKind::L2Update {
            changes: Vec::new(),
        })
        .is_empty()
    );
}

#[test]
fn empty_or_off_book_trades_emit_no_updates() {
    for (price, size, book_trade) in [(0.0, 0.0, true), (101.0, 3.0, false)] {
        let trade = LevelEventKind::Trade {
            side: Side::Buy,
            price,
            size,
            book_trade,
            extra: Default::default(),
        };
        assert!(updates(trade).is_empty(), "book_trade={book_trade}");
    }
}

fn empty_archived_trade(
    side: ArchivedSide,
    trade_type: Option<ArchivedTradeType>,
) -> ArchivedPayload {
    ArchivedPayload::Trade {
        side,
        price: 101.0,
        size: 3.0,
        trade_id: None,
        buyer: None,
        seller: None,
        maker: None,
        taker: None,
        maker_fee: None,
        taker_fee: None,
        reason_code: None,
        trade_id_core_seq: None,
        batch_start: false,
        trade_type,
        taker_order_id: None,
        maker_order_id: None,
        block_trade: None,
        rpi: None,
        count: None,
        tx_hash: None,
        is_maker_ask: None,
        ask_account_id: None,
        bid_account_id: None,
        ask_order_id: None,
        bid_order_id: None,
    }
}

#[test]
fn unmarked_lighter_trades_stay_within_their_receive_time_and_book_boundaries() {
    let print = |time, id| LevelEvent {
        timestamp_ns: time,
        venue_timestamp_ns: None,
        source_sequence: id,
        kind: event_kind(
            &archive_without_a_book_trade_type(),
            &trade(ArchivedSide::Buy),
        ),
    };
    let mut rows = [
        print(1, Some(8)),
        print(1, Some(7)),
        LevelEvent {
            timestamp_ns: 1,
            venue_timestamp_ns: None,
            source_sequence: Some(99),
            kind: LevelEventKind::L2Update { changes: vec![] },
        },
        print(1, Some(6)),
        print(1, Some(5)),
        print(2, Some(4)),
        print(2, None),
        print(2, Some(3)),
    ];
    order_trade_batches(&InstrumentId::from("LIGHTER.BTCUSDCP"), &mut rows);
    assert_eq!(
        rows.map(|row| row.source_sequence),
        [
            Some(7),
            Some(8),
            Some(99),
            Some(5),
            Some(6),
            Some(4),
            None,
            Some(3)
        ]
    );
}

#[test]
fn an_archived_trade_type_decides_whether_a_trade_printed() {
    let book_trade = |kind: Option<&str>| {
        let payload = empty_archived_trade(ArchivedSide::Buy, kind.map(archived_trade_type));
        match event_kind(&archive(ArchivedTradeSide::Aggressor), &payload) {
            LevelEventKind::Trade { book_trade, .. } => book_trade,
            _ => panic!("expected a trade"),
        }
    };
    // An archive from before the recorder wrote a trade type.
    assert!(book_trade(None));
    assert!(book_trade(Some("MARKET")));
    assert!(!book_trade(Some("NA")));
    assert!(!book_trade(Some("INSURANCE_FUND")));
    assert!(!book_trade(Some("ADL")));
}

#[test]
fn a_venue_with_no_book_trade_type_keeps_every_trade() {
    // Lighter archives `tradeType` values such as `liquidation`; reading one
    // as Binance's would drop the trade.
    let payload = empty_archived_trade(ArchivedSide::Buy, Some(archived_trade_type("liquidation")));
    match event_kind(&archive_without_a_book_trade_type(), &payload) {
        LevelEventKind::Trade { book_trade, .. } => assert!(book_trade),
        other => panic!("expected a trade, got {other:?}"),
    }
}

#[test]
fn trade_type_preserves_utf8_at_and_beyond_the_inline_limit() {
    for value in [
        String::new(),
        "é".repeat(12),
        format!("{}é", "x".repeat(23)),
    ] {
        let kind = archived_trade_type(&value);
        assert_eq!(
            matches!(kind, ArchivedTradeType::Inline { .. }),
            value.len() <= crate::trade_order::INLINE_BYTES
        );
        assert!(kind.matches(&value));
        assert_eq!(kind.into_string(), value);
    }
}

#[test]
fn a_long_trade_type_does_not_match_a_shorter_book_type() {
    assert!(!archived_trade_type(&"M".repeat(64)).matches("MARKET"));
    assert!(!archived_trade_type(&"MARKET".repeat(8)).matches("MARKET"));
}

/// An archived trade type as the Avro decoder hands it over: an Avro string.
fn archived_trade_type(kind: &str) -> ArchivedTradeType {
    let value: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
        serde::de::IntoDeserializer::into_deserializer(kind);
    ArchivedTradeType::deserialize(value).unwrap()
}

fn trade(side: ArchivedSide) -> ArchivedPayload {
    empty_archived_trade(side, None)
}

fn archive(trade_side: ArchivedTradeSide) -> LevelArchive {
    LevelArchive {
        trade_side,
        book_trade_type: Some("MARKET"),
        seeds_from_snapshot: false,
    }
}

/// A venue whose archived `tradeType` says nothing about whether the trade
/// printed on the book, as Lighter's does not.
fn archive_without_a_book_trade_type() -> LevelArchive {
    LevelArchive {
        trade_side: ArchivedTradeSide::Aggressor,
        book_trade_type: None,
        seeds_from_snapshot: false,
    }
}

#[test]
fn trade_keeps_an_archived_aggressor_side() {
    let kind = event_kind(
        &archive(ArchivedTradeSide::Aggressor),
        &trade(ArchivedSide::Sell),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Sell,
            price: 101.0,
            size: 3.0,
            book_trade: true,
            ..
        }
    ));
}

#[test]
fn trade_inverts_an_archived_maker_side() {
    // A resting sell was lifted: the aggressor bought.
    let kind = event_kind(
        &archive(ArchivedTradeSide::Maker),
        &trade(ArchivedSide::Sell),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Buy,
            ..
        }
    ));
    let kind = event_kind(
        &archive(ArchivedTradeSide::Maker),
        &trade(ArchivedSide::Buy),
    );
    assert!(matches!(
        kind,
        LevelEventKind::Trade {
            side: Side::Sell,
            ..
        }
    ));
}

#[test]
fn updates_carry_the_venue_time_of_their_row() {
    let updates = LevelEvent {
        timestamp_ns: 10,
        venue_timestamp_ns: Some(7),
        source_sequence: None,
        kind: LevelEventKind::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price: 100.0,
                size: 1.0,
            }],
        },
    }
    .into_updates(InstrumentId::from("TEST.MONUSD"))
    .unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].timestamp(), 10);
    assert_eq!(updates[0].header.venue_timestamp_ns, Some(7));
}

/// A recorder writes its receive time as the venue time when the venue sent
/// none, as on its own minute images.
#[test]
fn a_venue_time_equal_to_the_receive_time_is_no_venue_time() {
    assert_eq!(super::super::venue_time(5, 5), None);
    assert_eq!(super::super::venue_time(4, 5), Some(4));
    assert_eq!(super::super::venue_time(6, 5), Some(6));
}

#[test]
fn archived_coinbase_and_lighter_trade_metadata_decode_into_venue_variants() {
    let cb_payload = ArchivedPayload::Trade {
        side: ArchivedSide::Buy,
        price: 0.04,
        size: 100.0,
        trade_id: None,
        buyer: None,
        seller: None,
        maker: None,
        taker: None,
        maker_fee: None,
        taker_fee: None,
        reason_code: None,
        trade_id_core_seq: None,
        batch_start: false,
        trade_type: None,
        taker_order_id: Some(ArchivedUuidU128::from_str_inline(
            "550e8400-e29b-41d4-a716-446655440000",
        )),
        maker_order_id: Some(ArchivedUuidU128::from_str_inline(
            "11111111-2222-3333-4444-555555555555",
        )),
        block_trade: None,
        rpi: None,
        count: None,
        tx_hash: None,
        is_maker_ask: None,
        ask_account_id: None,
        bid_account_id: None,
        ask_order_id: None,
        bid_order_id: None,
    };
    let cb_kind = event_kind(&archive_without_a_book_trade_type(), &cb_payload);
    let cb_updates = LevelEvent {
        timestamp_ns: 10,
        venue_timestamp_ns: None,
        source_sequence: None,
        kind: cb_kind,
    }
    .into_updates(InstrumentId::from("COINBASE.MONUSD"))
    .unwrap();
    assert_eq!(cb_updates.len(), 1);
    match &cb_updates[0].payload {
        monte_feed::MarketDataUpdatePayload::PublicTrade(
            monte_feed::PublicTradeUpdate::Coinbase(cb),
        ) => {
            assert_eq!(
                cb.taker_order_id,
                Some(0x550e_8400_e29b_41d4_a716_4466_5544_0000)
            );
            assert_eq!(
                cb.maker_order_id,
                Some(0x1111_1111_2222_3333_4444_5555_5555_5555)
            );
        }
        other => panic!("expected Coinbase public trade, got {other:?}"),
    }

    let lighter_hex = format!("de{}ad", "00".repeat(38));
    let lt_payload = ArchivedPayload::Trade {
        side: ArchivedSide::Sell,
        price: 0.04,
        size: 50.0,
        trade_id: None,
        buyer: None,
        seller: None,
        maker: None,
        taker: None,
        maker_fee: None,
        taker_fee: None,
        reason_code: None,
        trade_id_core_seq: None,
        batch_start: false,
        trade_type: Some(archived_trade_type("long-unrecognized-liquidation-type")),
        taker_order_id: None,
        maker_order_id: None,
        block_trade: None,
        rpi: None,
        count: None,
        tx_hash: Some(ArchivedHex40::from_str_inline(&lighter_hex)),
        is_maker_ask: Some(false),
        ask_account_id: Some(11),
        bid_account_id: Some(22),
        ask_order_id: Some(101),
        bid_order_id: Some(202),
    };
    let lt_kind = event_kind(&archive_without_a_book_trade_type(), &lt_payload);
    let lt_updates = LevelEvent {
        timestamp_ns: 20,
        venue_timestamp_ns: None,
        source_sequence: None,
        kind: lt_kind,
    }
    .into_updates(InstrumentId::from("LIGHTER.MONUSDCP"))
    .unwrap();
    assert_eq!(lt_updates.len(), 1);
    match &lt_updates[0].payload {
        monte_feed::MarketDataUpdatePayload::PublicTrade(
            monte_feed::PublicTradeUpdate::Lighter(lt),
        ) => {
            let mut expected = [0u8; 40];
            expected[0] = 0xde;
            expected[39] = 0xad;
            assert_eq!(lt.tx_hash, Some(expected));
            assert_eq!(
                lt.trade_type.as_deref(),
                Some("long-unrecognized-liquidation-type")
            );
            assert_eq!(lt.is_maker_ask, Some(false));
            assert_eq!(lt.ask_account_id, Some(11));
            assert_eq!(lt.bid_account_id, Some(22));
            assert_eq!(lt.ask_order_id, Some(101));
            assert_eq!(lt.bid_order_id, Some(202));
        }
        other => panic!("expected Lighter public trade, got {other:?}"),
    }
}

#[test]
fn archived_bybit_and_okx_trade_metadata_decode_into_venue_variants() {
    let bybit_payload = ArchivedPayload::Trade {
        side: ArchivedSide::Buy,
        price: 0.04,
        size: 120.0,
        trade_id: None,
        buyer: None,
        seller: None,
        maker: None,
        taker: None,
        maker_fee: None,
        taker_fee: None,
        reason_code: None,
        trade_id_core_seq: None,
        batch_start: false,
        trade_type: None,
        taker_order_id: None,
        maker_order_id: None,
        block_trade: Some(true),
        rpi: Some(false),
        count: None,
        tx_hash: None,
        is_maker_ask: None,
        ask_account_id: None,
        bid_account_id: None,
        ask_order_id: None,
        bid_order_id: None,
    };
    let bybit_kind = event_kind(&archive_without_a_book_trade_type(), &bybit_payload);
    let bybit_updates = LevelEvent {
        timestamp_ns: 30,
        venue_timestamp_ns: None,
        source_sequence: None,
        kind: bybit_kind,
    }
    .into_updates(InstrumentId::from("BYBIT.MONUSDTP"))
    .unwrap();
    assert_eq!(bybit_updates.len(), 1);
    match &bybit_updates[0].payload {
        monte_feed::MarketDataUpdatePayload::PublicTrade(monte_feed::PublicTradeUpdate::Bybit(
            b,
        )) => {
            assert_eq!(b.block_trade, Some(true));
            assert_eq!(b.rpi, Some(false));
        }
        other => panic!("expected Bybit public trade, got {other:?}"),
    }

    let okx_payload = ArchivedPayload::Trade {
        side: ArchivedSide::Sell,
        price: 0.04,
        size: 80.0,
        trade_id: None,
        buyer: None,
        seller: None,
        maker: None,
        taker: None,
        maker_fee: None,
        taker_fee: None,
        reason_code: None,
        trade_id_core_seq: None,
        batch_start: false,
        trade_type: None,
        taker_order_id: None,
        maker_order_id: None,
        block_trade: None,
        rpi: None,
        count: Some(5),
        tx_hash: None,
        is_maker_ask: None,
        ask_account_id: None,
        bid_account_id: None,
        ask_order_id: None,
        bid_order_id: None,
    };
    let okx_kind = event_kind(&archive_without_a_book_trade_type(), &okx_payload);
    let okx_updates = LevelEvent {
        timestamp_ns: 40,
        venue_timestamp_ns: None,
        source_sequence: None,
        kind: okx_kind,
    }
    .into_updates(InstrumentId::from("OKX.MONUSDTP"))
    .unwrap();
    assert_eq!(okx_updates.len(), 1);
    match &okx_updates[0].payload {
        monte_feed::MarketDataUpdatePayload::PublicTrade(monte_feed::PublicTradeUpdate::Okx(o)) => {
            assert_eq!(o.count, Some(5));
        }
        other => panic!("expected OKX public trade, got {other:?}"),
    }
}

#[test]
fn kalshi_decoders_preserve_block_prints_and_snapshot_origin() {
    use apache_avro::{Schema, Writer, types::Value};

    let schema = Schema::parse_str(include_str!("../../schemas/kalshi_market_event.avsc")).unwrap();
    let root = std::env::temp_dir().join(format!("monte_kalshi_block_{}", std::process::id()));
    let day = root.join("1970/01/01");
    std::fs::create_dir_all(&day).unwrap();
    let path = day.join("1000_2000.avro");
    let null = || Value::Union(0, Box::new(Value::Null));
    let trade = Value::Record(vec![
        ("side".into(), Value::Enum(2, "Sell".into())),
        ("price".into(), Value::Double(0.5)),
        ("size".into(), Value::Double(10.0)),
        ("tradeId".into(), Value::String("t".into())),
        (
            "isBlockTrade".into(),
            Value::Union(1, Box::new(Value::Boolean(true))),
        ),
    ]);
    let mut writer = Writer::new(&schema, Vec::new());
    writer
        .append(Value::Record(vec![
            ("eventType".into(), Value::Enum(3, "Trade".into())),
            ("sequenceNumber".into(), Value::Long(1)),
            ("sourceSequence".into(), null()),
            ("exchangeClock".into(), null()),
            ("timestampNs".into(), Value::Long(1050)),
            ("eventTimestampNs".into(), null()),
            ("receivedTimestampNs".into(), Value::Long(1100)),
            ("ticker".into(), Value::String("TEST".into())),
            ("symbol".into(), Value::String("TEST".into())),
            ("snapshotKind".into(), Value::Long(0)),
            ("payload".into(), Value::Union(2, Box::new(trade))),
        ]))
        .unwrap();
    for kind in [
        crate::kalshi::VENUE_SNAPSHOT,
        crate::kalshi::MINUTE_SNAPSHOT,
        crate::kalshi::GAP_SNAPSHOT,
    ] {
        let empty = Value::Record(vec![
            ("bids".into(), Value::Array(vec![])),
            ("asks".into(), Value::Array(vec![])),
        ]);
        writer
            .append(Value::Record(vec![
                ("eventType".into(), Value::Enum(1, "Snapshot".into())),
                ("sequenceNumber".into(), Value::Long(1 + kind)),
                ("sourceSequence".into(), null()),
                ("exchangeClock".into(), null()),
                ("timestampNs".into(), Value::Long(1100 + kind)),
                ("eventTimestampNs".into(), null()),
                ("receivedTimestampNs".into(), Value::Long(1100 + kind)),
                ("ticker".into(), Value::String("TEST".into())),
                ("symbol".into(), Value::String("TEST".into())),
                ("snapshotKind".into(), Value::Long(kind)),
                ("payload".into(), Value::Union(0, Box::new(empty))),
            ]))
            .unwrap();
    }
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();

    let instrument = InstrumentId::from("KALSHI.TEST");
    let archive = archive_without_a_book_trade_type();
    let packets = load_level_packets(
        &archive,
        &root,
        &instrument,
        1000,
        2000,
        false,
        None,
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    let updates = replay_archive_file(&archive, &path, &instrument).unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(packets.len(), 4);
    for (packet, update) in packets.iter().zip(&updates) {
        assert_eq!(packet.updates(), std::slice::from_ref(update));
    }
    use monte_feed::{GenericSourceEventType, SourceEventType};
    assert_eq!(
        updates[1].header.source_event_type,
        SourceEventType::Generic(GenericSourceEventType::EmptyBookSeed)
    );
    assert!(updates[2].is_recorder_book_snapshot());
    assert_eq!(
        updates[3].header.source_event_type,
        SourceEventType::Generic(GenericSourceEventType::BookSnapshot)
    );
    assert_eq!(updates[0].header.venue_timestamp_ns, Some(1050));
    assert_eq!(updates[0].timestamp(), 1100);
    assert!(matches!(
        updates[0].payload,
        monte_feed::MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::KalshiBlock(_))
    ));
}

#[test]
fn atlas_source_sequence_and_legacy_trade_id_fallback_match_between_fast_and_serde_decoders() {
    use apache_avro::{Codec, Schema, Writer, types::Value};

    let schema = Schema::parse_str(include_str!("../../schemas/atlas_market_event.avsc")).unwrap();
    let root = std::env::temp_dir().join(format!(
        "monte_atlas_level_archive_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let day = root.join("1970/01/01");
    std::fs::create_dir_all(&day).unwrap();
    let seg_path = day.join("1000_2000.avro");

    let make_row = |event_type: &str,
                    seq_num: i64,
                    source_seq: Option<i64>,
                    ts_ns: i64,
                    recv_ns: i64,
                    payload: Value| {
        let event_idx = match event_type {
            "Snapshot" => 1,
            "L2Update" => 2,
            "Trade" => 3,
            _ => unreachable!(),
        };
        Value::Record(vec![
            (
                "eventType".into(),
                Value::Enum(event_idx, event_type.into()),
            ),
            ("sequenceNumber".into(), Value::Long(seq_num)),
            (
                "sourceSequence".into(),
                match source_seq {
                    Some(v) => Value::Union(1, Box::new(Value::Long(v))),
                    None => Value::Union(0, Box::new(Value::Null)),
                },
            ),
            (
                "prevUpdateId".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("streamSeq".into(), Value::Union(0, Box::new(Value::Null))),
            ("timestampNs".into(), Value::Long(ts_ns)),
            ("receivedTimestampNs".into(), Value::Long(recv_ns)),
            ("marketType".into(), Value::String("perp".into())),
            ("symbol".into(), Value::String("BTCUSDTP".into())),
            ("marketId".into(), Value::Long(4_294_967_297)),
            ("payload".into(), payload),
        ])
    };
    let make_trade = |trade_id: &str| {
        Value::Union(
            2,
            Box::new(Value::Record(vec![
                ("side".into(), Value::Enum(1, "Buy".into())),
                ("price".into(), Value::Double(70_000.0)),
                ("size".into(), Value::Double(0.25)),
                ("tradeId".into(), Value::String(trade_id.into())),
                ("liquidation".into(), Value::Boolean(false)),
            ])),
        )
    };

    {
        let mut writer = Writer::with_codec(&schema, Vec::new(), Codec::Null);
        writer
            .append(make_row(
                "Snapshot",
                0,
                Some(100),
                1000,
                1050,
                Value::Union(
                    0,
                    Box::new(Value::Record(vec![
                        (
                            "bids".into(),
                            Value::Array(vec![Value::Record(vec![
                                ("price".into(), Value::Double(69_999.0)),
                                ("size".into(), Value::Double(1.0)),
                            ])]),
                        ),
                        (
                            "asks".into(),
                            Value::Array(vec![Value::Record(vec![
                                ("price".into(), Value::Double(70_000.0)),
                                ("size".into(), Value::Double(1.0)),
                            ])]),
                        ),
                    ])),
                ),
            ))
            .unwrap();
        // New-format trade with explicit sourceSequence
        writer
            .append(make_row(
                "Trade",
                1,
                Some(105),
                1010,
                1060,
                make_trade("core:105:0"),
            ))
            .unwrap();
        // Legacy trade with sourceSequence: null and tradeId: "core:108:1"
        writer
            .append(make_row(
                "Trade",
                2,
                None,
                1020,
                1070,
                make_trade("core:108:1"),
            ))
            .unwrap();
        std::fs::write(&seg_path, writer.into_inner().unwrap()).unwrap();
    }

    let archive = LevelArchive {
        trade_side: ArchivedTradeSide::Aggressor,
        book_trade_type: None,
        seeds_from_snapshot: false,
    };
    let instrument = InstrumentId::from("ATLAS.BTCUSDTP");
    let fast_packets = load_level_packets(
        &archive,
        &root,
        &instrument,
        1000,
        2000,
        false,
        None,
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    let fast_updates: Vec<_> = fast_packets
        .into_iter()
        .flat_map(|p| p.into_updates())
        .collect();
    let serde_updates = replay_archive_file(&archive, &seg_path, &instrument).unwrap();
    assert_eq!(fast_updates, serde_updates);
    let seqs: Vec<_> = fast_updates
        .iter()
        .map(|u| u.header.source_sequence)
        .collect();
    assert_eq!(seqs, vec![Some(100), Some(105), Some(108)]);

    // Non-ATLAS instruments keep header.source_sequence == None.
    let non_atlas =
        replay_archive_file(&archive, &seg_path, &InstrumentId::from("BYBIT.BTCUSDTP")).unwrap();
    assert!(non_atlas.iter().all(|u| u.header.source_sequence.is_none()));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn gum_recording_before_cache_age_keeps_every_fill_in_both_decoders() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/market_data/gum/perp/events/ZEC");
    let segment = root.join("2026/12/23/1798056307253879000_1798056377258239000.avro");
    let instrument = InstrumentId::from("GUM.ZECUSDCP");
    let archive = archive_without_a_book_trade_type();
    let expected = replay_archive_file(&archive, &segment, &instrument).unwrap();
    let packets = load_level_packets(
        &archive,
        &root,
        &instrument,
        1_798_056_307_253_879_000,
        1_798_056_377_258_239_000,
        true,
        None,
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    let actual: Vec<_> = packets.into_iter().flat_map(|p| p.into_updates()).collect();
    assert_eq!(actual.len(), 708);
    assert_eq!(actual, expected);
    let fills: Vec<_> = actual
        .iter()
        .filter_map(|update| match &update.payload {
            monte_feed::MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Gum(t)) => Some(t),
            _ => None,
        })
        .collect();
    assert_eq!(fills.len(), 13);
    assert!(
        fills
            .iter()
            .all(|t| !t.trade_id.is_empty() && !t.buyer.is_empty() && !t.seller.is_empty())
    );
    assert!(
        fills
            .windows(2)
            .any(|pair| pair[0].trade_id == pair[1].trade_id)
    );
}

/// The recorder opens no segment after a market matures, so the archive is
/// whole without one. Data missing before the maturity is still missing.
#[test]
fn a_matured_market_needs_no_segment_after_its_maturity() {
    const MINUTE: i64 = 60_000_000_000;
    const MATURITY: i64 = 1_799_884_800_000_000_000;
    let maturing = InstrumentId::from("PENDLELOB.143.PT_AAA_14JAN2027_AAAAAA");
    let later = InstrumentId::from("PENDLELOB.143.PT_AAA_15JAN2027_AAAAAA");
    let root = std::env::temp_dir().join(format!("monte_matured_{}", std::process::id()));
    let day = root.join("2027/01/13");
    std::fs::create_dir_all(&day).unwrap();
    let covers = |instrument: &InstrumentId, start_ns: i64, end_ns: i64| {
        let paths = discover_avro_files(&root, start_ns, end_ns).unwrap();
        ensure_covers_end(&root, &paths, end_ns, instrument).map_err(|error| error.to_string())
    };
    let early = format!("{}_{}.avro", MATURITY - 20 * MINUTE, MATURITY - 10 * MINUTE);
    std::fs::write(day.join(early), b"").unwrap();
    let error = covers(&maturing, MATURITY - 15 * MINUTE, MATURITY + MINUTE).unwrap_err();
    assert!(
        error.contains(&format!("cuts off before replay end {MATURITY}")),
        "{error}"
    );

    let last = format!("{}_{MATURITY}.avro", MATURITY - 10 * MINUTE);
    std::fs::write(day.join(last), b"").unwrap();
    // The run's last window can lie wholly after the maturity.
    for start_ns in [MATURITY - MINUTE, MATURITY + 100 * MINUTE] {
        covers(&maturing, start_ns, MATURITY + 120 * MINUTE).unwrap();
        covers(&later, start_ns, MATURITY + 120 * MINUTE).unwrap_err();
    }
    covers(&maturing, MATURITY - MINUTE, MATURITY).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
