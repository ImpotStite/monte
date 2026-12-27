use super::*;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::with_env;
use monte_core::InstrumentId;
use monte_engine::{LevelUpdate, MarketDataUpdatePayload, SnapshotUpdate};
use monte_venues::travix::MarketDefinition;
use serde_json::json;

fn test_schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/travix_market_event.avsc")).unwrap(),
    ))
}

fn test_app(dir: PathBuf) -> App {
    let def = MarketDefinition {
        schema_version: travix::DEFINITION_SCHEMA_VERSION,
        instrument: "TRAVIX.MONUSDCP".into(),
        pair_id: 2,
        venue_symbol: "MON-USDC".into(),
        base: "MON".into(),
        quote: "USDC".into(),
        price_tick: "0.00001".into(),
        quantity_step: "1".into(),
        min_quantity: Some("2500".into()),
        max_quantity: Some("2000000".into()),
        min_notional: Some("15".into()),
        max_leverage: Some(20),
        default_leverage: Some(5),
    };
    let definition_json = serde_json::to_string(&def).unwrap();
    let config = Config {
        data_dir: dir.join("travix"),
        ws_url: "ws://127.0.0.1:0/ws".into(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(600),
        avro_codec: AvroCodecChoice::Null,
        markets: vec![MarketConfig {
            pair_id: 2,
            venue_symbol: "MON-USDC".into(),
            instrument_symbol: "MONUSDCP".into(),
            market_dir: "MONUSDCP".into(),
            definition_json,
        }],
    };
    let mut app = App::from_config(config, test_schema()).unwrap();
    app.min_event_timestamp_ns = 0;
    app.periodic_images = false;
    app
}

/// Pins `compute_fnv1a64_checksum` against an actual live snapshot and delta
/// captured from `wss://perp.travix.so/ws` on `v1_orderbook/2` (`MON-USDC`).
#[test]
fn live_captured_snapshot_and_deltas_match_fnv1a64_checksum() {
    let temp = std::env::temp_dir().join(format!("travix_checksum_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let vars = [
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
    ];

    with_env(&vars, || {
        let mut app = test_app(temp.clone());
        let base_ns = now_timestamp_ns().unwrap();
        let trade_ms = base_ns / 1_000_000 + 250;

        let snapshot = r#"{"type":"channel_data","channel":"v1_orderbook/2","event":"snapshot","book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","sequence":31378,"checksum":"46c5edb22586c434","checksum_depth":20,"checksum_algorithm":"fnv1a64","sequence_raw":"31378","contents":{"bids":[["0.00653","6482"],["0.00652","11923"],["0.0065","11646"],["0.00647","9180"],["0.00645","9209"],["0.00642","9252"]],"asks":[["0.00656","2611"],["0.00657","9041"],["0.00659","6146"],["0.0066","12524"],["0.00662","8972"],["0.00665","8932"],["0.00667","8905"]],"book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","sequence":31378,"checksum":"46c5edb22586c434","checksum_depth":20,"checksum_algorithm":"fnv1a64","sequence_raw":"31378"}}"#;
        let delta1 = r#"{"type":"channel_data","channel":"v1_orderbook/2","event":"orderbook","book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","sequence":31379,"checksum":"bad6d0830a13d949","checksum_depth":20,"checksum_algorithm":"fnv1a64","sequence_raw":"31379","contents":{"asks":[{"price":"0.00656","quantity":"2610"}],"bids":[],"book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","checksum":"bad6d0830a13d949","checksum_algorithm":"fnv1a64","checksum_depth":20,"pair_id":2,"sequence":31379,"sequence_raw":"31379"}}"#;
        let delta2 = r#"{"type":"channel_data","channel":"v1_orderbook/2","event":"orderbook","book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","sequence":31380,"checksum":"f77675660e375836","checksum_depth":20,"checksum_algorithm":"fnv1a64","sequence_raw":"31380","contents":{"asks":[{"price":"0.00659","quantity":"6141"},{"price":"0.00658","quantity":"3529"},{"price":"0.0066","quantity":"11606"},{"price":"0.00656","quantity":"0"}],"bids":[],"book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","checksum":"f77675660e375836","checksum_algorithm":"fnv1a64","checksum_depth":20,"pair_id":2,"sequence":31380,"sequence_raw":"31380"}}"#;
        let trade = format!(
            r#"{{"type":"channel_data","channel":"v1_trades/2","event":"trade","contents":{{"price":"0.00656","quantity":"2610","taker_is_long":true,"timestamp":{trade_ms},"trade_id":"t-1"}}}}"#
        );

        app.handle_text(snapshot, base_ns).unwrap();
        app.handle_text(delta1, base_ns + 100_000_000).unwrap();
        app.handle_text(delta2, base_ns + 200_000_000).unwrap();
        app.handle_text(&trade, base_ns + 300_000_000).unwrap();
        assert!(
            app.resubscribe.is_empty(),
            "checksums should all match without resync"
        );

        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let reader = HistoricalMarketDataReader::new(Some(temp.clone())).unwrap();
        let packets = reader
            .load_packets(
                &InstrumentId::from("TRAVIX.MONUSDCP"),
                base_ns as u64,
                (base_ns + 1_000_000_000) as u64,
            )
            .unwrap();
        assert_eq!(packets.len(), 4);
        assert!(matches!(
            packets[0].updates()[0].payload,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
        ));
        assert_eq!(packets[0].updates()[0].header.venue_timestamp_ns, None);
        assert!(matches!(
            packets[1].updates()[0].payload,
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(_))
        ));
        assert_eq!(packets[1].updates()[0].header.venue_timestamp_ns, None);
        let trade_update = &packets[3].updates()[0];
        assert_eq!(
            trade_update.header.venue_timestamp_ns,
            Some((trade_ms * 1_000_000) as u64)
        );
        match &trade_update.payload {
            MarketDataUpdatePayload::PublicTrade(
                monte_engine::PublicTradeUpdate::TradeUpdate(trade),
            ) => {
                assert_eq!(trade.side, Side::Buy);
                assert!((trade.price - 0.00656).abs() < 1e-12);
                assert!((trade.size - 2610.0).abs() < 1e-12);
            }
            other => panic!("expected PublicTrade, got {other:?}"),
        }

        let rules = crate::replay::recorded_size_rules(&temp, "TRAVIX.MONUSDCP")
            .unwrap()
            .expect("recorded size rules");
        assert_eq!(rules.size_units, Some(1.0));
        assert_eq!(rules.min_quantity, Some(2500.0));
        assert_eq!(rules.min_notional, Some(15.0));
        crate::test_env::assert_live_matches_archive(&payloads, &temp, "TRAVIX.MONUSDCP");
    });

    let _ = std::fs::remove_dir_all(&temp);
}

#[test]
fn sequence_gap_emits_empty_snapshot_unseed_marker_and_queues_resubscribe() {
    let temp = std::env::temp_dir().join(format!("travix_gap_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);

    with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let mut app = test_app(temp.clone());
        let base_ns = now_timestamp_ns().unwrap();
        let snapshot = r#"{"type":"channel_data","channel":"v1_orderbook/2","event":"snapshot","book_epoch":"0593225e-a782-4b0d-b1b3-f798e3ef37f9","sequence":31378,"checksum":"46c5edb22586c434","checksum_depth":20,"checksum_algorithm":"fnv1a64","sequence_raw":"31378","contents":{"bids":[["0.00653","6482"],["0.00652","11923"],["0.0065","11646"],["0.00647","9180"],["0.00645","9209"],["0.00642","9252"]],"asks":[["0.00656","2611"],["0.00657","9041"],["0.00659","6146"],["0.0066","12524"],["0.00662","8972"],["0.00665","8932"],["0.00667","8905"]]}}"#;
        let gap_delta = json!({
            "type": "channel_data",
            "channel": "v1_orderbook/2",
            "event": "orderbook",
            "book_epoch": "0593225e-a782-4b0d-b1b3-f798e3ef37f9",
            "sequence": 31385,
            "checksum": "0000000000000000",
            "checksum_depth": 20,
            "checksum_algorithm": "fnv1a64",
            "contents": {"bids": [], "asks": [{"price": "0.00656", "quantity": "1"}]}
        })
        .to_string();

        app.handle_text(snapshot, base_ns).unwrap();
        app.handle_text(&gap_delta, base_ns + 100_000_000).unwrap();

        assert_eq!(app.resubscribe, vec![2]);
        assert!(!app.markets_by_pair_id[&2].book.is_synced());

        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let reader = HistoricalMarketDataReader::new(Some(temp.clone())).unwrap();
        let packets = reader
            .load_packets(
                &InstrumentId::from("TRAVIX.MONUSDCP"),
                base_ns as u64,
                (base_ns + 1_000_000_000) as u64,
            )
            .unwrap();
        assert_eq!(packets.len(), 2);
        match &packets[1].updates()[0].payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                assert!(snap.bids.is_empty() && snap.asks.is_empty());
            }
            other => panic!("expected empty snapshot unseed marker, got {other:?}"),
        }
    });

    let _ = std::fs::remove_dir_all(&temp);
}
