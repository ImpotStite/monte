use super::config::{BookStream, Config, MarketConfig};
use super::*;
use crate::binance::depth_snapshot::DepthSnapshot;
use crate::binance::depth_snapshot::SnapshotResult;
use crate::level_events::Level;
use crate::replay::based::{
    load_test_packets as load_based_test_packets, replay_archive_file as replay_based_archive_file,
};
use monte_core::{InstrumentId, Side};
use monte_engine::{LevelUpdate, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
use monte_venues::based::{Category, MarketDefinition};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

fn temp_dir(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "based_recorder_test_{tag}_{}_{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn test_definition(category: Category, symbol: &str) -> MarketDefinition {
    let instrument = match category {
        Category::Spot => format!("BASED.{symbol}"),
        Category::Perp => format!("BASED.{symbol}P"),
    };
    MarketDefinition {
        schema_version: 1,
        instrument,
        category,
        symbol: symbol.to_owned(),
        base: "BTC".to_owned(),
        quote: "USDT".to_owned(),
        tick_size: "1".to_owned(),
        step_size: "0.00001".to_owned(),
        min_qty: Some("0.00001".to_owned()),
        min_notional: Some("10".to_owned()),
        atlas_symbol: (category == Category::Perp).then(|| format!("{symbol}-PERP")),
        atlas_market_id: (category == Category::Perp).then_some(1),
    }
}

fn test_app(root: &Path, book_stream: BookStream) -> CategoryApp {
    let _env = crate::test_env::recorder_env();
    test_app_in_env(root, book_stream)
}

fn test_app_in_env(root: &Path, book_stream: BookStream) -> CategoryApp {
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/based_market_event.avsc")).unwrap(),
    ));
    let config = Config {
        spot_ws_url: "wss://api.based.trade".into(),
        perp_ws_url: "wss://api.based.trade".into(),
        data_dir: root.join("based"),
        run_seconds: None,
        segment_duration: None,
        initial_lookback: Duration::from_secs(60 * 60),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        book_stream,
        depth_levels: 20,
        depth_interval: "0ms".into(),
        spot_rest_url: "https://api.based.trade".into(),
        perp_rest_url: "https://api.based.trade".into(),
        snapshot_limit: 500,
        category: Some(Category::Perp),
        markets: vec![MarketConfig::new(test_definition(Category::Perp, "BTCUSDT")).unwrap()],
    };
    let mut apps = CategoryApp::from_config(config, schema).unwrap();
    let mut app = apps.remove(0);
    app.min_event_timestamp_ns = 0;
    app
}

fn avro_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out.sort();
    out
}

#[tokio::test]
async fn diff_book_seeds_replays_updates_trades_and_handles_gaps() {
    let root = temp_dir("diff_roundtrip");
    let mut app = test_app(&root, BookStream::Diff);

    // 1. First diff buffers and requests a snapshot.
    // Based API uses doubled Atlas ids: snapshot lastUpdateId = 2p+1, first diff U = 2p+1, u = 2q.
    let diff1 = r#"{"stream":"btcusdt@depth@0ms","data":{"e":"depthUpdate","E":1793585071728,"T":1793585071724,"s":"BTCUSDT","U":1001,"u":1004,"pu":1000,"b":[["48524.0","0.5"]],"a":[["48528.0","1.2"]]}}"#;
    app.handle_text(diff1, 1_793_585_071_730_000_000).unwrap();

    // 2. Snapshot arrives with lastUpdateId = 1001, bridging diff1 (1001 <= 1001 <= 1004).
    app.handle_depth_snapshot(SnapshotResult {
        symbol: "BTCUSDT".into(),
        snapshot: Ok(DepthSnapshot {
            last_update_id: 1001,
            event_time_ms: Some(1_793_585_071_720),
            transaction_time_ms: Some(1_793_585_071_718),
            bids: vec![Level {
                price: 48524.0,
                size: 0.3,
            }],
            asks: vec![Level {
                price: 48528.0,
                size: 1.0,
            }],
        }),
    })
    .unwrap();

    // 3. Subsequent contiguous diff (pu == 1004) applies immediately.
    let diff2 = r#"{"stream":"btcusdt@depth@0ms","data":{"e":"depthUpdate","E":1793585071800,"T":1793585071795,"s":"BTCUSDT","U":1005,"u":1008,"pu":1004,"b":[["48525.0","0.2"]],"a":[]}}"#;
    app.handle_text(diff2, 1_793_585_071_805_000_000).unwrap();

    // 4. Trade prints (buyerIsMaker=true => aggressor Sell).
    let trade = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1793585071810,"T":1793585071805,"s":"BTCUSDT","t":810431500015,"p":"48525.0","q":"0.1","X":"MARKET","m":true}}"#;
    app.handle_text(trade, 1_793_585_071_815_000_000).unwrap();

    // 5. Gap diff (pu != 1008) emits empty-snapshot unseed marker.
    let gap = r#"{"stream":"btcusdt@depth@0ms","data":{"e":"depthUpdate","E":1793585071900,"T":1793585071895,"s":"BTCUSDT","U":1021,"u":1024,"pu":1020,"b":[["48520.0","1.0"]],"a":[]}}"#;
    app.handle_text(gap, 1_793_585_071_905_000_000).unwrap();

    app.flush_live().unwrap();
    app.close_writers().unwrap();

    let files = avro_files(&root);
    assert_eq!(files.len(), 1);
    let instrument = InstrumentId::from("BASED.BTCUSDTP");
    let updates = replay_based_archive_file(&files[0], &instrument).unwrap();
    assert_eq!(updates.len(), 5);
    assert!(matches!(
        &updates[0].payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap))
            if snap.bids.len() == 1 && snap.asks.len() == 1
    ));
    assert!(matches!(
        &updates[1].payload,
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(_))
    ));
    assert!(matches!(
        &updates[2].payload,
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(_))
    ));
    assert!(matches!(
        &updates[3].payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
            if t.side == Side::Sell && (t.price - 48525.0).abs() < 1e-9
    ));
    // Gap emits empty snapshot unseed marker.
    assert!(matches!(
        &updates[4].payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap))
            if snap.bids.is_empty() && snap.asks.is_empty()
    ));

    // Also verify HistoricalSource resolves the recorded market via its Avro header.
    let end_ns = (now_timestamp_ns().unwrap() as u64) + 60_000_000_000;
    let packets =
        load_based_test_packets(&root, &instrument, 1_793_585_000_000_000_000, end_ns, false)
            .unwrap();
    assert!(!packets.is_empty());

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn upstream_interruption_error_frame_bails() {
    let root = temp_dir("error_frame");
    let mut app = test_app(&root, BookStream::Diff);
    let err_msg = r#"{"error":{"code":-1001,"msg":"Market data for btcusdt@depth@0ms was interrupted; reconnect and resync."}}"#;
    let err = app
        .handle_text(err_msg, 1_793_585_071_730_000_000)
        .unwrap_err();
    assert!(format!("{err:#}").contains("-1001"), "{err:#}");
    app.close_writers().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn subscribe_control_reply_is_ignored() {
    let root = temp_dir("control_reply");
    let mut app = test_app(&root, BookStream::Diff);
    app.handle_text(r#"{"result":null,"id":1}"#, 1_793_585_071_730_000_000)
        .unwrap();
    app.close_writers().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn top_level_code_error_frame_with_id_bails() {
    let root = temp_dir("code_error_frame");
    let mut app = test_app(&root, BookStream::Diff);
    let err = app
        .handle_text(
            r#"{"code":2,"msg":"Invalid request","id":1}"#,
            1_793_585_071_730_000_000,
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("code=2"), "{err:#}");
    app.close_writers().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn minute_image_and_non_market_trade_filtering_match_replay() {
    let root = temp_dir("minute_image_and_trade_type");
    let mut app = test_app(&root, BookStream::Diff);
    let t0 = 1_793_585_071_730_000_000_i64;
    let diff = r#"{"stream":"btcusdt@depth@0ms","data":{"e":"depthUpdate","E":1793585071720,"T":1793585071700,"s":"BTCUSDT","U":101,"u":102,"pu":100,"b":[["48500","1.5"]],"a":[["48550","2.0"]]}}"#;
    app.handle_text(diff, t0).unwrap();
    app.handle_depth_snapshot(SnapshotResult {
        symbol: "BTCUSDT".into(),
        snapshot: Ok(DepthSnapshot {
            last_update_id: 101,
            event_time_ms: Some(1_793_585_071_700),
            transaction_time_ms: Some(1_793_585_071_700),
            bids: vec![Level {
                price: 48500.0,
                size: 1.0,
            }],
            asks: vec![Level {
                price: 48550.0,
                size: 2.0,
            }],
        }),
    })
    .unwrap();

    // Non-MARKET trade (e.g. INSURANCE_FUND) is archived with tradeType, and
    // filtered out during replay just as on live.
    let non_market_trade = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1793585072000,"T":1793585072000,"s":"BTCUSDT","t":10,"p":"48525","q":"0.1","m":true,"X":"INSURANCE_FUND"}}"#;
    app.handle_text(non_market_trade, t0 + 1_000_000).unwrap();
    let market_trade = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1793585073000,"T":1793585073000,"s":"BTCUSDT","t":11,"p":"48525","q":"0.2","m":false,"X":"MARKET"}}"#;
    app.handle_text(market_trade, t0 + 2_000_000).unwrap();

    // Advance past the next minute boundary after snapshot acceptance to trigger
    // a periodic full book image.
    let minute_later = crate::recorder_common::next_image_ns(now_timestamp_ns().unwrap());
    app.write_due_images(minute_later).unwrap();
    app.flush_live().unwrap();
    app.close_writers().unwrap();

    let files = avro_files(&root);
    let instrument = InstrumentId::from("BASED.BTCUSDTP");
    let mut updates = Vec::new();
    for file in &files {
        updates.extend(replay_based_archive_file(file, &instrument).unwrap());
    }
    let trades: Vec<_> = updates
        .iter()
        .filter(|u| matches!(u.payload, MarketDataUpdatePayload::PublicTrade(_)))
        .collect();
    assert_eq!(trades.len(), 1, "non-MARKET trade should be filtered out");
    let snapshots: Vec<_> = updates
        .iter()
        .filter(|u| matches!(u.payload, MarketDataUpdatePayload::Snapshot(_)))
        .collect();
    assert_eq!(
        snapshots.len(),
        2,
        "expected initial snapshot + minute image"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn live_trades_keep_their_venue_time() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    crate::test_env::with_recorder_env::<serde_json::Value>(
        "based_live_trade_time",
        &[],
        &[("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))],
        |root| {
            let mut app = test_app_in_env(root, BookStream::Diff);
            let received_ns = now_timestamp_ns().unwrap();
            let first_ms = received_ns / 1_000_000 - 50;
            for (id, ms, read_ns) in [(1, 0, 0), (2, 1, 0), (3, 1, 1_000_000)] {
                let trade = serde_json::json!({"stream": "btcusdt@trade", "data": {
                    "e": "trade", "E": first_ms + ms, "T": first_ms + ms, "s": "BTCUSDT",
                    "t": id, "p": "48525.0", "q": "0.1", "X": "MARKET", "m": true}});
                app.handle_text(&trade.to_string(), received_ns + read_ns)
                    .unwrap();
            }
            app.flush_live().unwrap();
            app.close_writers().unwrap();
            crate::test_env::assert_live_matches_archive(&payloads, root, "BASED.BTCUSDTP");
        },
    );
}
