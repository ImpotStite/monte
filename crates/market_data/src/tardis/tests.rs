//! End-to-end tests for Tardis CSV backfill -> Avro segments -> replay.

use super::config::BackfillConfig;
use super::run_backfill;
use crate::replay::HistoricalMarketDataReader;
use crate::replay::fallback::missing_tardis_fallback_message;
use flate2::Compression;
use flate2::write::GzEncoder;
use monte_core::{InstrumentId, Side};
use monte_engine::{
    LevelUpdate, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate,
};
use monte_venues::tardis::{
    DEFINITION_SCHEMA_VERSION, MarketDefinition, MarketKind, TardisExchange,
};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn write_gz(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = File::create(path).unwrap();
    let mut enc = GzEncoder::new(file, Compression::default());
    enc.write_all(contents.as_bytes()).unwrap();
    enc.finish().unwrap();
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "monte-tardis-test-{tag}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn backfill_and_replay_binance_with_bbo_overlay_and_trades() {
    let tmp = TempDir::new("binance");
    let datasets_root = tmp.0.join("datasets");
    let market_data_root = tmp.0.join("market_data");

    // 2026-12-01 00:00:00 UTC in microseconds = 1_796_083_200_000_000
    let day_start_us: i64 = 1_796_083_200_000_000;
    // Start backfill 10 seconds into the day to exercise mid-day LocalBook seeding.
    let write_start_ns = (day_start_us + 10_000_000) * 1_000;
    let write_end_ns = (day_start_us + 140_000_000) * 1_000;

    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         binance-futures,BTCUSDT,{t0},{t0},true,bid,100.0,5.0\n\
         binance-futures,BTCUSDT,{t0},{t0},true,bid,99.5,3.0\n\
         binance-futures,BTCUSDT,{t0},{t0},true,ask,100.5,4.0\n\
         binance-futures,BTCUSDT,{t0},{t0},true,ask,101.0,6.0\n\
         binance-futures,BTCUSDT,{t5},{t5},false,bid,100.0,7.0\n\
         binance-futures,BTCUSDT,{t12},{t12},false,ask,100.5,2.5\n\
         binance-futures,BTCUSDT,{t80},{t80},false,bid,99.5,0.0\n",
        t0 = day_start_us + 1_000_000,
        t5 = day_start_us + 5_000_000,
        t12 = day_start_us + 12_000_000,
        t80 = day_start_us + 80_000_000,
    );
    let bbo_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount\n\
         binance-futures,BTCUSDT,{t11},{t11},2.5,100.5,100.2,1.5\n\
         binance-futures,BTCUSDT,{t11_stale},{t12_recv},1.0,100.6,100.0,1.0\n",
        t11 = day_start_us + 11_000_000,
        // Venue timestamp earlier than t12 depth update -> must be dropped as stale.
        t11_stale = day_start_us + 11_500_000,
        t12_recv = day_start_us + 12_500_000,
    );
    let trades_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,id,side,price,amount\n\
         binance-futures,BTCUSDT,{t15},{t15},42,buy,100.5,0.5\n",
        t15 = day_start_us + 15_000_000,
    );

    write_gz(
        &datasets_root.join("binance-futures/incremental_book_L2/2026/12/01/BTCUSDT.csv.gz"),
        &l2_csv,
    );
    write_gz(
        &datasets_root.join("binance-futures/book_ticker/2026/12/01/BTCUSDT.csv.gz"),
        &bbo_csv,
    );
    write_gz(
        &datasets_root.join("binance-futures/trades/2026/12/01/BTCUSDT.csv.gz"),
        &trades_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "BINANCE.BTCUSDTP".to_owned(),
        tardis_exchange: TardisExchange::BinanceFutures,
        tardis_symbol: "BTCUSDT".to_owned(),
        kind: MarketKind::Perp,
        base: None,
        quote: None,
    };
    let config = BackfillConfig::for_definition(
        market_data_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        true,
        true,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
    let instrument = InstrumentId::new("BINANCE.BTCUSDTP");
    let packets = reader
        .load_packets(&instrument, write_start_ns as u64, write_end_ns as u64)
        .unwrap();

    // Expect:
    // 1) Initial seeded snapshot at write_start_ns with bid 100.0 @ 7.0 (from t5 delta!)
    // 2) BBO overlay at t11 setting bid 100.2 @ 1.5, ask 100.5 @ 2.5
    // 3) L2Update at t12 reconciling 100.2 back to 0.0 and setting ask 100.5 @ 2.5
    // 4) Stale BBO at t12_recv (venue ts < t12) dropped!
    // 5) Trade at t15 (buy 0.5 @ 100.5)
    // 6) Periodic 1-min snapshot + L2Update at t80 removing bid 99.5
    let mut snapshot_count = 0;
    let mut saw_bbo_100_2 = false;
    let mut saw_reconcile_100_2_zero = false;
    let mut saw_trade = false;
    let mut saw_stale_100_6 = false;

    for packet in &packets {
        for update in packet.updates() {
            match &update.payload {
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                    snapshot_count += 1;
                    if snapshot_count == 1 {
                        assert_eq!(snap.bids[0].price, 100.0);
                        assert_eq!(snap.bids[0].quantity(), 7.0);
                        assert_eq!(snap.asks[0].price, 100.5);
                        assert_eq!(snap.asks[0].quantity(), 4.0);
                    }
                }
                MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(multi)) => {
                    for u in &multi.updates {
                        if u.side == Side::Buy && u.price == 100.2 && u.qty_after == 1.5 {
                            saw_bbo_100_2 = true;
                        }
                        if u.side == Side::Buy && u.price == 100.2 && u.qty_after == 0.0 {
                            saw_reconcile_100_2_zero = true;
                        }
                        if u.side == Side::Sell && u.price == 100.6 {
                            saw_stale_100_6 = true;
                        }
                    }
                }
                MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(u)) => {
                    if u.side == Side::Buy && u.price == 100.2 && u.qty_after == 1.5 {
                        saw_bbo_100_2 = true;
                    }
                    if u.side == Side::Buy && u.price == 100.2 && u.qty_after == 0.0 {
                        saw_reconcile_100_2_zero = true;
                    }
                    if u.side == Side::Sell && u.price == 100.6 {
                        saw_stale_100_6 = true;
                    }
                }
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    assert_eq!(t.side, Side::Buy);
                    assert_eq!(t.price, 100.5);
                    assert_eq!(t.size, 0.5);
                    saw_trade = true;
                }
                _ => {}
            }
        }
    }

    assert!(snapshot_count >= 2, "expected initial + periodic snapshot, got {snapshot_count}");
    assert!(saw_bbo_100_2, "expected BBO overlay at 100.2");
    assert!(saw_reconcile_100_2_zero, "expected 100.2 reconciled to 0.0 when L2 caught up");
    assert!(!saw_stale_100_6, "stale BBO at 100.6 should have been dropped");
    assert!(saw_trade, "expected trade print");
}

#[tokio::test]
async fn okx_swap_applies_contract_multiplier_on_replay() {
    let tmp = TempDir::new("okx");
    let datasets_root = tmp.0.join("datasets");
    let market_data_root = tmp.0.join("market_data");

    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns = day_start_us * 1_000;
    let write_end_ns = (day_start_us + 20_000_000) * 1_000;

    // OKX.BTCUSDTP has quantity_multiplier = 0.01 in instrument-metadata.json.
    // 100 contracts in Tardis CSV -> 1.0 BTC on replay.
    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         okex-swap,BTC-USDT-SWAP,{t0},{t0},true,bid,60000.0,100.0\n\
         okex-swap,BTC-USDT-SWAP,{t0},{t0},true,ask,60001.0,250.0\n",
        t0 = day_start_us + 1_000_000,
    );
    let trades_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,id,side,price,amount\n\
         okex-swap,BTC-USDT-SWAP,{t2},{t2},99,sell,60000.0,50.0\n",
        t2 = day_start_us + 2_000_000,
    );

    write_gz(
        &datasets_root.join("okex-swap/incremental_book_L2/2026/12/01/BTC-USDT-SWAP.csv.gz"),
        &l2_csv,
    );
    write_gz(
        &datasets_root.join("okex-swap/trades/2026/12/01/BTC-USDT-SWAP.csv.gz"),
        &trades_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "OKX.BTCUSDTP".to_owned(),
        tardis_exchange: TardisExchange::OkexSwap,
        tardis_symbol: "BTC-USDT-SWAP".to_owned(),
        kind: MarketKind::Perp,
        base: Some("BTC".to_owned()),
        quote: Some("USDT".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        market_data_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        true,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
    let instrument = InstrumentId::new("OKX.BTCUSDTP");
    let packets = reader
        .load_packets(&instrument, write_start_ns as u64, write_end_ns as u64)
        .unwrap();

    let mut checked_snap = false;
    let mut checked_trade = false;
    for packet in &packets {
        for update in packet.updates() {
            match &update.payload {
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                    assert!((snap.bids[0].quantity() - 1.0).abs() < 1e-9);
                    assert!((snap.asks[0].quantity() - 2.5).abs() < 1e-9);
                    checked_snap = true;
                }
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    assert!((t.size - 0.5).abs() < 1e-9);
                    checked_trade = true;
                }
                _ => {}
            }
        }
    }
    assert!(checked_snap && checked_trade);
}

#[tokio::test]
async fn gate_and_kucoin_futures_apply_contract_multipliers_and_upbit_replays() {
    let cases = [
        (
            "gate",
            TardisExchange::GateIoFutures,
            "BTC_USDT",
            "GATE.BTCUSDTP",
            MarketKind::Perp,
            // GATE.BTCUSDTP has quantity_multiplier = 0.0001 -> 10_000 contracts = 1.0 BTC.
            10_000.0_f64,
            1.0_f64,
        ),
        (
            "kucoin",
            TardisExchange::KucoinFutures,
            "XBTUSDTM",
            "KUCOIN.BTCUSDTP",
            MarketKind::Perp,
            // KUCOIN.BTCUSDTP has quantity_multiplier = 0.001 -> 1_000 contracts = 1.0 BTC.
            1_000.0_f64,
            1.0_f64,
        ),
        (
            "upbit",
            TardisExchange::Upbit,
            "KRW-BTC",
            "UPBIT.BTCKRW",
            MarketKind::Spot,
            // Spot venue: no multiplier, quantity passes through 1:1.
            0.25_f64,
            0.25_f64,
        ),
    ];

    for (tag, exchange, tardis_symbol, instrument_str, kind, raw_qty, expected_qty) in cases {
        let tmp = TempDir::new(tag);
        let datasets_root = tmp.0.join("datasets");
        let market_data_root = tmp.0.join("market_data");

        let day_start_us: i64 = 1_796_083_200_000_000;
        let write_start_ns = day_start_us * 1_000;
        let write_end_ns = (day_start_us + 20_000_000) * 1_000;
        let ex_str = exchange.as_str();

        let l2_csv = format!(
            "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
             {ex_str},{tardis_symbol},{t0},{t0},true,bid,60000.0,{raw_qty}\n\
             {ex_str},{tardis_symbol},{t0},{t0},true,ask,60001.0,{raw_qty}\n",
            t0 = day_start_us + 1_000_000,
        );
        let trades_csv = format!(
            "exchange,symbol,timestamp,local_timestamp,id,side,price,amount\n\
             {ex_str},{tardis_symbol},{t2},{t2},1,buy,60001.0,{raw_qty}\n",
            t2 = day_start_us + 2_000_000,
        );

        write_gz(
            &datasets_root.join(format!(
                "{ex_str}/incremental_book_L2/2026/12/01/{tardis_symbol}.csv.gz"
            )),
            &l2_csv,
        );
        write_gz(
            &datasets_root.join(format!(
                "{ex_str}/trades/2026/12/01/{tardis_symbol}.csv.gz"
            )),
            &trades_csv,
        );

        let def = MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: instrument_str.to_owned(),
            tardis_exchange: exchange,
            tardis_symbol: tardis_symbol.to_owned(),
            kind,
            base: None,
            quote: None,
        };
        let config = BackfillConfig::for_definition(
            market_data_root.join("tardis"),
            format!("file://{}", datasets_root.display()),
            write_start_ns,
            write_end_ns,
            Some(Duration::from_secs(900)),
            def,
            true,
            false,
        )
        .unwrap();
        run_backfill(config).await.unwrap();

        let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
        let instrument = InstrumentId::new(instrument_str);
        let packets = reader
            .load_packets(&instrument, write_start_ns as u64, write_end_ns as u64)
            .unwrap();

        let mut checked_snap = false;
        let mut checked_trade = false;
        for packet in &packets {
            for update in packet.updates() {
                match &update.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                        assert!(
                            (snap.bids[0].quantity() - expected_qty).abs() < 1e-9,
                            "{instrument_str}: expected bid qty {expected_qty}, got {}",
                            snap.bids[0].quantity()
                        );
                        checked_snap = true;
                    }
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        assert!(
                            (t.size - expected_qty).abs() < 1e-9,
                            "{instrument_str}: expected trade size {expected_qty}, got {}",
                            t.size
                        );
                        checked_trade = true;
                    }
                    _ => {}
                }
            }
        }
        assert!(checked_snap && checked_trade, "{instrument_str}: missing snap or trade");
    }
}

#[tokio::test]
async fn tier_b_fallback_splices_missing_segments_and_tracks_provenance() {
    use crate::replay::{
        HistoricalReplayRun, ReplaySourceKind, ReplaySourceSpan, allows_tardis_fallback,
    };

    // 1. Verify Tokyo-native allow-list (including Upbit, excluding US/EU venues).
    for ok in [
        "BINANCE.BTCUSDT",
        "BITGET.BTCUSDTP",
        "BYBIT.BTCUSDTP",
        "GATE.BTCUSDTP",
        "HYPERLIQUID.BTCUSDCP",
        "LIGHTER.BTCUSDCP",
        "OKX.BTCUSDTP",
        "UPBIT.BTCKRW",
    ] {
        assert!(allows_tardis_fallback(&InstrumentId::new(ok)), "{ok} should be allowed");
    }
    for blocked in [
        "COINBASE.BTCUSD",
        "KRAKEN.BTCUSD",
        "POLYMARKET.SOME_TOKEN",
        "CDC.BTCUSDT",
        "KUCOIN.BTCUSDTP",
        "KURU2.MONUSDC",
    ] {
        assert!(
            !allows_tardis_fallback(&InstrumentId::new(blocked)),
            "{blocked} should not be allowed"
        );
    }

    // 2. Build a trds archive for OKX.BTCUSDTP covering [t0, t0 + 180s), while
    //    the primary tok archive has NO segments at all (missing capture).
    let tmp = TempDir::new("fallback-missing-primary");
    let datasets_root = tmp.0.join("datasets");
    let primary_root = tmp.0.join("tok");
    let fallback_root = tmp.0.join("trds");
    fs::create_dir_all(&primary_root).unwrap();

    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns = day_start_us * 1_000;
    let write_end_ns = (day_start_us + 180_000_000) * 1_000;

    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         okex-swap,BTC-USDT-SWAP,{t0},{t0},true,bid,60000.0,100.0\n\
         okex-swap,BTC-USDT-SWAP,{t0},{t0},true,ask,60001.0,200.0\n\
         okex-swap,BTC-USDT-SWAP,{t90},{t90},false,bid,60000.0,150.0\n",
        t0 = day_start_us + 1_000_000,
        t90 = day_start_us + 90_000_000,
    );
    write_gz(
        &datasets_root.join("okex-swap/incremental_book_L2/2026/12/01/BTC-USDT-SWAP.csv.gz"),
        &l2_csv,
    );
    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "OKX.BTCUSDTP".to_owned(),
        tardis_exchange: TardisExchange::OkexSwap,
        tardis_symbol: "BTC-USDT-SWAP".to_owned(),
        kind: MarketKind::Perp,
        base: Some("BTC".to_owned()),
        quote: Some("USDT".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        fallback_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        false,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let instrument = InstrumentId::new("OKX.BTCUSDTP");
    let reader = HistoricalMarketDataReader::new(Some(primary_root.clone()))
        .unwrap()
        .with_fallback_market_data_root(Some(fallback_root.clone()));
    let run = HistoricalReplayRun::new(
        reader,
        [instrument.clone()],
        write_start_ns as u64,
        write_end_ns as u64,
    )
    .unwrap();

    let mut stream = run
        .load_continuous_packet_stream(60 * 1_000_000_000)
        .unwrap();
    let packets: Vec<_> = stream.by_ref().collect();
    stream.take_error().unwrap();
    assert!(!packets.is_empty(), "expected packets loaded from trds fallback");

    // Verify contract multiplier (0.01) was applied on fallback packets.
    let mut saw_scaled_snap = false;
    for packet in &packets {
        for update in packet.updates() {
            if let MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) =
                &update.payload
                && !snap.bids.is_empty()
                && (snap.bids[0].quantity() - 1.0).abs() < 1e-9
            {
                saw_scaled_snap = true;
            }
        }
    }
    assert!(saw_scaled_snap, "expected scaled 1.0 BTC snapshot from OKX trds fallback");

    // Verify provenance coalesced all 3x 60s chunks into a single TardisFallback span.
    let prov = run.provenance();
    assert_eq!(
        prov.get(&instrument),
        Some(&vec![ReplaySourceSpan {
            source: ReplaySourceKind::TardisFallback,
            colo: Some("trds".to_owned()),
            recording_colo: Some("tok".to_owned()),
            start_ns: write_start_ns as u64,
            end_ns: write_end_ns as u64,
            shift_ns: 0,
        }])
    );

    // 3. Verify archive-only missing-data error prints actionable backfill instructions.
    let missing_reader = HistoricalMarketDataReader::new(Some(primary_root))
        .unwrap()
        .with_fallback_market_data_root(Some(fallback_root));
    let err = missing_reader
        .load_packets(
            &InstrumentId::new("BINANCE.BTCUSDT"),
            write_start_ns as u64,
            write_end_ns as u64,
        )
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("scripts/market_data/backfill.py run") && msg.contains("--exchange tardis"),
        "expected backfill command in error, got: {msg}"
    );
}

#[tokio::test]
async fn cross_colo_tardis_fallback_shifts_coinbase_receive_timestamps_for_tok() {
    use crate::replay::{
        HistoricalReplayRun, ReplaySourceKind, ReplaySourceSpan, get_latency_between_ms,
        get_latency_between_ns, get_tardis_colo_for_exchange, tardis_shift_ns_for_instrument,
    };

    assert_eq!(get_tardis_colo_for_exchange("coinbase"), Some("nova"));
    assert_eq!(get_tardis_colo_for_exchange("COINBASE"), Some("nova"));
    assert_eq!(get_tardis_colo_for_exchange("kraken"), Some("lon"));
    assert_eq!(get_tardis_colo_for_exchange("binance-futures"), Some("tok"));
    assert_eq!(get_tardis_colo_for_exchange("upbit"), Some("tok"));
    assert_eq!(get_tardis_colo_for_exchange("unknown-ex"), None);

    assert_eq!(get_latency_between_ms("tok", "nova"), Some(106));
    assert_eq!(get_latency_between_ms("nova", "tok"), Some(106));
    assert_eq!(get_latency_between_ms("tok", "lon"), Some(112));
    assert_eq!(get_latency_between_ms("tok", "tok"), Some(0));
    assert_eq!(get_latency_between_ms("tok", "mars"), None);

    let instrument = InstrumentId::new("COINBASE.BTCUSD");
    let expected_shift_ns = get_latency_between_ns("nova", "tok").unwrap();
    assert_eq!(
        tardis_shift_ns_for_instrument(&instrument, "tok"),
        Some(expected_shift_ns)
    );

    let tmp = TempDir::new("fallback-coinbase-shift");
    let datasets_root = tmp.0.join("datasets");
    let primary_root = tmp.0.join("tok");
    let fallback_root = tmp.0.join("trds");
    fs::create_dir_all(&primary_root).unwrap();

    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns = day_start_us * 1_000;
    let write_end_ns = (day_start_us + 60_000_000) * 1_000;
    let trade_venue_us = day_start_us + 5_000_000;
    let trade_local_us = day_start_us + 5_040_000; // 40ms from venue in nova

    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         coinbase,BTC-USD,{t0},{t0},true,bid,60000.0,1.0\n\
         coinbase,BTC-USD,{t0},{t0},true,ask,60001.0,2.0\n",
        t0 = day_start_us + 1_000_000,
    );
    let trades_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,id,side,price,amount\n\
         coinbase,BTC-USD,{trade_venue_us},{trade_local_us},7,buy,60001.0,0.25\n",
    );
    write_gz(
        &datasets_root.join("coinbase/incremental_book_L2/2026/12/01/BTC-USD.csv.gz"),
        &l2_csv,
    );
    write_gz(
        &datasets_root.join("coinbase/trades/2026/12/01/BTC-USD.csv.gz"),
        &trades_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "COINBASE.BTCUSD".to_owned(),
        tardis_exchange: TardisExchange::Coinbase,
        tardis_symbol: "BTC-USD".to_owned(),
        kind: MarketKind::Spot,
        base: Some("BTC".to_owned()),
        quote: Some("USD".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        fallback_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        true,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(primary_root))
        .unwrap()
        .with_fallback_market_data_root(Some(fallback_root))
        .with_target_colo(Some("tok".to_owned()));
    let run = HistoricalReplayRun::new(
        reader,
        [instrument.clone()],
        (write_start_ns + expected_shift_ns) as u64,
        (write_end_ns + expected_shift_ns) as u64,
    )
    .unwrap();

    let packets = run.load_packet_stream().unwrap().collect::<Vec<_>>();
    let mut found_shifted_trade = false;
    for packet in &packets {
        for update in packet.updates() {
            if let MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(_)) =
                &update.payload
            {
                // Receive timestamp shifted by +106ms; venue_timestamp_ns untouched!
                assert_eq!(
                    update.timestamp(),
                    (trade_local_us * 1_000 + expected_shift_ns) as u64
                );
                assert_eq!(
                    update.header.venue_timestamp_ns,
                    Some((trade_venue_us * 1_000) as u64)
                );
                found_shifted_trade = true;
            }
        }
    }
    assert!(found_shifted_trade, "expected shifted Coinbase trade");

    assert_eq!(
        run.provenance().get(&instrument),
        Some(&vec![ReplaySourceSpan {
            source: ReplaySourceKind::TardisFallback,
            colo: Some("trds".to_owned()),
            recording_colo: Some("nova".to_owned()),
            start_ns: (write_start_ns + expected_shift_ns) as u64,
            end_ns: (write_end_ns + expected_shift_ns) as u64,
            shift_ns: expected_shift_ns,
        }])
    );
}

#[tokio::test]
async fn mid_day_seed_snapshot_does_not_leak_future_delta() {
    let tmp = TempDir::new("midday-no-lookahead");
    let datasets_root = tmp.0.join("datasets");
    let market_data_root = tmp.0.join("market_data");

    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns = (day_start_us + 10_000_000) * 1_000;
    let write_end_ns = (day_start_us + 30_000_000) * 1_000;

    // Pre-window bid is 100.0 @ 5.0; future delta at t+15s changes bid to 100.0 @ 9.0.
    // The seed snapshot at write_start_ns MUST still show 5.0, not 9.0.
    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         binance,BTCUSDT,{t0},{t0},true,bid,100.0,5.0\n\
         binance,BTCUSDT,{t0},{t0},true,ask,101.0,4.0\n\
         binance,BTCUSDT,{t15},{t15},false,bid,100.0,9.0\n",
        t0 = day_start_us + 1_000_000,
        t15 = day_start_us + 15_000_000,
    );
    write_gz(
        &datasets_root.join("binance/incremental_book_L2/2026/12/01/BTCUSDT.csv.gz"),
        &l2_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "BINANCE.BTCUSDT".to_owned(),
        tardis_exchange: TardisExchange::Binance,
        tardis_symbol: "BTCUSDT".to_owned(),
        kind: MarketKind::Spot,
        base: Some("BTC".to_owned()),
        quote: Some("USDT".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        market_data_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        false,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::new("BINANCE.BTCUSDT"),
            write_start_ns as u64,
            write_end_ns as u64,
        )
        .unwrap();

    let first_snap = packets
        .iter()
        .flat_map(|p| p.updates())
        .find_map(|u| match &u.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => Some((u, s)),
            _ => None,
        })
        .expect("expected initial seed snapshot");
    assert_eq!(first_snap.0.timestamp(), write_start_ns as u64);
    assert!(
        first_snap.0.header.venue_timestamp_ns.unwrap() <= write_start_ns as u64,
        "seed snapshot venue_timestamp_ns leaked future timestamp"
    );
    assert_eq!(
        first_snap.1.bids[0].quantity(),
        5.0,
        "seed snapshot leaked future delta qty 9.0"
    );
}

#[tokio::test]
async fn primary_to_tardis_to_primary_splice_preserves_monotonicity_book_and_provenance() {
    use crate::level_events::{Level, LevelPayload};
    use crate::recorder_common::AvroCodecChoice;
    use crate::replay::{HistoricalReplayRun, ReplaySourceKind, ReplaySourceSpan};
    use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
    use apache_avro::{Schema, types::Value};

    let tmp = TempDir::new("splice-p-t-p");
    let datasets_root = tmp.0.join("datasets");
    let primary_root = tmp.0.join("tok");
    let fallback_root = tmp.0.join("trds");

    // 2026-12-01 00:00:00 UTC -> 3-minute window:
    //   [0s, 60s):    Primary (Upbit native Avro)
    //   [60s, 120s):  Missing in primary -> TardisFallback (trds)
    //   [120s, 180s): Primary (Upbit native Avro)
    let day_start_us: i64 = 1_796_083_200_000_000;
    let t0 = day_start_us * 1_000;
    let t60 = (day_start_us + 60_000_000) * 1_000;
    let t120 = (day_start_us + 120_000_000) * 1_000;
    let t180 = (day_start_us + 180_000_000) * 1_000;

    // Write two primary Upbit segments: [t0, t60) and [t120, t180).
    let schema: &'static Schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/upbit_market_event.avsc")).unwrap(),
    ));
    let upbit_def = serde_json::json!({
        "schema_version": 1,
        "instrument": "UPBIT.BTCKRW",
        "market": "KRW-BTC",
    })
    .to_string();
    let write_primary_seg = |seg_start: i64, seg_end: i64, bid_px: f64, ask_px: f64| {
        let mut writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec: AvroCodecChoice::Deflate.codec(),
            dataset_dir: primary_root.join("upbit").join("events"),
            market_dir: "KRW-BTC".to_owned(),
            recording_start_ns: seg_start,
            segment_duration: Some(Duration::from_secs(60)),
            metadata: vec![("market_definition".to_owned(), upbit_def.clone())],
            label: "upbit-test",
        });
        for offset_s in [1_i64, 59_i64] {
            let ts = seg_start + offset_s * 1_000_000_000;
            let payload: LevelPayload<()> = LevelPayload::Snapshot {
                bids: vec![Level {
                    price: bid_px,
                    size: 2.0,
                }],
                asks: vec![Level {
                    price: ask_px,
                    size: 3.0,
                }],
            };
            let record = Value::Record(vec![
                ("eventType".to_owned(), payload.event_type()),
                ("sequenceNumber".to_owned(), Value::Long(offset_s)),
                ("sourceSequence".to_owned(), Value::Union(0, Box::new(Value::Null))),
                (
                    "eventTimestampNs".to_owned(),
                    Value::Union(1, Box::new(Value::Long(ts))),
                ),
                ("timestampNs".to_owned(), Value::Long(ts)),
                ("receivedTimestampNs".to_owned(), Value::Long(ts)),
                ("market".to_owned(), Value::String("KRW-BTC".to_owned())),
                ("symbol".to_owned(), Value::String("UPBIT.BTCKRW".to_owned())),
                ("payload".to_owned(), payload.to_avro()),
            ]);
            writer.append(ts, record).unwrap();
        }
        writer.close_at(seg_end).unwrap();
    };
    write_primary_seg(t0, t60, 100.0, 101.0);
    write_primary_seg(t120, t180, 104.0, 105.0);

    // Write Tardis archive covering full [t0, t180) with distinct price 102/103 during [t60, t120).
    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         upbit,KRW-BTC,{s0},{s0},true,bid,102.0,5.0\n\
         upbit,KRW-BTC,{s0},{s0},true,ask,103.0,6.0\n\
         upbit,KRW-BTC,{s75},{s75},false,bid,102.5,4.0\n",
        s0 = day_start_us + 1_000_000,
        s75 = day_start_us + 75_000_000,
    );
    write_gz(
        &datasets_root.join("upbit/incremental_book_L2/2026/12/01/KRW-BTC.csv.gz"),
        &l2_csv,
    );
    let tardis_def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "UPBIT.BTCKRW".to_owned(),
        tardis_exchange: TardisExchange::Upbit,
        tardis_symbol: "KRW-BTC".to_owned(),
        kind: MarketKind::Spot,
        base: Some("BTC".to_owned()),
        quote: Some("KRW".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        fallback_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        t0,
        t180,
        Some(Duration::from_secs(900)),
        tardis_def,
        false,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let instrument = InstrumentId::new("UPBIT.BTCKRW");
    let reader = HistoricalMarketDataReader::new(Some(primary_root))
        .unwrap()
        .with_fallback_market_data_root(Some(fallback_root))
        .with_target_colo(Some("tok".to_owned()));

    // Test continuous chunked replay WITH require_end_coverage (exercises upfront probe!).
    let run = HistoricalReplayRun::new(reader, [instrument.clone()], t0 as u64, t180 as u64)
        .unwrap()
        .with_end_coverage_required();
    let mut stream = run
        .load_continuous_packet_stream(60 * 1_000_000_000)
        .unwrap();
    let packets: Vec<_> = stream.by_ref().collect();
    stream.take_error().unwrap();

    // 1) Timestamps must be strictly non-decreasing across both transitions.
    for pair in packets.windows(2) {
        assert!(
            pair[0].timestamp() <= pair[1].timestamp(),
            "non-monotonic timestamps across splice: {} > {}",
            pair[0].timestamp(),
            pair[1].timestamp()
        );
    }

    // 2) Boundary snapshot at t60 (entering TardisFallback) must be seeded with 102.0 (not empty).
    let mut saw_t60_seeded = false;
    let mut saw_t120_primary = false;
    for packet in &packets {
        for update in packet.updates() {
            if let MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) =
                &update.payload
            {
                assert!(
                    !snap.bids.is_empty() && !snap.asks.is_empty(),
                    "unexpected empty-book snapshot flash at ts={}",
                    packet.timestamp()
                );
                if packet.timestamp() == t60 as u64 {
                    assert_eq!(snap.bids[0].price, 102.0);
                    saw_t60_seeded = true;
                }
                if packet.timestamp() >= t120 as u64 && snap.bids[0].price == 104.0 {
                    saw_t120_primary = true;
                }
            }
        }
    }
    assert!(saw_t60_seeded, "expected seeded boundary snapshot at t60");
    assert!(saw_t120_primary, "expected resumed primary snapshot at >= t120");

    // 3) Provenance must contain all 3 spans in order (upfront probe must not swallow chunks).
    assert_eq!(
        run.provenance().get(&instrument),
        Some(&vec![
            ReplaySourceSpan {
                source: ReplaySourceKind::Primary,
                colo: Some("tok".to_owned()),
                recording_colo: Some("tok".to_owned()),
                start_ns: t0 as u64,
                end_ns: t60 as u64,
                shift_ns: 0,
            },
            ReplaySourceSpan {
                source: ReplaySourceKind::TardisFallback,
                colo: Some("trds".to_owned()),
                recording_colo: Some("tok".to_owned()),
                start_ns: t60 as u64,
                end_ns: t120 as u64,
                shift_ns: 0,
            },
            ReplaySourceSpan {
                source: ReplaySourceKind::Primary,
                colo: Some("tok".to_owned()),
                recording_colo: Some("tok".to_owned()),
                start_ns: t120 as u64,
                end_ns: t180 as u64,
                shift_ns: 0,
            },
        ])
    );
}

/// The recorded BYBIT.MONUSDTP segments end at 15:14:58.644 and start again at
/// 15:15:00. Replay windows that meet at 15:15:00 each see part of that gap.
#[test]
fn rotation_gap_at_a_window_edge_needs_no_fallback() {
    use crate::replay::HistoricalReplayRun;

    const SECOND: u64 = 1_000_000_000;
    const ROTATION: u64 = 1_782_659_700 * SECOND;
    let no_fallback = TempDir::new("rotation-gap");
    let replay = |end_ns| {
        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let reader = HistoricalMarketDataReader::new(Some(fixtures))?
            .with_fallback_market_data_root(Some(no_fallback.0.clone()))
            .with_target_colo(Some("tok".to_owned()));
        let instrument = InstrumentId::new("BYBIT.MONUSDTP");
        let run = HistoricalReplayRun::new(reader, [instrument], ROTATION - 60 * SECOND, end_ns)?
            .with_end_coverage_required();
        let mut stream = run.load_continuous_packet_stream(60 * SECOND)?;
        let packets = stream.by_ref().count();
        stream.take_error().map(|()| packets)
    };
    assert!(replay(ROTATION + 60 * SECOND).unwrap() > 0);
    assert!(replay(ROTATION).unwrap() > 0);
    // Nothing recorded reaches this end, so it is still a gap to fill.
    let error = replay(ROTATION - SECOND).unwrap_err();
    assert!(format!("{error:#}").contains("no primary or Tardis fallback archive covers"));
}

#[tokio::test]
async fn mid_day_seed_snapshot_precedes_future_full_snapshot() {
    let tmp = TempDir::new("mid-day-full-snap");
    let datasets_root = tmp.0.join("datasets");
    let market_data_root = tmp.0.join("market_data");

    // 2026-12-01 00:00:00 UTC.
    // Pre-window snapshot at +1s (bid=100.0), write window [10s, 30s),
    // first in-window L2 batch is a FULL snapshot (is_snapshot=true) at +15s (bid=200.0).
    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns: i64 = (day_start_us + 10_000_000) * 1_000;
    let write_end_ns: i64 = (day_start_us + 30_000_000) * 1_000;

    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         binance,BTCUSDT,{t0},{t0},true,bid,100.0,5.0\n\
         binance,BTCUSDT,{t0},{t0},true,ask,101.0,4.0\n\
         binance,BTCUSDT,{t15},{t15},true,bid,200.0,8.0\n\
         binance,BTCUSDT,{t15},{t15},true,ask,201.0,7.0\n",
        t0 = day_start_us + 1_000_000,
        t15 = day_start_us + 15_000_000,
    );
    write_gz(
        &datasets_root.join("binance/incremental_book_L2/2026/12/01/BTCUSDT.csv.gz"),
        &l2_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "BINANCE.BTCUSDT".to_owned(),
        tardis_exchange: TardisExchange::Binance,
        tardis_symbol: "BTCUSDT".to_owned(),
        kind: MarketKind::Spot,
        base: Some("BTC".to_owned()),
        quote: Some("USDT".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        market_data_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(900)),
        def,
        false,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::new("BINANCE.BTCUSDT"),
            write_start_ns as u64,
            write_end_ns as u64,
        )
        .unwrap();

    let snaps: Vec<_> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                Some((u.timestamp(), s.bids[0].price))
            }
            _ => None,
        })
        .collect();
    assert!(
        snaps.len() >= 2,
        "expected seed snapshot at write_start_ns and full snapshot at +15s, got {snaps:?}"
    );
    assert_eq!(snaps[0], (write_start_ns as u64, 100.0));
    assert_eq!(snaps[1], (((day_start_us + 15_000_000) * 1_000) as u64, 200.0));
}

#[tokio::test]
async fn flush_trailing_snapshots_opens_final_partial_segment() {
    let tmp = TempDir::new("trailing-partial-seg");
    let datasets_root = tmp.0.join("datasets");
    let market_data_root = tmp.0.join("market_data");

    // 60s segments, write window [0s, 70s), last event at +20s so next_snapshot_ns = 80s >= 70s.
    // flush_trailing_snapshots must still open the [60s, 70s) trailing partial segment.
    let day_start_us: i64 = 1_796_083_200_000_000;
    let write_start_ns: i64 = day_start_us * 1_000;
    let write_end_ns: i64 = (day_start_us + 70_000_000) * 1_000;

    let l2_csv = format!(
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount\n\
         binance,BTCUSDT,{t20},{t20},true,bid,100.0,5.0\n\
         binance,BTCUSDT,{t20},{t20},true,ask,101.0,4.0\n",
        t20 = day_start_us + 20_000_000,
    );
    write_gz(
        &datasets_root.join("binance/incremental_book_L2/2026/12/01/BTCUSDT.csv.gz"),
        &l2_csv,
    );

    let def = MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: "BINANCE.BTCUSDT".to_owned(),
        tardis_exchange: TardisExchange::Binance,
        tardis_symbol: "BTCUSDT".to_owned(),
        kind: MarketKind::Spot,
        base: Some("BTC".to_owned()),
        quote: Some("USDT".to_owned()),
    };
    let config = BackfillConfig::for_definition(
        market_data_root.join("tardis"),
        format!("file://{}", datasets_root.display()),
        write_start_ns,
        write_end_ns,
        Some(Duration::from_secs(60)),
        def,
        false,
        false,
    )
    .unwrap();
    run_backfill(config).await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(market_data_root)).unwrap();
    let instrument = InstrumentId::new("BINANCE.BTCUSDT");
    let run = crate::replay::HistoricalReplayRun::new(
        reader,
        [instrument],
        write_start_ns as u64,
        write_end_ns as u64,
    )
    .unwrap()
    .with_end_coverage_required();
    let mut stream = run
        .load_continuous_packet_stream(30_000_000_000)
        .expect("trailing partial segment must satisfy end coverage");
    let packets: Vec<_> = stream.by_ref().collect();
    stream.take_error().unwrap();
    let t60 = ((day_start_us + 60_000_000) * 1_000) as u64;
    assert!(
        packets.iter().any(|p| p.timestamp() == t60),
        "expected trailing segment snapshot at t60"
    );
}

#[test]
fn backfill_command_covers_a_gap_within_one_second() {
    let gap_start = 1_782_659_698_250_000_000;
    let message = missing_tardis_fallback_message(
        &InstrumentId::from("BYBIT.MONUSDTP"),
        gap_start,
        gap_start + 500_000_000,
        Path::new("/data/trds"),
    );
    assert!(
        message.contains("--start 2026-06-28T15:14:58.250Z "),
        "{message}"
    );
    assert!(
        message.contains("--end 2026-06-28T15:14:58.750Z "),
        "{message}"
    );
}
