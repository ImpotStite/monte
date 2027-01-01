use super::*;
use crate::recorder_common::{AvroCodecChoice, now_timestamp_ns};
use crate::replay::HistoricalMarketDataReader;
use crate::sequenced_obu::{CategoryApp, MarketConfig, ObuConfig};
use apache_avro::{Reader, Schema, types::Value};
use futures_util::{SinkExt, StreamExt, future::try_join_all};
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataUpdate, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
use monte_venues::kucoin::{Category, MarketDefinition};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "monte-kucoin-test-{name}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn find_avro_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

fn test_market(
    category: Category,
    pair: &str,
    instrument_symbol: &str,
    contract_value: Option<&str>,
) -> MarketConfig {
    let instrument = format!("KUCOIN.{instrument_symbol}");
    let def = MarketDefinition {
        schema_version: 1,
        instrument: instrument.clone(),
        category,
        symbol: pair.to_string(),
        base: if pair == "XBTUSDTM" {
            "BTC".to_string()
        } else {
            pair.split('-').next().unwrap_or(pair).to_string()
        },
        quote: "USDT".to_string(),
        tick_size: "0.1".to_string(),
        qty_step: if category == Category::Perp {
            "1".to_string()
        } else {
            "0.00000001".to_string()
        },
        contract_value: contract_value.map(str::to_string),
        min_size: Some("1".to_string()),
        min_notional: None,
    };
    MarketConfig {
        category: category.as_str(),
        pair: pair.to_string(),
        instrument_symbol: instrument_symbol.to_string(),
        instrument,
        definition_json: serde_json::to_string(&def).unwrap(),
    }
}

fn test_schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/kucoin_market_event.avsc")).unwrap(),
    ))
}

#[tokio::test]
async fn records_spot_and_perp_binary_frames_and_replays_with_scaling() {
    let _env = crate::test_env::recorder_env();
    let root = temp_dir("spot-and-perp");
    let data_dir = root.join("kucoin");
    let now_ns = now_timestamp_ns().unwrap();

    // Fake Spot WS server (sends UTF-8 JSON inside binary frames like KuCoin UTA)
    let spot_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let spot_url = format!("ws://{}", spot_listener.local_addr().unwrap());
    let spot_server = tokio::spawn(async move {
        let (stream, _) = spot_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Binary(
            br#"{"sessionId":"s1","message":"welcome","pingInterval":18000}"#
                .to_vec()
                .into(),
        ))
        .await
        .unwrap();
        // Expect 2 subscribe frames (obu + trade)
        let sub1 = ws.next().await.unwrap().unwrap();
        let sub2 = ws.next().await.unwrap().unwrap();
        assert!(sub1.to_text().unwrap().contains("\"obu\""));
        assert!(sub2.to_text().unwrap().contains("\"trade\""));
        ws.send(Message::Binary(
            br#"{"id":"1","result":true}"#.to_vec().into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Binary(
            br#"{"id":"2","result":true}"#.to_vec().into(),
        ))
        .await
        .unwrap();

        let snap = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": now_ns + 5_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 1_000_000,
                "O": 100,
                "C": 100,
                "b": [["50000.0", "2.0"]],
                "a": [["50001.0", "1.5"]]
            }
        });
        ws.send(Message::Binary(snap.to_string().into_bytes().into()))
            .await
            .unwrap();

        let delta = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "delta",
            "P": now_ns + 15_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 11_000_000,
                "O": 101,
                "C": 102,
                "b": [["50000.5", "0.5"]],
                "a": [["50001.0", "1.0"]]
            }
        });
        ws.send(Message::Binary(delta.to_string().into_bytes().into()))
            .await
            .unwrap();

        let trade = json!({
            "T": "trade.SPOT",
            "P": now_ns + 25_000_000,
            "d": {
                "s": "BTC-USDT",
                "S": "buy",
                "p": "50001.0",
                "q": "0.25",
                "E": 9001,
                "ti": "9001",
                "M": now_ns + 21_000_000
            }
        });
        ws.send(Message::Binary(trade.to_string().into_bytes().into()))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(400)).await;
    });

    // Fake Perp WS server (XBTUSDTM -> KUCOIN.BTCUSDTP, unitSize=0.001)
    let perp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let perp_url = format!("ws://{}", perp_listener.local_addr().unwrap());
    let perp_server = tokio::spawn(async move {
        let (stream, _) = perp_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();

        let snap = json!({
            "T": "obu.FUTURES",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": now_ns + 5_000_000,
            "d": {
                "s": "XBTUSDTM",
                "M": now_ns + 1_000_000,
                "O": 500,
                "C": 500,
                "b": [["50000.0", "100"]],
                "a": [["50001.0", "200"]]
            }
        });
        ws.send(Message::Binary(snap.to_string().into_bytes().into()))
            .await
            .unwrap();

        let trade = json!({
            "T": "trade.FUTURES",
            "P": now_ns + 25_000_000,
            "d": {
                "s": "XBTUSDTM",
                "S": "sell",
                "p": "50000.0",
                "q": "50",
                "E": 88001,
                "ti": "88001",
                "rpi": false,
                "M": now_ns + 21_000_000
            }
        });
        ws.send(Message::Binary(trade.to_string().into_bytes().into()))
            .await
            .unwrap();

        // The same sell order also filled an RPI bid.
        let rpi_trade = json!({
            "T": "trade.FUTURES",
            "P": now_ns + 26_000_000,
            "d": {
                "s": "XBTUSDTM",
                "S": "sell",
                "p": "50000.5",
                "q": "10",
                "E": 88002,
                "ti": "88002",
                "rpi": true,
                "M": now_ns + 21_000_000
            }
        });
        ws.send(Message::Binary(rpi_trade.to_string().into_bytes().into()))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(400)).await;
    });

    let config = ObuConfig {
        data_dir: data_dir.clone(),
        spot_ws_url: spot_url,
        perp_ws_url: perp_url,
        obu_depth: config::DEFAULT_OBU_DEPTH.to_string(),
        fast_obu_depth: None,
        run_seconds: Some(Duration::from_millis(300)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category: None,
        markets: vec![
            test_market(Category::Spot, "BTC-USDT", "BTCUSDT", None),
            test_market(Category::Perp, "XBTUSDTM", "BTCUSDTP", Some("0.001")),
        ],
    };

    let apps = CategoryApp::<KucoinVenue>::from_config(config, test_schema()).unwrap();
    assert_eq!(apps.len(), 2);
    try_join_all(apps.into_iter().map(CategoryApp::run))
        .await
        .unwrap();
    spot_server.await.unwrap();
    perp_server.await.unwrap();

    // Verify Avro header carries market_definition and eventTimestampNs is preserved
    let spot_files = find_avro_files(&data_dir.join("spot"));
    assert_eq!(spot_files.len(), 1);
    let raw = crate::test_env::archived_rows(&spot_files[0]);
    assert_eq!(raw[0]["firstUpdateId"], 100);
    assert_eq!(raw[1]["firstUpdateId"], 101);
    assert!(raw[2]["firstUpdateId"].is_null());
    let reader = Reader::new(File::open(&spot_files[0]).unwrap()).unwrap();
    let header_def = std::str::from_utf8(
        reader
            .user_metadata()
            .get("market_definition")
            .expect("market_definition header"),
    )
    .unwrap();
    let parsed_def: MarketDefinition = serde_json::from_str(header_def).unwrap();
    assert_eq!(parsed_def.instrument, "KUCOIN.BTCUSDT");

    let rows: Vec<Value> = reader.map(|r| r.unwrap()).collect();
    assert_eq!(rows.len(), 3);
    let event_ts: Vec<Option<i64>> = rows
        .iter()
        .map(|row| match row {
            Value::Record(fields) => fields
                .iter()
                .find(|(name, _)| name == "eventTimestampNs")
                .map(|(_, val)| match val {
                    Value::Union(1, boxed) => match boxed.as_ref() {
                        Value::Long(ns) => Some(*ns),
                        other => panic!("unexpected eventTimestampNs union value: {other:?}"),
                    },
                    Value::Union(0, _) => None,
                    other => panic!("unexpected eventTimestampNs value: {other:?}"),
                })
                .expect("eventTimestampNs field"),
            other => panic!("expected Avro record, got {other:?}"),
        })
        .collect();
    assert_eq!(
        event_ts,
        vec![
            Some(now_ns + 5_000_000),
            Some(now_ns + 15_000_000),
            Some(now_ns + 25_000_000),
        ]
    );

    // The perp trade archives KuCoin's `rpi` flag in its payload.
    let perp_files = find_avro_files(&data_dir.join("perp"));
    assert_eq!(perp_files.len(), 1);
    let perp_trade_rpi: Vec<Value> = Reader::new(File::open(&perp_files[0]).unwrap())
        .unwrap()
        .map(|row| row.unwrap())
        .filter_map(|row| {
            let Value::Record(fields) = row else {
                panic!("expected Avro record");
            };
            let (_, Value::Union(_, payload)) =
                fields.into_iter().find(|(name, _)| name == "payload")?
            else {
                panic!("expected payload union");
            };
            let Value::Record(payload) = *payload else {
                panic!("expected payload record");
            };
            payload
                .into_iter()
                .find(|(name, _)| name == "rpi")
                .map(|(_, value)| value)
        })
        .collect();
    assert_eq!(
        perp_trade_rpi,
        [false, true].map(|rpi| Value::Union(1, Box::new(Value::Boolean(rpi))))
    );

    // Replay Spot and Perp through HistoricalMarketDataReader
    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let end_ns = now_timestamp_ns().unwrap() + 1_000_000_000;

    let spot_packets = reader
        .load_packets(
            &InstrumentId::from("KUCOIN.BTCUSDT"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    assert!(!spot_packets.is_empty());
    let spot_updates: Vec<&MarketDataUpdate> =
        spot_packets.iter().flat_map(|p| p.updates()).collect();
    assert!(
        spot_updates.len() >= 3,
        "expected snapshot, delta, and trade"
    );
    assert_eq!(
        spot_updates[0].header.venue_timestamp_ns,
        Some((now_ns + 1_000_000) as u64)
    );
    assert!(spot_updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap))
            if snap.bids.len() == 1
                && (snap.bids[0].price - 50000.0).abs() < 1e-9
                && (snap.bids[0].quantity() - 2.0).abs() < 1e-9
                && snap.asks.len() == 1
                && (snap.asks[0].price - 50001.0).abs() < 1e-9
                && (snap.asks[0].quantity() - 1.5).abs() < 1e-9
    )));
    assert!(spot_updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::MultiLevelBookUpdate(batch))
            if batch.updates.len() == 2
                && (batch.updates[0].price - 50000.5).abs() < 1e-9
                && (batch.updates[0].qty_after - 0.5).abs() < 1e-9
    )));
    assert!(spot_updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
            if t.side == Side::Buy
                && (t.size - 0.25).abs() < 1e-9
                && u.header.venue_timestamp_ns == Some((now_ns + 21_000_000) as u64)
    )));

    let perp_packets = reader
        .load_packets(
            &InstrumentId::from("KUCOIN.BTCUSDTP"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    assert!(!perp_packets.is_empty());
    let perp_updates: Vec<&MarketDataUpdate> =
        perp_packets.iter().flat_map(|p| p.updates()).collect();
    // 100 / 200 contracts * 0.001 BTC/contract = 0.1 / 0.2 BTC
    assert!(
        perp_updates.iter().any(|u| matches!(
            &u.payload,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap))
                if snap.bids.len() == 1
                    && (snap.bids[0].quantity() - 0.1).abs() < 1e-9
                    && snap.asks.len() == 1
                    && (snap.asks[0].quantity() - 0.2).abs() < 1e-9
                    && u.header.venue_timestamp_ns == Some((now_ns + 1_000_000) as u64)
        )),
        "expected scaled perp snapshot quantities 0.1 / 0.2, got {perp_updates:?}"
    );
    // 50 contracts * 0.001 BTC/contract = 0.05 BTC
    assert!(
        perp_updates.iter().any(|u| matches!(
            &u.payload,
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
                if t.side == Side::Sell
                    && (t.size - 0.05).abs() < 1e-9
                    && u.header.venue_timestamp_ns == Some((now_ns + 21_000_000) as u64)
        )),
        "expected scaled perp trade quantity 0.05, got {perp_updates:?}"
    );
    // 10 contracts * 0.001 BTC/contract = 0.01 BTC, flagged as off-book.
    assert!(
        perp_updates.iter().any(|u| matches!(
            &u.payload,
            MarketDataUpdatePayload::PublicTrade(trade @ PublicTradeUpdate::Rpi(t))
                if !trade.is_book_trade() && t.side == Side::Sell && (t.size - 0.01).abs() < 1e-9
        )),
        "expected an off-book RPI trade, got {perp_updates:?}"
    );
    crate::test_env::assert_one_aggressor_order(
        &InstrumentId::from("KUCOIN.BTCUSDTP"),
        &perp_packets,
        2,
    );

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn resubscribes_on_sequence_gap_and_exits_after_three_consecutive_gaps() {
    let _env = crate::test_env::recorder_env();
    let root = temp_dir("gap-resync");
    let data_dir = root.join("kucoin");
    let now_ns = now_timestamp_ns().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        // Initial subscribe (obu + trade)
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();

        for round in 0..3_i64 {
            let base = (round + 1) * 100;
            let snap = json!({
                "T": "obu.SPOT",
                "dp": "increment@10ms",
                "t": "snapshot",
                "P": now_ns + round * 10_000_000,
                "d": {
                    "s": "BTC-USDT",
                    "M": now_ns + round * 10_000_000,
                    "O": base,
                    "C": base,
                    "b": [["50000.0", "1.0"]],
                    "a": [["50001.0", "1.0"]]
                }
            });
            ws.send(Message::Text(snap.to_string().into()))
                .await
                .unwrap();

            // Gap: O = base + 5 > base + 1
            let gapped = json!({
                "T": "obu.SPOT",
                "dp": "increment@10ms",
                "t": "delta",
                "P": now_ns + round * 10_000_000 + 1_000_000,
                "d": {
                    "s": "BTC-USDT",
                    "M": now_ns + round * 10_000_000 + 1_000_000,
                    "O": base + 5,
                    "C": base + 5,
                    "b": [["50000.0", "2.0"]],
                    "a": []
                }
            });
            ws.send(Message::Text(gapped.to_string().into()))
                .await
                .unwrap();

            if round < 2 {
                // Recorder should send UNSUBSCRIBE then SUBSCRIBE on obu
                let unsub = ws.next().await.unwrap().unwrap();
                let resub = ws.next().await.unwrap().unwrap();
                assert!(unsub.to_text().unwrap().contains("\"UNSUBSCRIBE\""));
                assert!(resub.to_text().unwrap().contains("\"SUBSCRIBE\""));
            }
        }
    });

    let config = ObuConfig {
        data_dir,
        spot_ws_url: ws_url.clone(),
        perp_ws_url: ws_url,
        obu_depth: config::DEFAULT_OBU_DEPTH.to_string(),
        fast_obu_depth: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category: Some("spot"),
        markets: vec![test_market(Category::Spot, "BTC-USDT", "BTCUSDT", None)],
    };

    let mut apps = CategoryApp::<KucoinVenue>::from_config(config, test_schema()).unwrap();
    let err = apps.pop().unwrap().run().await.unwrap_err();
    assert!(
        err.to_string().contains("3 consecutive sequence gaps"),
        "unexpected error: {err:#}"
    );
    server.await.unwrap();

    // Verify that the first two gaps emitted empty-snapshot unseed markers
    // alongside the three venue snapshots (5 total rows).
    let spot_files = find_avro_files(&root.join("kucoin").join("spot"));
    assert_eq!(spot_files.len(), 1);
    let reader = Reader::new(File::open(&spot_files[0]).unwrap()).unwrap();
    let empty_snapshots = reader
        .map(|r| r.unwrap())
        .filter(|row| match row {
            Value::Record(fields) => fields.iter().any(|(name, val)| {
                name == "payload"
                    && matches!(
                        val,
                        Value::Union(0, boxed)
                            if matches!(
                                boxed.as_ref(),
                                Value::Record(p)
                                    if p.iter().any(|(k, v)| k == "bids" && matches!(v, Value::Array(a) if a.is_empty()))
                                    && p.iter().any(|(k, v)| k == "asks" && matches!(v, Value::Array(a) if a.is_empty()))
                            )
                    )
            }),
            _ => false,
        })
        .count();
    assert_eq!(
        empty_snapshots, 2,
        "expected 2 empty-snapshot unseed markers"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn exits_with_error_on_websocket_close_frame() {
    let _env = crate::test_env::recorder_env();
    let root = temp_dir("ws-close");
    let data_dir = root.join("kucoin");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        ws.send(Message::Close(None)).await.unwrap();
    });

    let config = ObuConfig {
        data_dir,
        spot_ws_url: ws_url.clone(),
        perp_ws_url: ws_url,
        obu_depth: config::DEFAULT_OBU_DEPTH.to_string(),
        fast_obu_depth: None,
        run_seconds: Some(Duration::from_secs(5)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category: Some("spot"),
        markets: vec![test_market(Category::Spot, "BTC-USDT", "BTCUSDT", None)],
    };

    let mut apps = CategoryApp::<KucoinVenue>::from_config(config, test_schema()).unwrap();
    let err = apps.pop().unwrap().run().await.unwrap_err();
    assert!(
        err.to_string().contains("closed by the venue"),
        "unexpected error: {err:#}"
    );
    server.await.unwrap();
    let _ = fs::remove_dir_all(&root);
}

/// One socket read can hold trades from several match times and a later book
/// change, and its envelope records only the last event's time.
#[test]
fn live_trades_keep_their_rpi_flag_and_own_venue_time() {
    use super::parse::KucoinTradeExtra;
    use crate::level_events::{ArchivedTradeSide, LevelChange, LevelPayload};
    use crate::live_consume::parse_market_data_envelope;
    use crate::live_publish::{LiveEnvelopeMeta, encode_envelope_payload};

    let instrument = InstrumentId::from("KUCOIN.BTCUSDTP");
    let sent = [
        (Some(false), 1050),
        (Some(true), 1050),
        (None, 1060),
        (Some(true), 1060),
    ];
    let mut updates = Vec::new();
    for (rpi, venue_time) in sent {
        let payload = LevelPayload::Trade {
            side: Side::Sell,
            price: 50_000.0,
            size: 12.0,
            trade_id: "t".to_owned(),
            extra: KucoinTradeExtra { rpi },
        };
        updates.extend(payload.live_updates_for(
            ArchivedTradeSide::Aggressor,
            &instrument,
            1100,
            Some(venue_time),
        ));
    }
    let book: LevelPayload<KucoinTradeExtra> = LevelPayload::L2Update {
        changes: vec![LevelChange {
            side: Side::Buy,
            price: 50_000.0,
            size: 3.0,
        }],
    };
    updates.extend(book.live_updates_for(
        ArchivedTradeSide::Aggressor,
        &instrument,
        1100,
        Some(1070),
    ));

    let meta = LiveEnvelopeMeta::new("KUCOIN", "BTCUSDTP", 1, "session", 1070, 1100);
    let bytes = encode_envelope_payload(&meta, &updates, 1200).unwrap();
    let packet = parse_market_data_envelope(&bytes)
        .unwrap()
        .unwrap()
        .packet
        .unwrap();
    assert_eq!(packet.updates().len(), sent.len() + 1);
    // The first two trades share a venue time, so they are one order.
    let order = monte_engine::MarketDataPacket::new(packet.updates()[..2].to_vec());
    crate::test_env::assert_one_aggressor_order(&instrument, &[order], 2);
    for (update, (rpi, venue_time)) in packet.updates().iter().zip(sent) {
        assert_eq!(update.header.timestamp_ns, 1100);
        assert_eq!(update.header.venue_timestamp_ns, Some(venue_time as u64));
        let MarketDataUpdatePayload::PublicTrade(trade) = &update.payload else {
            panic!("expected a trade");
        };
        assert_eq!(trade.is_book_trade(), rpi != Some(true));
        // A consumer built before `Rpi` can still read the others.
        assert_eq!(
            matches!(trade, PublicTradeUpdate::TradeUpdate(_)),
            rpi != Some(true)
        );
        // 12 contracts * 0.001 BTC/contract = 0.012 BTC
        let trade = trade.trade_update();
        assert_eq!((trade.side, trade.price), (Side::Sell, 50_000.0));
        assert!((trade.size - 0.012).abs() < 1e-12);
    }
}

#[test]
fn refuses_perp_missing_or_mismatched_in_instrument_metadata() {
    let missing = MarketDefinition {
        schema_version: 1,
        instrument: "KUCOIN.NOTLISTEDUSDTP".to_string(),
        category: Category::Perp,
        symbol: "NOTLISTEDUSDTM".to_string(),
        base: "NOTLISTED".to_string(),
        quote: "USDT".to_string(),
        tick_size: "0.01".to_string(),
        qty_step: "1".to_string(),
        contract_value: Some("1".to_string()),
        min_size: Some("1".to_string()),
        min_notional: None,
    };
    let err = config::check_contract_values(&[missing]).unwrap_err();
    assert!(
        err.to_string().contains("NOTLISTEDUSDTP"),
        "unexpected error: {err:#}"
    );

    // KUCOIN.ETHUSDTP is listed in instrument-metadata.json with unitSize=0.01;
    // a mismatched contract_value (0.5) must be refused.
    let mismatched = MarketDefinition {
        schema_version: 1,
        instrument: "KUCOIN.ETHUSDTP".to_string(),
        category: Category::Perp,
        symbol: "ETHUSDTM".to_string(),
        base: "ETH".to_string(),
        quote: "USDT".to_string(),
        tick_size: "0.01".to_string(),
        qty_step: "1".to_string(),
        contract_value: Some("0.5".to_string()),
        min_size: Some("1".to_string()),
        min_notional: None,
    };
    let err = config::check_contract_values(&[mismatched]).unwrap_err();
    assert!(
        format!("{err:#}").contains("0.01"),
        "expected mismatch detail, got: {err:#}"
    );
}

#[test]
fn config_from_env_filters_category_and_validates_depth() {
    use crate::test_env::{serve_json, with_recorder_env};
    use serde_json::Value as JsonValue;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let rest_url = rt.block_on(serve_json(|target, _| -> (u16, JsonValue) {
        if target.contains("tradeType=SPOT") {
            (
                200,
                json!({
                    "code": "200000",
                    "data": {
                        "list": [{
                            "symbol": "BTC-USDT",
                            "baseCurrency": "BTC",
                            "quoteCurrency": "USDT",
                            "tickSize": "0.1",
                            "baseOrderStep": "0.00000001",
                            "minBaseOrderSize": "0.00001",
                            "minQuoteOrderSize": "0.1"
                        }]
                    }
                }),
            )
        } else {
            (
                200,
                json!({
                    "code": "200000",
                    "data": {
                        "list": [{
                            "symbol": "XBTUSDTM",
                            "baseCurrency": "XBT",
                            "quoteCurrency": "USDT",
                            "settlementCurrency": "USDT",
                            "contractType": "0",
                            "isInverse": false,
                            "tickSize": "0.1",
                            "lotSize": "1",
                            "unitSize": "0.001"
                        }]
                    }
                }),
            )
        }
    }));

    let entries = [
        json!({"category": "spot", "symbol": "BTC-USDT"}),
        json!({"category": "perp", "symbol": "XBTUSDTM"}),
    ];

    // KUCOIN_CATEGORY=spot filters down to spot only.
    with_recorder_env(
        "kucoin_cfg_spot",
        &entries,
        &[
            ("KUCOIN_REST_URL", Some(rest_url.as_str())),
            ("KUCOIN_CATEGORY", Some("spot")),
            ("KUCOIN_OBU_DEPTH", None),
            ("KUCOIN_FAST_OBU_DEPTH", None),
        ],
        |_| {
            let cfg = rt.block_on(config::load_config()).unwrap();
            assert_eq!(cfg.category, Some("spot"));
            assert_eq!(cfg.fast_obu_depth.as_deref(), Some("1"));
            assert_eq!(cfg.markets.len(), 1);
            assert_eq!(cfg.markets[0].instrument, "KUCOIN.BTCUSDT");
        },
    );

    // Unsupported KUCOIN_OBU_DEPTH is refused.
    with_recorder_env(
        "kucoin_cfg_bad_depth",
        &entries,
        &[
            ("KUCOIN_REST_URL", Some(rest_url.as_str())),
            ("KUCOIN_CATEGORY", Some("perp")),
            ("KUCOIN_OBU_DEPTH", Some("50")),
            ("KUCOIN_FAST_OBU_DEPTH", None),
        ],
        |_| {
            let err = rt.block_on(config::load_config()).unwrap_err();
            assert!(err.to_string().contains("KUCOIN_OBU_DEPTH"), "{err:#}");
        },
    );
}

#[tokio::test]
async fn arbitrates_depth1_bbo_over_increment_10ms() {
    let _env = crate::test_env::recorder_env();
    let root = temp_dir("bbo-arbitrate");
    let data_dir = root.join("kucoin");
    let now_ns = now_timestamp_ns().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        // Expect 3 subscribe frames: increment@10ms, depth=1, trade
        let sub1 = ws.next().await.unwrap().unwrap();
        let sub2 = ws.next().await.unwrap().unwrap();
        let sub3 = ws.next().await.unwrap().unwrap();
        assert!(sub1.to_text().unwrap().contains("\"increment@10ms\""));
        assert!(sub2.to_text().unwrap().contains("\"depth\":\"1\""));
        assert!(sub3.to_text().unwrap().contains("\"trade\""));

        // 1. Initial increment@10ms snapshot at C=100
        let snap = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": now_ns + 2_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 1_000_000,
                "O": 100,
                "C": 100,
                "b": [["50000.0", "2.0"], ["49999.0", "3.0"], ["49998.0", "4.0"]],
                "a": [["50001.0", "2.0"], ["50002.0", "3.0"]]
            }
        });
        ws.send(Message::Binary(snap.to_string().into_bytes().into()))
            .await
            .unwrap();

        // 2. Real-time depth=1 at C=102 wipes 50000.0 bid and updates 49999.0 to 1.25
        let bbo = json!({
            "T": "obu.SPOT",
            "dp": "1",
            "t": "snapshot",
            "P": now_ns + 5_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 4_000_000,
                "O": 102,
                "C": 102,
                "b": [["49999.0", "1.25"]],
                "a": [["50001.0", "1.5"]]
            }
        });
        ws.send(Message::Binary(bbo.to_string().into_bytes().into()))
            .await
            .unwrap();

        // 3. Stale depth=1 at C=101 is ignored
        let stale_bbo = json!({
            "T": "obu.SPOT",
            "dp": "1",
            "t": "snapshot",
            "P": now_ns + 6_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 5_000_000,
                "O": 101,
                "C": 101,
                "b": [["50000.0", "9.9"]],
                "a": [["50001.0", "9.9"]]
            }
        });
        ws.send(Message::Binary(stale_bbo.to_string().into_bytes().into()))
            .await
            .unwrap();

        // 4. increment@10ms catches up to C=102 with identical BBO state -> zero diff (suppressed)
        let catchup = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "delta",
            "P": now_ns + 12_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 10_000_000,
                "O": 101,
                "C": 102,
                "b": [["50000.0", "0"], ["49999.0", "1.25"]],
                "a": [["50001.0", "1.5"]]
            }
        });
        ws.send(Message::Binary(catchup.to_string().into_bytes().into()))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(300)).await;
    });

    let config = ObuConfig {
        data_dir: data_dir.clone(),
        spot_ws_url: ws_url.clone(),
        perp_ws_url: ws_url,
        obu_depth: config::DEFAULT_OBU_DEPTH.to_string(),
        fast_obu_depth: Some(config::DEFAULT_FAST_OBU_DEPTH.to_string()),
        run_seconds: Some(Duration::from_millis(250)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category: Some("spot"),
        markets: vec![test_market(Category::Spot, "BTC-USDT", "BTCUSDT", None)],
    };

    let mut apps = CategoryApp::<KucoinVenue>::from_config(config, test_schema()).unwrap();
    apps.pop().unwrap().run().await.unwrap();
    server.await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let end_ns = now_timestamp_ns().unwrap() + 1_000_000_000;
    let packets = reader
        .load_packets(
            &InstrumentId::from("KUCOIN.BTCUSDT"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    let updates: Vec<&MarketDataUpdate> = packets.iter().flat_map(|p| p.updates()).collect();
    // Expect 1 snapshot + 1 L2Update (from depth=1); stale depth=1 and identical catch-up suppressed
    assert_eq!(
        updates.len(),
        2,
        "expected snapshot + depth=1 L2Update, got {}",
        updates.len()
    );
    assert!(matches!(
        updates[0].payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
    ));
    match &updates[1].payload {
        MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::MultiLevelBookUpdate(batch)) => {
            assert_eq!(batch.updates.len(), 3);
            assert!(
                batch
                    .updates
                    .iter()
                    .any(|u| { u.side == Side::Buy && u.price == 50000.0 && u.qty_after == 0.0 })
            );
            assert!(
                batch
                    .updates
                    .iter()
                    .any(|u| { u.side == Side::Buy && u.price == 49999.0 && u.qty_after == 1.25 })
            );
            assert!(
                batch
                    .updates
                    .iter()
                    .any(|u| { u.side == Side::Sell && u.price == 50001.0 && u.qty_after == 1.5 })
            );
        }
        other => panic!("expected depth=1 L2Update, got {other:?}"),
    }

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn fast_obu_depth_env_supports_none_and_rejects_invalid() {
    assert_eq!(
        config::parse_fast_obu_depth("1").unwrap(),
        Some("1".to_string())
    );
    assert_eq!(config::parse_fast_obu_depth("none").unwrap(), None);
    assert_eq!(config::parse_fast_obu_depth("OFF").unwrap(), None);
    assert_eq!(config::parse_fast_obu_depth("").unwrap(), None);
    assert!(config::parse_fast_obu_depth("5").is_err());
}

#[tokio::test]
async fn increment_gap_keeps_depth1_bbo_live_and_resubscribes_increment_only() {
    let _env = crate::test_env::recorder_env();
    let root = temp_dir("gap-live-bbo");
    let data_dir = root.join("kucoin");
    let now_ns = now_timestamp_ns().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        // Initial subscribe: increment@10ms, depth=1, trade
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();

        // Sync increment@10ms (C=100) and depth=1 (C=101)
        let snap = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": now_ns + 1_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 1_000_000,
                "O": 100,
                "C": 100,
                "b": [["50000.0", "1.0"], ["49999.0", "2.0"]],
                "a": [["50001.0", "1.0"], ["50002.0", "2.0"]]
            }
        });
        ws.send(Message::Binary(snap.to_string().into_bytes().into()))
            .await
            .unwrap();

        let bbo = json!({
            "T": "obu.SPOT",
            "dp": "1",
            "t": "snapshot",
            "P": now_ns + 2_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 2_000_000,
                "O": 101,
                "C": 101,
                "b": [["50000.0", "1.5"]],
                "a": [["50001.0", "1.0"]]
            }
        });
        ws.send(Message::Binary(bbo.to_string().into_bytes().into()))
            .await
            .unwrap();

        // Trigger gap on increment@10ms (O=105 > 101)
        let gapped = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "delta",
            "P": now_ns + 3_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 3_000_000,
                "O": 105,
                "C": 105,
                "b": [["50000.0", "2.0"]],
                "a": []
            }
        });
        ws.send(Message::Binary(gapped.to_string().into_bytes().into()))
            .await
            .unwrap();

        // Expect UNSUBSCRIBE + SUBSCRIBE for increment@10ms ONLY (not depth=1)
        let unsub = ws.next().await.unwrap().unwrap();
        let resub = ws.next().await.unwrap().unwrap();
        assert!(unsub.to_text().unwrap().contains("\"UNSUBSCRIBE\""));
        assert!(unsub.to_text().unwrap().contains("\"increment@10ms\""));
        assert!(resub.to_text().unwrap().contains("\"SUBSCRIBE\""));
        assert!(resub.to_text().unwrap().contains("\"increment@10ms\""));

        // Recovery snapshot at C=110
        let recovery = json!({
            "T": "obu.SPOT",
            "dp": "increment@10ms",
            "t": "snapshot",
            "P": now_ns + 5_000_000,
            "d": {
                "s": "BTC-USDT",
                "M": now_ns + 5_000_000,
                "O": 110,
                "C": 110,
                "b": [["50000.0", "1.2"], ["49999.0", "2.2"]],
                "a": [["50001.0", "1.2"], ["50002.0", "2.2"]]
            }
        });
        ws.send(Message::Binary(recovery.to_string().into_bytes().into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let config = ObuConfig {
        data_dir: data_dir.clone(),
        spot_ws_url: ws_url.clone(),
        perp_ws_url: ws_url,
        obu_depth: config::DEFAULT_OBU_DEPTH.to_string(),
        fast_obu_depth: Some(config::DEFAULT_FAST_OBU_DEPTH.to_string()),
        run_seconds: Some(Duration::from_millis(150)),
        segment_duration: crate::test_env::ONE_SEGMENT,
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category: Some("spot"),
        markets: vec![test_market(Category::Spot, "BTC-USDT", "BTCUSDT", None)],
    };

    let mut apps = CategoryApp::<KucoinVenue>::from_config(config, test_schema()).unwrap();
    apps.pop().unwrap().run().await.unwrap();
    server.await.unwrap();

    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let end_ns = now_timestamp_ns().unwrap() + 1_000_000_000;
    let packets = reader
        .load_packets(
            &InstrumentId::from("KUCOIN.BTCUSDT"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    let snapshots: Vec<(usize, usize)> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                Some((s.bids.len(), s.asks.len()))
            }
            _ => None,
        })
        .collect();
    // No empty (0, 0) unseed snapshot emitted because depth=1 stayed synced during the gap
    assert_eq!(snapshots, vec![(2, 2), (2, 2)]);
    let _ = fs::remove_dir_all(&root);
}
