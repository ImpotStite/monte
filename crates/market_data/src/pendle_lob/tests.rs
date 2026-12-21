use super::config::{RecordedMarket, expand_entries};
use super::run_from_env;
use crate::pendle::run::RecordedKind;
use crate::recorder_common::now_timestamp_ns;
use crate::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use crate::test_env::{
    capturing_nats, run_until_done, segment_definition, segment_files, serve_json,
    with_recorder_env,
};
use futures_util::{SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_venues::pendle_lob::{MarketDefinition, socket_room};
use serde_json::{Value as JsonValue, json};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::time::Duration;
use tokio_tungstenite::tungstenite::Message;

const SUSDE_MARKET: &str = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b";
const USDAT_MARKET: &str = "0x88c5d8a908834e44b421cb67aec9a931782f9538";
const SUSDE_PT: &str = "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C";
const SUSDE_YT: &str = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C";
const USDAT_PT: &str = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8";

fn susde_api_json() -> JsonValue {
    json!({
        "chainId": 143,
        "address": SUSDE_MARKET,
        "expiry": "2027-01-28T00:00:00.000Z",
        "pt": {
            "address": "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13",
            "symbol": "PT-sUSDE-28JAN2027",
            "decimals": 18
        },
        "yt": {
            "address": "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            "symbol": "YT-sUSDE-28JAN2027",
            "decimals": 18
        },
        "sy": {
            "address": "0xd1279361528c3c4588506e1746f81175dfa5f64e",
            "symbol": "SY-sUSDE",
            "decimals": 18
        },
        "accountingAsset": {
            "address": "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34",
            "symbol": "USDe",
            "decimals": 18
        },
        "isWhitelistedLimitOrder": true
    })
}

fn usdat_api_json() -> JsonValue {
    json!({
        "chainId": 143,
        "address": USDAT_MARKET,
        "expiry": "2027-01-14T00:00:00.000Z",
        "pt": {
            "address": "0x1111111111111111111111111111111111111111",
            "symbol": "PT-USDat-14JAN2027",
            "decimals": 6
        },
        "yt": {
            "address": "0x2222222222222222222222222222222222222222",
            "symbol": "YT-USDat-14JAN2027",
            "decimals": 6
        },
        "sy": {
            "address": "0x3333333333333333333333333333333333333333",
            "symbol": "SY-USDat",
            "decimals": 6
        },
        "accountingAsset": {
            "address": "0x4444444444444444444444444444444444444444",
            "symbol": "USDat",
            "decimals": 6
        },
        "isWhitelistedLimitOrder": true
    })
}

#[derive(Clone)]
struct RoomScript {
    frames: Vec<String>,
    close_after: bool,
}

async fn accept_room(
    stream: tokio::net::TcpStream,
) -> (
    tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    String,
) {
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    socket
        .send(Message::Text(
            r#"0{"sid":"eio1","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":16384}"#
                .into(),
        ))
        .await
        .unwrap();
    let connect = socket.next().await.unwrap().unwrap();
    assert_eq!(connect.into_text().unwrap().as_str(), "40/pendle-v2,");
    socket
        .send(Message::Text(r#"40/pendle-v2,{"sid":"sio1"}"#.into()))
        .await
        .unwrap();
    let sub = socket.next().await.unwrap().unwrap();
    let sub_text = sub.into_text().unwrap();
    let room_json = sub_text
        .strip_prefix("42/pendle-v2,")
        .expect("expected Socket.IO subscribe packet");
    let parsed: Vec<String> = serde_json::from_str(room_json).unwrap();
    assert_eq!(parsed[0], "subscribe");
    let room = &parsed[1];

    // Exercise Engine.IO heartbeat before delivering snapshots.
    socket.send(Message::Text("2".into())).await.unwrap();
    let pong = socket.next().await.unwrap().unwrap();
    assert_eq!(pong.into_text().unwrap().as_str(), "3");

    (socket, room.clone())
}

async fn serve_fake_socketio(scripts: HashMap<String, RoomScript>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let ready = Arc::new(tokio::sync::Barrier::new(scripts.len().max(1)));
    let scripts = Arc::new(scripts);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let scripts = Arc::clone(&scripts);
            let ready = Arc::clone(&ready);
            tokio::spawn(async move {
                let (mut socket, room) = accept_room(stream).await;
                if let Some(script) = scripts.get(&room) {
                    for frame in &script.frames {
                        socket
                            .send(Message::Text(frame.clone().into()))
                            .await
                            .unwrap();
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    ready.wait().await;
                    if script.close_after {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        let _ = socket.send(Message::Close(None)).await;
                    }
                }
                while socket.next().await.is_some() {}
            });
        }
    });
    url
}

fn susde_frame(pt_ask_notional: &str, pt_bid_notional: &str) -> String {
    format!(
        "42/pendle-v2,[\"order-book\",{{\
         \"longYieldEntries\":[{{\"impliedApy\":0.0477,\"pySize\":\"1000000000000000000000\",\"notionalSize\":\"{pt_ask_notional}\"}}],\
         \"shortYieldEntries\":[{{\"impliedApy\":0.0515,\"pySize\":\"2000000000000000000000\",\"notionalSize\":\"{pt_bid_notional}\"}}]\
         }}]"
    )
}

#[test]
fn expand_entries_validates_kind_precision_duplicates_and_expected_fields() {
    let valid = RecordedMarket {
        chain_id: 143,
        market_address: SUSDE_MARKET.to_owned(),
        kind: RecordedKind::Both,
        precision_decimal: 3,
        expected_instrument: None,
        expected_pt_instrument: Some(SUSDE_PT.to_owned()),
        expected_yt_instrument: Some(SUSDE_YT.to_owned()),
    };
    let expanded = expand_entries(vec![valid]).unwrap();
    assert_eq!(expanded.len(), 2);

    // Reject kind="both" with expected_instrument.
    assert!(
        expand_entries(vec![RecordedMarket {
            chain_id: 143,
            market_address: SUSDE_MARKET.to_owned(),
            kind: RecordedKind::Both,
            precision_decimal: 3,
            expected_instrument: Some(SUSDE_PT.to_owned()),
            expected_pt_instrument: None,
            expected_yt_instrument: None,
        }])
        .is_err()
    );

    // Reject kind="pt" with expected_yt_instrument.
    assert!(
        expand_entries(vec![RecordedMarket {
            chain_id: 143,
            market_address: SUSDE_MARKET.to_owned(),
            kind: RecordedKind::Pt,
            precision_decimal: 3,
            expected_instrument: None,
            expected_pt_instrument: None,
            expected_yt_instrument: Some(SUSDE_YT.to_owned()),
        }])
        .is_err()
    );

    // Reject out-of-range precision_decimal.
    assert!(
        expand_entries(vec![RecordedMarket {
            chain_id: 143,
            market_address: SUSDE_MARKET.to_owned(),
            kind: RecordedKind::Pt,
            precision_decimal: 4,
            expected_instrument: None,
            expected_pt_instrument: None,
            expected_yt_instrument: None,
        }])
        .is_err()
    );

    // Reject duplicate (chain_id, market_address, kind).
    assert!(
        expand_entries(vec![
            RecordedMarket {
                chain_id: 143,
                market_address: SUSDE_MARKET.to_owned(),
                kind: RecordedKind::Both,
                precision_decimal: 3,
                expected_instrument: None,
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
            RecordedMarket {
                chain_id: 143,
                market_address: SUSDE_MARKET.to_ascii_uppercase(),
                kind: RecordedKind::Pt,
                precision_decimal: 3,
                expected_instrument: None,
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
        ])
        .is_err()
    );
}

#[test]
fn live_packets_are_the_packets_replay_builds_and_chunk_splits_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| match target {
        "/v1/143/markets/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b" => (200, susde_api_json()),
        _ => (404, json!({"error": "not found"})),
    }));

    let susde_room = socket_room(143, SUSDE_MARKET, 3);
    // 2 valid two-sided snapshots + 1 locked, 1 crossed (empty unseed) + 1 one-sided snapshot.
    let crossed = susde_frame("990000000000000000000", "1990000000000000000000");
    let one_sided = concat!(
        "42/pendle-v2,[\"order-book\",{",
        "\"longYieldEntries\":[{\"impliedApy\":0.0477,\"pySize\":\"500000000000000000000\",\"notionalSize\":\"497500000000000000000\"}],",
        "\"shortYieldEntries\":[]}]"
    )
    .to_owned();
    let mut scripts = HashMap::new();
    scripts.insert(
        susde_room,
        RoomScript {
            frames: vec![
                susde_frame("995000000000000000000", "1988000000000000000000"),
                crossed,
                susde_frame("995000000000000000000", "1990000000000000000000"),
                // The YT bid (1 - 0.99) must round-trip exactly through JSON.
                susde_frame("990000000000000000000", "1978400000000000000000"),
                one_sided,
            ],
            close_after: true,
        },
    );
    let ws_url = runtime.block_on(serve_fake_socketio(scripts));
    let (nats_url, payloads) = capturing_nats();

    with_recorder_env(
        "pendle_lob_live_replay",
        &[json!({
            "chain_id": 143,
            "market_address": SUSDE_MARKET,
            "kind": "both",
            "expected_pt_instrument": SUSDE_PT,
            "expected_yt_instrument": SUSDE_YT
        })],
        &[
            ("PENDLE_LOB_REST_URL", Some(rest_url.as_str())),
            ("PENDLE_LOB_WS_URL", Some(ws_url.as_str())),
            ("PENDLE_LOB_ENABLE_FILLS", Some("false")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).expect_err("closed by server");
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            std::thread::sleep(Duration::from_millis(300));

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("pendlelob"));
            assert_eq!(files.len(), 2);
            for file in files {
                let def: MarketDefinition = segment_definition(&file);
                assert!(def.instrument == SUSDE_PT || def.instrument == SUSDE_YT);
            }
            let reader = HistoricalMarketDataReader::new(Some(market_data)).unwrap();

            for inst_name in [SUSDE_PT, SUSDE_YT] {
                let instrument = InstrumentId::from(inst_name);
                let envelopes: Vec<_> = payloads
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|payload| {
                        crate::live_consume::parse_market_data_envelope(payload)
                            .ok()
                            .flatten()
                    })
                    .filter(|env| env.meta.instrument == instrument)
                    .collect();
                let sequences: Vec<_> = envelopes
                    .iter()
                    .map(|env| env.meta.publisher_sequence)
                    .collect();
                assert_eq!(
                    sequences,
                    vec![Some(0), Some(1), Some(2), Some(3), Some(4)],
                    "{inst_name}: crossed frame publishes an empty snapshot with no sequence hole"
                );
                let live_packets: Vec<_> =
                    envelopes.into_iter().filter_map(|env| env.packet).collect();
                let replayed = reader
                    .load_packets(&instrument, before_ns, after_ns)
                    .unwrap();
                assert_eq!(replayed.len(), 5, "{inst_name} replay count");
                let locked = replayed[2].updates()[0].as_book_snapshot().unwrap();
                assert_eq!(locked.bids[0].price, locked.asks[0].price);
                let feed = monte_feed::Feed::from_levels(
                    instrument.clone(),
                    locked.bids.to_vec(),
                    locked.asks.to_vec(),
                );
                assert!(feed.is_valid() && !feed.is_crossed());
                let unseed = replayed[1].updates()[0].as_book_snapshot().unwrap();
                assert!(
                    unseed.bids.is_empty() && unseed.asks.is_empty(),
                    "{inst_name}: crossed frame must unseed with an empty snapshot"
                );
                assert_eq!(
                    live_packets, replayed,
                    "{inst_name}: live envelopes must match Avro replay byte for byte"
                );
                for packet in &replayed {
                    for update in packet.updates() {
                        assert_eq!(update.header.venue_timestamp_ns, None);
                    }
                }

                // Chunk-size invariance: splitting across the 2nd packet must match whole.
                let chunk_ns = (replayed[1].timestamp() - before_ns).max(1);
                let run = HistoricalReplayRun::new(
                    reader.clone(),
                    vec![instrument.clone()],
                    before_ns,
                    after_ns,
                )
                .unwrap();
                let mut stream = run.load_continuous_packet_stream(chunk_ns).unwrap();
                let chunked: Vec<_> = stream.by_ref().collect();
                stream.take_error().unwrap();
                assert_eq!(chunked, replayed, "{inst_name} chunk invariance");
            }

            // Exact PT/YT duality across every snapshot.
            let pt = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let yt = reader
                .load_packets(&InstrumentId::from(SUSDE_YT), before_ns, after_ns)
                .unwrap();
            for (pt_pkt, yt_pkt) in pt.iter().zip(yt.iter()) {
                let pt_snap = pt_pkt.updates()[0].as_book_snapshot().unwrap();
                let yt_snap = yt_pkt.updates()[0].as_book_snapshot().unwrap();
                assert_eq!(pt_snap.asks.len(), yt_snap.bids.len());
                assert_eq!(pt_snap.bids.len(), yt_snap.asks.len());
                for (pt_ask, yt_bid) in pt_snap.asks.iter().zip(yt_snap.bids.iter()) {
                    assert_eq!(yt_bid.price, 1.0 - pt_ask.price);
                    assert_eq!(yt_bid.quantity(), pt_ask.quantity());
                }
                for (pt_bid, yt_ask) in pt_snap.bids.iter().zip(yt_snap.asks.iter()) {
                    assert_eq!(yt_ask.price, 1.0 - pt_bid.price);
                    assert_eq!(yt_ask.quantity(), pt_bid.quantity());
                }
            }
        },
    );
}

#[test]
fn multi_market_isolates_rooms_and_exits_when_any_connection_closes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| match target {
        "/v1/143/markets/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b" => (200, susde_api_json()),
        "/v1/143/markets/0x88c5d8a908834e44b421cb67aec9a931782f9538" => (200, usdat_api_json()),
        _ => (404, json!({"error": "not found"})),
    }));

    let mut scripts = HashMap::new();
    // sUSDe stays open; USDat closes after sending one 6-decimal snapshot.
    scripts.insert(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "995000000000000000000",
                "1988000000000000000000",
            )],
            close_after: false,
        },
    );
    scripts.insert(
        socket_room(143, USDAT_MARKET, 3),
        RoomScript {
            frames: vec![
                "42/pendle-v2,[\"order-book\",{\
                 \"longYieldEntries\":[{\"impliedApy\":0.0701,\"pySize\":\"19728383941\",\"notionalSize\":\"19623929475\"}],\
                 \"shortYieldEntries\":[{\"impliedApy\":0.0710,\"pySize\":\"2734440717\",\"notionalSize\":\"2719787700\"}]\
                 }]"
                .to_owned(),
            ],
            close_after: true,
        },
    );
    let ws_url = runtime.block_on(serve_fake_socketio(scripts));

    with_recorder_env(
        "pendle_lob_multi_market",
        &[
            json!({"chain_id": 143, "market_address": SUSDE_MARKET, "kind": "pt"}),
            json!({"chain_id": 143, "market_address": USDAT_MARKET, "kind": "pt"}),
        ],
        &[
            ("PENDLE_LOB_REST_URL", Some(rest_url.as_str())),
            ("PENDLE_LOB_WS_URL", Some(ws_url.as_str())),
            ("PENDLE_LOB_ENABLE_FILLS", Some("false")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            // Must fail fast as soon as USDat's connection closes even though sUSDe is still open.
            run_until_done(&runtime, run_from_env)
                .expect_err("closing one market connection must exit the recorder");
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("pendlelob"));
            assert_eq!(files.len(), 2, "both segments finalized on exit: {files:?}");
            for path in &files {
                let def: MarketDefinition = segment_definition(path);
                assert!(def.instrument == SUSDE_PT || def.instrument == USDAT_PT);
            }

            let reader = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let susde = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let usdat = reader
                .load_packets(&InstrumentId::from(USDAT_PT), before_ns, after_ns)
                .unwrap();
            assert_eq!(susde.len(), 1);
            assert_eq!(usdat.len(), 1);

            let susde_snap = susde[0].updates()[0].as_book_snapshot().unwrap();
            assert!((susde_snap.bids[0].price - 0.994).abs() < 1e-9);
            assert!((susde_snap.asks[0].price - 0.995).abs() < 1e-9);
            assert!((susde_snap.bids[0].quantity() - 2000.0).abs() < 1e-9);

            let usdat_snap = usdat[0].updates()[0].as_book_snapshot().unwrap();
            assert!((usdat_snap.bids[0].quantity() - 2734.440717).abs() < 1e-6);
            assert!((usdat_snap.asks[0].quantity() - 19728.383941).abs() < 1e-6);
        },
    );
}

#[test]
fn separate_sides_must_use_the_same_effective_precision() {
    let sides = |precision| {
        serde_json::from_value(json!([
            {"chain_id":143, "market_address": SUSDE_MARKET, "kind":"pt"},
            {"chain_id":143, "market_address": SUSDE_MARKET.replace("bf", "BF"), "kind":"yt", "precision_decimal":precision}
        ])).unwrap()
    };
    assert_eq!(expand_entries(sides(3)).unwrap().len(), 2);
    assert!(
        expand_entries(sides(1))
            .unwrap_err()
            .to_string()
            .contains("precision_decimal")
    );
}

#[test]
fn malformed_socket_type_returns_an_error() {
    assert!(super::parse::parse_wire_frame("4é").is_err());
}

#[test]
fn rounding_cannot_hide_a_cross_or_drop_only_one_side_of_a_pair() {
    use super::parse::{NormalizedBook, WireFrame, normalize_book, parse_wire_frame};
    use monte_venues::pendle::definition::PendleTokenKind::{Pt, Yt};
    // Distinct PT prices round to the same YT price of 0.7.
    let crossed = r#"42/pendle-v2,["order-book",{"shortYieldEntries":[{"pySize":"1000000000000000000","notionalSize":"300000000000000064"}],"longYieldEntries":[{"pySize":"1000000000000000000","notionalSize":"300000000000000000"}]}]"#;
    let tiny = r#"42/pendle-v2,["order-book",{"shortYieldEntries":[{"pySize":"1000000000000000000","notionalSize":"1"}]}]"#;
    // Reverse the spread so only YT is locked after rounding.
    let locked_yt = crossed
        .replace("shortYieldEntries", "temp")
        .replace("longYieldEntries", "shortYieldEntries")
        .replace("temp", "longYieldEntries");
    for kind in [Yt, Pt] {
        let WireFrame::OrderBook(payload) = parse_wire_frame(crossed).unwrap() else {
            panic!()
        };
        assert!(matches!(
            normalize_book(&payload, 18, kind).unwrap(),
            NormalizedBook::Crossed { .. }
        ));
        let WireFrame::OrderBook(payload) = parse_wire_frame(&locked_yt).unwrap() else {
            panic!()
        };
        let NormalizedBook::Valid { bids, asks } = normalize_book(&payload, 18, kind).unwrap()
        else {
            panic!("a lock from YT rounding must keep both books valid")
        };
        match kind {
            Pt => assert!(bids[0].price < asks[0].price),
            Yt => assert_eq!(bids[0].price, asks[0].price),
        }
        let WireFrame::OrderBook(payload) = parse_wire_frame(tiny).unwrap() else {
            panic!()
        };
        assert!(
            matches!(normalize_book(&payload, 18, kind).unwrap(), NormalizedBook::Valid {bids, asks} if bids.is_empty() && asks.is_empty())
        );
    }
}

#[test]
fn a_stalled_upgrade_does_not_block_another_subscription() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|target, _| match target {
        "/v1/143/markets/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b" => (200, susde_api_json()),
        _ => (200, usdat_api_json()),
    }));
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (subscribed, mut observed) = tokio::sync::oneshot::channel();
    runtime.spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        let (_stalled, _) = listener.accept().await.unwrap();
        let (_socket, _) = accept_room(first).await;
        subscribed.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    with_recorder_env(
        "pendle_lob_upgrade",
        &[
            json!({"chain_id":143,"market_address":SUSDE_MARKET}),
            json!({"chain_id":143,"market_address":USDAT_MARKET}),
        ],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("false")),
            ("PENDLE_LOB_SILENCE_SECONDS", Some("10")),
        ],
        |_| {
            let err = run_until_done(&runtime, run_from_env).unwrap_err();
            assert!(
                err.to_string().contains("websocket connection timed out"),
                "{err:#}"
            );
            observed
                .try_recv()
                .expect("first room must finish subscribing");
        },
    );
}

#[test]
fn heartbeats_cannot_keep_a_stalled_book_alive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    runtime.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut socket, _) = accept_room(stream).await;
        for _ in 0..60 {
            if socket.send(Message::Text("2".into())).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    with_recorder_env(
        "pendle_lob_ping",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("false")),
            ("PENDLE_LOB_SILENCE_SECONDS", Some("2")),
        ],
        |_| {
            let err = run_until_done(&runtime, run_from_env).unwrap_err();
            assert!(err.to_string().contains("no order-book"), "{err:#}");
        },
    );
}

#[test]
fn a_book_requires_at_least_one_explicit_array() {
    use super::parse::{WireFrame, parse_wire_frame};
    for invalid in [
        r#"{}"#,
        r#"[[],[]]"#,
        r#"{"shortYieldEntries":[["100","99"]]}"#,
        r#"{"error":"unavailable"}"#,
        r#"{"shortYieldEntries":null,"longYieldEntries":[]}"#,
    ] {
        assert!(parse_wire_frame(&format!(r#"42/pendle-v2,["order-book",{invalid}]"#)).is_err());
    }
    assert!(matches!(
        parse_wire_frame(r#"42/pendle-v2,["order-book",{"shortYieldEntries":[]}]"#).unwrap(),
        WireFrame::OrderBook(_)
    ));
}

#[test]
fn adjacent_notionals_preserve_the_spread_direction() {
    use super::parse::{NormalizedBook, WireFrame, normalize_book, parse_wire_frame};
    use monte_venues::pendle::definition::PendleTokenKind::{Pt, Yt};

    // Reducing each fraction and casting its terms to f64 before dividing
    // reverses these two prices. Rounding the quotient preserves their order.
    let low = 989_999_999_999_999_824_u64;
    let high = low + 1;
    for (bid, ask) in [(low, high), (high, low), (low, low)] {
        let book = json!({
            "shortYieldEntries": [{"pySize": "1000000000000000000", "notionalSize": bid.to_string()}],
            "longYieldEntries": [{"pySize": "1000000000000000000", "notionalSize": ask.to_string()}],
        });
        let frame = format!(r#"42/pendle-v2,["order-book",{book}]"#);
        let WireFrame::OrderBook(payload) = parse_wire_frame(&frame).unwrap() else {
            panic!("expected order book")
        };
        for kind in [Pt, Yt] {
            match normalize_book(&payload, 18, kind).unwrap() {
                NormalizedBook::Valid { bids, asks } => {
                    assert_eq!(
                        bids[0].price.partial_cmp(&asks[0].price),
                        Some(bid.cmp(&ask))
                    );
                    assert!(bids[0].price <= asks[0].price);
                }
                NormalizedBook::Crossed { .. } => assert_eq!((bid, ask), (high, low)),
            }
        }
    }
}

#[test]
fn equal_ratios_at_different_sizes_keep_both_books_locked() {
    use super::parse::{NormalizedBook, WireFrame, normalize_book, parse_wire_frame};
    use monte_venues::pendle::definition::PendleTokenKind::{Pt, Yt};
    let frame = r#"42/pendle-v2,["order-book",{
        "shortYieldEntries":[{"pySize":"597000000000000000000","notionalSize":"591030000000000000000"}],
        "longYieldEntries":[{"pySize":"1000000000000000000","notionalSize":"990000000000000000"}]
    }]"#;
    let WireFrame::OrderBook(payload) = parse_wire_frame(frame).unwrap() else {
        panic!()
    };
    for kind in [Pt, Yt] {
        assert!(matches!(
            normalize_book(&payload, 18, kind).unwrap(),
            NormalizedBook::Valid { bids, asks } if bids[0].price == asks[0].price
        ));
    }
}

#[test]
fn onchain_order_filled_v2_streams_live_and_replays_matching_nats_byte_for_byte() {
    use super::fills::order_filled_v2_topic;
    use crate::pendle::events::yt_new_interest_index_topic;
    use monte_core::Side;
    use std::sync::atomic::{AtomicU64, Ordering};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame("994500000000000000000", "1988200000000000000000")],
            close_after: false,
        },
    )])));

    let yt_addr = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
    let yt_word = format!("0x000000000000000000000000{}", &yt_addr[2..]);
    let fill_topic = order_filled_v2_topic().to_owned();
    let index_topic = yt_new_interest_index_topic().to_owned();
    let head_calls = Arc::new(AtomicU64::new(0));
    let head_calls_rpc = head_calls.clone();
    let eth_calls = Arc::new(AtomicU64::new(0));
    let eth_calls_rpc = eth_calls.clone();
    let block101_logs_calls = Arc::new(AtomicU64::new(0));
    let block101_logs_calls_rpc = block101_logs_calls.clone();

    // Mock JSON-RPC:
    // - Block 100 (startup): YT.pyIndexCurrent() = 1.00e18
    // - Block 101: first eth_getLogs returns transient RPC -32602 head skew
    //   (testing retry without advancing last_block), second returns
    //   NewInterestIndex (pyIndex = 1.10e18) at logIndex 0x2 followed by
    //   SY_FOR_PT OrderFilledV2 at logIndex 0x4 (900 SY -> 990 accountingAsset, 1000 PT -> 0.99).
    // - Block 102: no NewInterestIndex in block (simulating an off-watch AMM bump),
    //   eth_call refreshes pyIndex to 1.20e18, PT_FOR_SY OrderFilledV2 (800 SY -> 960 accountingAsset,
    //   1000 PT -> 0.96).
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        if method == "eth_getLogs"
            && body["params"][0]["fromBlock"].as_str() == Some("0x65")
            && body["params"][0]["topics"][0]
                .as_str()
                .is_some_and(|t| t.eq_ignore_ascii_case(&fill_topic))
            && block101_logs_calls_rpc.fetch_add(1, Ordering::SeqCst) == 0
        {
            return (
                200,
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32602,
                        "message": "block range extends beyond current head block"
                    }
                }),
            );
        }
        let result = match method {
            "eth_chainId" => json!("0x8f"), // 143
            "eth_getCode" => json!("0x60806040"),
            "eth_blockNumber" => {
                let n = head_calls_rpc.fetch_add(1, Ordering::SeqCst);
                match n {
                    0 => json!("0x64"), // 100
                    1 | 2 => json!("0x65"), // 101 (twice so transient -32602 retries on 101)
                    _ => json!("0x66"), // 102
                }
            }
            "eth_call" => {
                let n = eth_calls_rpc.fetch_add(1, Ordering::SeqCst);
                let idx = if n == 0 {
                    1_000_000_000_000_000_000u128
                } else {
                    1_200_000_000_000_000_000u128
                };
                json!(format!("0x{idx:064x}"))
            }
            "eth_getLogs" => {
                let filter = &body["params"][0];
                let from_block = filter["fromBlock"].as_str().unwrap_or_default();
                let topic0 = filter["topics"][0].as_str().unwrap_or_default();
                let word = |v: u128| format!("{v:064x}");
                let addr = |s: &str| format!("{:0>64}", s.trim_start_matches("0x"));
                if topic0.eq_ignore_ascii_case(&fill_topic) {
                    if from_block == "0x65" {
                        let data = format!(
                            "0x{}{}{}{}{}{}{}",
                            addr("0xd1279361528c3c4588506e1746f81175dfa5f64e"),
                            word(900_000_000_000_000_000_000),   // netInputFromMaker
                            word(1_000_000_000_000_000_000_000), // netOutputToMaker (PT)
                            word(1_000_000_000_000_000_000),     // feeAmount
                            word(900_000_000_000_000_000_000),   // notionalVolume (SY)
                            addr("0x1111111111111111111111111111111111111111"),
                            addr("0x888888888889758f76e7103c6cbf23abbf58f946"),
                        );
                        json!([{
                            "address": monte_venues::pendle_lob::LIMIT_ROUTER,
                            "topics": [
                                fill_topic,
                                format!("0x{:064x}", 1u64),
                                format!("0x{:064x}", 0u64), // SY_FOR_PT -> PT Sell / YT Buy
                                yt_word,
                            ],
                            "data": data,
                            "blockNumber": "0x65",
                            "transactionIndex": "0x0",
                            "logIndex": "0x4",
                            "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "removed": false,
                        }])
                    } else if from_block == "0x66" {
                        let data = format!(
                            "0x{}{}{}{}{}{}{}",
                            addr("0xd1279361528c3c4588506e1746f81175dfa5f64e"),
                            word(1_000_000_000_000_000_000_000), // netInputFromMaker (PT)
                            word(800_000_000_000_000_000_000),   // netOutputToMaker
                            word(1_000_000_000_000_000_000),     // feeAmount
                            word(800_000_000_000_000_000_000),   // notionalVolume (SY)
                            addr("0x1111111111111111111111111111111111111111"),
                            addr("0x888888888889758f76e7103c6cbf23abbf58f946"),
                        );
                        json!([{
                            "address": monte_venues::pendle_lob::LIMIT_ROUTER,
                            "topics": [
                                fill_topic,
                                format!("0x{:064x}", 2u64),
                                format!("0x{:064x}", 1u64), // PT_FOR_SY -> PT Buy / YT Sell
                                yt_word,
                            ],
                            "data": data,
                            "blockNumber": "0x66",
                            "transactionIndex": "0x0",
                            "logIndex": "0x1",
                            "transactionHash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "removed": false,
                        }])
                    } else {
                        json!([])
                    }
                } else if topic0.eq_ignore_ascii_case(&index_topic) && from_block == "0x65" {
                    // pyIndex updated to 1.10e18 BEFORE logIndex 0x4 on block 101 only
                    json!([{
                        "address": yt_addr,
                        "topics": [
                            index_topic,
                            format!("0x{:064x}", 1_100_000_000_000_000_000u128),
                        ],
                        "data": "0x",
                        "blockNumber": "0x65",
                        "transactionIndex": "0x0",
                        "logIndex": "0x2",
                        "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "removed": false,
                    }])
                } else {
                    json!([])
                }
            }
            other => panic!("unexpected rpc method {other}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));

    let (nats_url, payloads) = capturing_nats();
    with_recorder_env(
        "pendle_lob_fills_live_replay",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"both"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("RPC_URL", Some(&rpc_url)),
            ("RPC_WEBSOCKET_URL", None),
            ("MARKET_DATA_NATS_URL", Some(&nats_url)),
            ("RUN_SECONDS", Some("1")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            std::thread::sleep(Duration::from_millis(300));

            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();

            for (inst_name, expected_trades) in [
                (SUSDE_PT, vec![(Side::Sell, 0.99_f64), (Side::Buy, 0.96_f64)]),
                (SUSDE_YT, vec![(Side::Buy, 0.01_f64), (Side::Sell, 0.04_f64)]),
            ] {
                let instrument = InstrumentId::from(inst_name);
                let live_packets: Vec<_> = payloads
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|payload| {
                        crate::live_consume::parse_market_data_envelope(payload)
                            .ok()
                            .flatten()
                    })
                    .filter(|env| env.meta.instrument == instrument)
                    .filter_map(|env| env.packet)
                    .collect();
                let replayed = reader
                    .load_packets(&instrument, before_ns, after_ns)
                    .unwrap();
                assert_eq!(
                    live_packets, replayed,
                    "{inst_name}: live envelopes must match Avro replay byte for byte"
                );
                let trades: Vec<_> = replayed
                    .iter()
                    .flat_map(|p| p.updates())
                    .filter_map(|u| u.as_trade_update())
                    .collect();
                assert_eq!(
                    trades.len(),
                    expected_trades.len(),
                    "{inst_name}: expected {} replayed fills, got {trades:?}",
                    expected_trades.len()
                );
                for (trade, (expected_side, expected_price)) in
                    trades.iter().zip(expected_trades.iter())
                {
                    assert_eq!(trade.side, *expected_side);
                    assert!(
                        (trade.price - *expected_price).abs() < 1e-12,
                        "{inst_name}: got {}, expected {expected_price}",
                        trade.price
                    );
                    assert!((trade.size - 1000.0).abs() < 1e-9);
                }
            }
        },
    );
}

#[test]
fn fill_watcher_fails_closed_on_chain_id_mismatch() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame("994500000000000000000", "1988200000000000000000")],
            close_after: false,
        },
    )])));
    // Wrong chainId (1 instead of 143)
    let bad_rpc = runtime.block_on(serve_json(|_, body| {
        let id = body.get("id").cloned().unwrap_or(json!(1));
        (200, json!({"jsonrpc": "2.0", "id": id, "result": "0x1"}))
    }));
    with_recorder_env(
        "pendle_lob_bad_chain",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("RPC_URL", Some(&bad_rpc)),
            ("RPC_WEBSOCKET_URL", None),
        ],
        |_| {
            let err = run_until_done(&runtime, run_from_env).unwrap_err();
            assert!(
                err.to_string().contains("chainId 1, expected 143"),
                "{err:#}"
            );
        },
    );
}
