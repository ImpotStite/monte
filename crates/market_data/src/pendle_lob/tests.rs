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

    // Pendle only has rooms for precisions 0 to 3.
    for precision_decimal in [-3, -1, 4] {
        assert!(
            expand_entries(vec![RecordedMarket {
                chain_id: 143,
                market_address: SUSDE_MARKET.to_owned(),
                kind: RecordedKind::Pt,
                precision_decimal,
                expected_instrument: None,
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            }])
            .is_err()
        );
    }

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
    // 2 valid two-sided snapshots + 1 locked, 1 crossed + 1 one-sided snapshot.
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
                let envelopes = crate::test_env::captured_envelopes(&payloads, inst_name, 5);
                let sequences: Vec<_> = envelopes
                    .iter()
                    .map(|env| env.meta.publisher_sequence)
                    .collect();
                assert_eq!(
                    sequences,
                    vec![Some(0), Some(1), Some(2), Some(3), Some(4)],
                    "{inst_name}: a crossed frame leaves no sequence hole"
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
                let crossed = replayed[1].updates()[0].as_book_snapshot().unwrap();
                let feed = monte_feed::Feed::from_levels(
                    instrument.clone(),
                    crossed.bids.to_vec(),
                    crossed.asks.to_vec(),
                );
                assert!(feed.is_crossed(), "{inst_name}: a crossed book is kept");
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

/// Pendle sends no book after maturity. One quiet matured market must not stop
/// the others, whether it matures before or while recording.
#[test]
fn a_matured_market_does_not_stop_the_recorder() {
    // Already matured at the start, then maturing while connected. Each run
    // outlasts the silence limit.
    for (seconds_left, silence, run) in [(-3600, "1", "2"), (2, "3", "4")] {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let expiry = (chrono::Utc::now() + chrono::TimeDelta::seconds(seconds_left)).to_rfc3339();
        let rest = runtime.block_on(serve_json(move |_, _| {
            let mut market = susde_api_json();
            market["expiry"] = json!(expiry);
            (200, market)
        }));
        let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        runtime.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_socket, _) = accept_room(stream).await;
            std::future::pending::<()>().await;
        });
        with_recorder_env(
            "pendle_lob_matured",
            &[json!({"chain_id": 143, "market_address": SUSDE_MARKET})],
            &[
                ("PENDLE_LOB_REST_URL", Some(&rest)),
                ("PENDLE_LOB_WS_URL", Some(&url)),
                ("PENDLE_LOB_ENABLE_FILLS", Some("false")),
                ("PENDLE_LOB_SILENCE_SECONDS", Some(silence)),
                ("RUN_SECONDS", Some(run)),
            ],
            |_| run_until_done(&runtime, run_from_env).unwrap(),
        );
    }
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
                NormalizedBook::Crossed { bids, asks } => {
                    assert_eq!((bid, ask), (high, low));
                    assert_eq!((bids.len(), asks.len()), (1, 1));
                }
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
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));

    let yt_addr = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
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
    //   1000 PT -> 0.96). Block 103 repeats the fill in the same poll,
    //   with a distinct block timestamp but the same receive time.
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        if method == "eth_getLogs"
            && body["params"][0]["blockHash"].as_str().is_some_and(|h| h.ends_with("0101"))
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
            "eth_getBlockByNumber" => {
                let tag = body["params"][0].as_str().unwrap_or("latest");
                let h100 = "0x0000000000000000000000000000000000000000000000000000000000000100";
                let h101 = "0x0000000000000000000000000000000000000000000000000000000000000101";
                let h102 = "0x0000000000000000000000000000000000000000000000000000000000000102";
                let h103 = "0x0000000000000000000000000000000000000000000000000000000000000103";
                let h99 = "0x0000000000000000000000000000000000000000000000000000000000000099";
                let hdr = |num: &str, hash: &str, parent: &str| {
                    json!({"number": num, "hash": hash, "parentHash": parent, "timestamp": num})
                };
                match tag {
                    "latest" => {
                        let n = head_calls_rpc.fetch_add(1, Ordering::SeqCst);
                        match n {
                            0 => hdr("0x64", h100, h99), // 100
                            1 | 2 => hdr("0x65", h101, h100), // 101 (twice so transient -32602 retries)
                            _ => hdr("0x67", h103, h102), // 102 and 103 together
                        }
                    }
                    "0x64" => hdr("0x64", h100, h99),
                    "0x65" => hdr("0x65", h101, h100),
                    "0x66" => hdr("0x66", h102, h101),
                    "0x67" => hdr("0x67", h103, h102),
                    _ => JsonValue::Null,
                }
            }
            "eth_call" => {
                let n = eth_calls_rpc.fetch_add(1, Ordering::SeqCst);
                if n == 1 {
                    // Historical state is temporarily unavailable. A retry at
                    // latest would see a future index of 1.25 instead of 1.20.
                    return (200, json!({"jsonrpc":"2.0","id":id,"error":{
                        "code": -32000, "message":"state temporarily unavailable"
                    }}));
                }
                let idx = match body["params"][1].as_str() {
                    Some("latest") if n == 0 => 1_000_000_000_000_000_000u128,
                    _ if body["params"][1]["blockHash"].as_str().is_some_and(|h| h.ends_with("0102"))
                        && body["params"][1]["requireCanonical"] == true => 1_200_000_000_000_000_000,
                    _ => 1_250_000_000_000_000_000,
                };
                json!(format!("0x{idx:064x}"))
            }
            "eth_getLogs" => {
                let filter = &body["params"][0];
                let hash = filter["blockHash"].as_str().unwrap();
                let topic0 = filter["topics"][0].as_str().unwrap_or_default();
                if topic0.eq_ignore_ascii_case(&fill_topic) {
                    let amount = 1_000_000_000_000_000_000_000;
                    if hash.ends_with("0101") {
                        json!([make_susde_fill_log(
                            "0x65", hash, &format!("0x{}", "a".repeat(64)), "0x4", 0,
                            900_000_000_000_000_000_000, amount, 900_000_000_000_000_000_000,
                        )])
                    } else {
                        let (number, tx) = if hash.ends_with("0102") {
                            ("0x66", "b")
                        } else {
                            ("0x67", "c")
                        };
                        json!([make_susde_fill_log(
                            number, hash, &format!("0x{}", tx.repeat(64)), "0x1", 1,
                            amount, 800_000_000_000_000_000_000, 800_000_000_000_000_000_000,
                        )])
                    }
                } else if topic0.eq_ignore_ascii_case(&index_topic) && hash.ends_with("0101") {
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

            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();

            for (inst_name, expected_trades) in [
                (
                    SUSDE_PT,
                    vec![
                        (Side::Sell, 0.99_f64),
                        (Side::Buy, 0.96_f64),
                        (Side::Buy, 0.96_f64),
                    ],
                ),
                (
                    SUSDE_YT,
                    vec![
                        (Side::Buy, 0.01_f64),
                        (Side::Sell, 0.04_f64),
                        (Side::Sell, 0.04_f64),
                    ],
                ),
            ] {
                let instrument = InstrumentId::from(inst_name);
                let replayed = reader
                    .load_packets(&instrument, before_ns, after_ns)
                    .unwrap();
                let live_packets: Vec<_> =
                    crate::test_env::captured_envelopes(&payloads, inst_name, replayed.len())
                        .into_iter()
                        .filter_map(|env| env.packet)
                        .collect();
                assert_eq!(
                    live_packets, replayed,
                    "{inst_name}: live envelopes must match Avro replay byte for byte"
                );
                let block_times: Vec<_> = replayed
                    .iter()
                    .flat_map(|p| p.updates())
                    .filter(|u| u.as_trade_update().is_some())
                    .map(|u| {
                        assert!(u.timestamp() >= before_ns);
                        u.header.venue_timestamp_ns
                    })
                    .collect();
                assert_eq!(
                    block_times,
                    [
                        Some(101_000_000_000),
                        Some(102_000_000_000),
                        Some(103_000_000_000)
                    ]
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
                assert_eq!(trades[1].timestamp, trades[2].timestamp);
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
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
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

/// A chain whose RPC is down must not cost the books, which Pendle never sends
/// again. Fills start once the RPC answers.
#[test]
fn an_rpc_down_at_startup_does_not_stop_the_books() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));
    // Down for a second from the first call, however late this test starts.
    let first_call = std::sync::OnceLock::new();
    let recovered_ns = Arc::new(std::sync::OnceLock::new());
    let recovery = Arc::clone(&recovered_ns);
    let heads = std::sync::atomic::AtomicU64::new(100);
    let rpc = runtime.block_on(serve_json(move |_, body| {
        let id = body["id"].clone();
        let down_since = first_call.get_or_init(std::time::Instant::now);
        if down_since.elapsed() < Duration::from_secs(1) {
            let error = json!({"code": -32000, "message": "node is starting"});
            return (200, json!({"jsonrpc": "2.0", "id": id, "error": error}));
        }
        recovery.get_or_init(|| now_timestamp_ns().unwrap() as u64);
        let result = match body["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x6080"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => {
                let tag = body["params"][0].as_str().unwrap();
                let n = if tag == "latest" {
                    heads
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                        .min(101)
                } else {
                    u64::from_str_radix(&tag[2..], 16).unwrap()
                };
                json!({"number": format!("0x{n:x}"), "timestamp": format!("0x{n:x}"),
                    "hash": format!("0x{n:064x}"), "parentHash": format!("0x{:064x}", n - 1)})
            }
            "eth_getLogs"
                if body["params"][0]["topics"][0] == super::fills::order_filled_v2_topic() =>
            {
                json!([make_susde_fill_log(
                    "0x65",
                    &format!("0x{:064x}", 101),
                    &format!("0x{}", "a".repeat(64)),
                    "0x4",
                    0,
                    900_000_000_000_000_000_000,
                    1_000_000_000_000_000_000_000,
                    900_000_000_000_000_000_000,
                )])
            }
            "eth_getLogs" => json!([]),
            method => panic!("unexpected {method}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));
    with_recorder_env(
        "pendle_lob_rpc_down",
        &[json!({"chain_id": 143, "market_address": SUSDE_MARKET, "kind": "pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("PENDLE_LOB_SILENCE_SECONDS", Some("5")),
            ("RPC_URL", Some(&rpc)),
            ("RPC_WEBSOCKET_URL", None),
            ("RUN_SECONDS", Some("3")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let packets = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert!(updates[0].as_book_snapshot().is_some());
            let recovered_ns = *recovered_ns.get().expect("the RPC never recovered");
            assert!(updates[0].timestamp() < recovered_ns, "no book while down");
            let trades = updates.iter().filter_map(|u| u.as_trade_update());
            assert_eq!(trades.map(|t| t.price).collect::<Vec<_>>(), [0.9]);
        },
    );
}

fn make_susde_fill_log(
    block_hex: &str,
    block_hash: &str,
    tx_hash: &str,
    log_index_hex: &str,
    order_type: u64,
    net_in: u128,
    net_out: u128,
    notional: u128,
) -> JsonValue {
    use super::fills::order_filled_v2_topic;
    let yt_addr = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
    let sy_addr = "0xd1279361528c3c4588506e1746f81175dfa5f64e";
    let word = |v: u128| format!("{v:064x}");
    let addr = |s: &str| format!("{:0>64}", s.trim_start_matches("0x"));
    let data = format!(
        "0x{}{}{}{}{}{}{}",
        addr(sy_addr),
        word(net_in),
        word(net_out),
        word(0),
        word(notional),
        addr("0x1111111111111111111111111111111111111111"),
        addr("0x888888888889758f76e7103c6cbf23abbf58f946"),
    );
    json!({
        "address": monte_venues::pendle_lob::LIMIT_ROUTER,
        "topics": [
            order_filled_v2_topic(),
            format!("0x{:064x}", 1u64),
            format!("0x{order_type:064x}"),
            format!("0x{}", addr(yt_addr)),
        ],
        "data": data,
        "blockNumber": block_hex,
        "blockHash": block_hash,
        "transactionIndex": "0x0",
        "logIndex": log_index_hex,
        "transactionHash": tx_hash,
        "removed": false,
    })
}

fn make_susde_index_log(
    block_hex: &str,
    tx_hash: &str,
    log_index_hex: &str,
    py_index: u128,
) -> JsonValue {
    use crate::pendle::events::yt_new_interest_index_topic;
    let yt_addr = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
    json!({
        "address": yt_addr,
        "topics": [
            yt_new_interest_index_topic(),
            format!("0x{py_index:064x}"),
        ],
        "data": "0x",
        "blockNumber": block_hex,
        "transactionIndex": "0x0",
        "logIndex": log_index_hex,
        "transactionHash": tx_hash,
        "removed": false,
    })
}

fn recorder_with_flushed_snapshot() -> (std::path::PathBuf, super::App, i64, i64) {
    let tmp = std::env::temp_dir().join(format!(
        "monte_pendle_lob_rotation_clamp_{}",
        now_timestamp_ns().unwrap()
    ));
    let _ = std::fs::remove_dir_all(&tmp);
    let schema = Box::leak(Box::new(
        apache_avro::Schema::parse_str(include_str!("../../schemas/pendle_lob_event.avsc"))
            .unwrap(),
    ));
    let def = MarketDefinition {
        schema_version: 1,
        instrument: SUSDE_PT.to_owned(),
        chain_id: 143,
        token_kind: monte_venues::pendle::definition::PendleTokenKind::Pt,
        market_address: SUSDE_MARKET.to_owned(),
        sy_address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".to_owned(),
        pt_address: "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13".to_owned(),
        yt_address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".to_owned(),
        accounting_asset_address: "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34".to_owned(),
        pt_symbol: "PT-sUSDE-28JAN2027".to_owned(),
        sy_symbol: "SY-sUSDE".to_owned(),
        accounting_asset_symbol: "USDe".to_owned(),
        pt_decimals: 18,
        sy_decimals: 18,
        accounting_asset_decimals: 18,
        expiry: 1_801_094_400,
        precision_decimal: 3,
    };
    let inst_cfg = super::config::InstrumentConfig::from_definition(&def).unwrap();
    let cfg = super::config::Config {
        data_dir: tmp.join("pendlelob"),
        ws_url: "ws://127.0.0.1:1".to_owned(),
        run_seconds: None,
        segment_duration: Some(Duration::from_secs(1)),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        silence_limit: Duration::from_secs(5),
        instruments: vec![inst_cfg],
        fill_chains: Vec::new(),
        fills_catch_up: None,
    };
    let mut app = super::App::from_config_with_publisher(
        cfg,
        schema,
        crate::live_publish::BestEffortNatsPublisher::disabled(),
    )
    .unwrap();
    let base_ns = (now_timestamp_ns().unwrap() / 1_000_000_000 + 2) * 1_000_000_000;
    let snap_ts = base_ns + 100_000_000;
    super::record_snapshot(
        &mut app.instruments[0],
        snap_ts,
        app.last_rotation_ns,
        vec![crate::level_events::Level {
            price: 0.99,
            size: 100.0,
        }],
        vec![crate::level_events::Level {
            price: 0.995,
            size: 100.0,
        }],
    );
    app.flush_all().unwrap();
    (tmp, app, base_ns, snap_ts)
}

#[test]
fn delayed_fill_across_segment_rotation_does_not_reopen_finalized_segment() {
    use super::fills::{NormalizedFill, order_filled_v2_topic};
    use crate::pendle::events::yt_new_interest_index_topic;
    use monte_core::Side;
    use std::sync::atomic::{AtomicU64, Ordering};

    // Part 1: Deterministic lower-bound check on App::record_trade after
    // close_expired_writers finalizes a segment.
    let (tmp, mut app, base_ns, _) = recorder_with_flushed_snapshot();
    let stale_fill_ts = base_ns + 900_000_000; // inside segment [base, base+1s)
    let rotation_ts = base_ns + 1_050_000_000; // finalizes [base, base+1s)
    app.close_expired_writers(rotation_ts).unwrap();
    // Stale fill from before the rotation must be clamped to >= rotation_ts,
    // landing in the next segment rather than reopening the finalized file.
    super::record_trade(
        &mut app.instruments[0],
        stale_fill_ts,
        app.last_rotation_ns,
        stale_fill_ts,
        NormalizedFill {
            side: Side::Sell,
            price: 0.99,
            size: 50.0,
            trade_id: "0xstale:0".to_owned(),
        },
    );
    app.flush_all().unwrap();
    app.close_writers().unwrap();
    let files = segment_files(&tmp.join("pendlelob").join("events"));
    assert_eq!(
        files.len(),
        2,
        "expected 2 distinct finalized segments: {files:?}"
    );
    let reader = HistoricalMarketDataReader::new(Some(tmp.clone())).unwrap();
    let replayed = reader
        .load_packets(
            &InstrumentId::from(SUSDE_PT),
            (base_ns - 1_000_000_000) as u64,
            (base_ns + 5_000_000_000) as u64,
        )
        .unwrap();
    let trades: Vec<_> = replayed
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| u.as_trade_update())
        .collect();
    assert_eq!(trades.len(), 1, "{trades:?}");
    assert!(
        trades[0].timestamp >= rotation_ts as u64,
        "clamped fill timestamp {} must be >= rotation cutoff {}",
        trades[0].timestamp,
        rotation_ts
    );
    let _ = std::fs::remove_dir_all(&tmp);

    // Part 2: End-to-end delayed NewInterestIndex RPC response spanning a 1 s
    // segment rotation boundary with no intervening Socket.IO snapshot.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));
    let fill_topic = order_filled_v2_topic().to_owned();
    let index_topic = yt_new_interest_index_topic().to_owned();
    let head_calls = Arc::new(AtomicU64::new(0));
    let head_calls_rpc = head_calls.clone();
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        let h99 = "0x0000000000000000000000000000000000000000000000000000000000000099";
        let h100 = "0x0000000000000000000000000000000000000000000000000000000000000100";
        let h101 = "0x0000000000000000000000000000000000000000000000000000000000000101";
        let hdr = |n: &str, h: &str, p: &str| json!({"number": n, "hash": h, "parentHash": p, "timestamp": n});
        let result = match method {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x60806040"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => match body["params"][0].as_str().unwrap_or("latest") {
                "latest" => {
                    if head_calls_rpc.fetch_add(1, Ordering::SeqCst) == 0 {
                        hdr("0x64", h100, h99)
                    } else {
                        hdr("0x65", h101, h100)
                    }
                }
                "0x64" => hdr("0x64", h100, h99),
                "0x65" => hdr("0x65", h101, h100),
                _ => JsonValue::Null,
            },
            "eth_getLogs" => {
                let topic0 = body["params"][0]["topics"][0].as_str().unwrap_or_default();
                let hash = body["params"][0]["blockHash"].as_str().unwrap_or_default();
                if topic0.eq_ignore_ascii_case(&fill_topic) && hash == h101 {
                    json!([make_susde_fill_log(
                        "0x65",
                        h101,
                        "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
                        "0x4",
                        0,
                        980_000_000_000_000_000_000,
                        1_000_000_000_000_000_000_000,
                        980_000_000_000_000_000_000,
                    )])
                } else if topic0.eq_ignore_ascii_case(&index_topic) && hash == h101 {
                    // Delay index fetch across the 1-second segment rotation boundary.
                    std::thread::sleep(Duration::from_millis(1_300));
                    json!([make_susde_index_log(
                        "0x65",
                        "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
                        "0x2",
                        1_000_000_000_000_000_000,
                    )])
                } else {
                    json!([])
                }
            }
            other => panic!("unexpected rpc method {other}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));
    with_recorder_env(
        "pendle_lob_delayed_index_rotation",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("RPC_URL", Some(&rpc_url)),
            ("RPC_WEBSOCKET_URL", None),
            // The mock sends one image. Keep the book watchdog beyond the
            // two-second run so it cannot race the rotation test's shutdown.
            ("PENDLE_LOB_SILENCE_SECONDS", Some("5")),
            ("SEGMENT_SECONDS", Some("1")),
            ("RUN_SECONDS", Some("2")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let replayed = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let trades: Vec<_> = replayed
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| u.as_trade_update())
                .collect();
            assert_eq!(
                trades.len(),
                1,
                "expected delayed fill across rotation: {trades:?}"
            );
            assert!((trades[0].price - 0.98).abs() < 1e-12);
        },
    );
}

#[test]
fn unacknowledged_ws_subscribe_falls_back_to_http_polling_without_stalling_fills() {
    use super::fills::order_filled_v2_topic;
    use crate::pendle::events::yt_new_interest_index_topic;
    use std::sync::atomic::{AtomicU64, Ordering};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    // Push periodic order-book snapshots every 300 ms so the 1 s book silence
    // deadline stays green while eth_subscribe times out at 1 s and falls back
    // to HTTP polling.
    let ws_url = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let (mut socket, _) = accept_room(stream).await;
                let frame = susde_frame("994500000000000000000", "1988200000000000000000");
                for _ in 0..20 {
                    if socket
                        .send(Message::Text(frame.clone().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        });
        url
    });

    // WebSocket RPC server that completes the upgrade, reads eth_subscribe,
    // and never replies.
    let hanging_rpc_ws = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let _ = socket.next().await; // consume eth_subscribe, never reply
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        url
    });

    let fill_topic = order_filled_v2_topic().to_owned();
    let index_topic = yt_new_interest_index_topic().to_owned();
    let head_calls = Arc::new(AtomicU64::new(0));
    let head_calls_rpc = head_calls.clone();
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        let h99 = "0x0000000000000000000000000000000000000000000000000000000000000099";
        let h100 = "0x0000000000000000000000000000000000000000000000000000000000000100";
        let h101 = "0x0000000000000000000000000000000000000000000000000000000000000101";
        let hdr = |n: &str, h: &str, p: &str| json!({"number": n, "hash": h, "parentHash": p, "timestamp": n});
        let result = match method {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x60806040"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => match body["params"][0].as_str().unwrap_or("latest") {
                "latest" => {
                    if head_calls_rpc.fetch_add(1, Ordering::SeqCst) == 0 {
                        hdr("0x64", h100, h99)
                    } else {
                        hdr("0x65", h101, h100)
                    }
                }
                "0x64" => hdr("0x64", h100, h99),
                "0x65" => hdr("0x65", h101, h100),
                _ => JsonValue::Null,
            },
            "eth_getLogs" => {
                let topic0 = body["params"][0]["topics"][0].as_str().unwrap_or_default();
                let hash = body["params"][0]["blockHash"].as_str().unwrap_or_default();
                if topic0.eq_ignore_ascii_case(&fill_topic) && hash == h101 {
                    json!([make_susde_fill_log(
                        "0x65",
                        h101,
                        "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                        "0x4",
                        0,
                        970_000_000_000_000_000_000,
                        1_000_000_000_000_000_000_000,
                        970_000_000_000_000_000_000,
                    )])
                } else if topic0.eq_ignore_ascii_case(&index_topic) && hash == h101 {
                    json!([make_susde_index_log(
                        "0x65",
                        "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                        "0x2",
                        1_000_000_000_000_000_000,
                    )])
                } else {
                    json!([])
                }
            }
            other => panic!("unexpected rpc method {other}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));

    with_recorder_env(
        "pendle_lob_unack_ws_sub",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("PENDLE_LOB_SILENCE_SECONDS", Some("1")),
            ("RPC_URL", Some(&rpc_url)),
            ("RPC_WEBSOCKET_URL", Some(&hanging_rpc_ws)),
            ("RUN_SECONDS", Some("2")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let replayed = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let trades: Vec<_> = replayed
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| u.as_trade_update())
                .collect();
            assert_eq!(
                trades.len(),
                1,
                "HTTP fallback must deliver fills when WS subscribe hangs: {trades:?}"
            );
            assert!((trades[0].price - 0.97).abs() < 1e-12);
        },
    );
}

#[test]
fn same_height_replacement_block_rescans_canonical_fills_and_deduplicates() {
    use super::fills::order_filled_v2_topic;
    use crate::pendle::events::yt_new_interest_index_topic;
    use std::sync::atomic::{AtomicU64, Ordering};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));

    let fill_topic = order_filled_v2_topic().to_owned();
    let index_topic = yt_new_interest_index_topic().to_owned();
    let phase = Arc::new(AtomicU64::new(0));
    let phase_rpc = phase.clone();
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        let h99 = "0x0000000000000000000000000000000000000000000000000000000000000099";
        let h100 = "0x0000000000000000000000000000000000000000000000000000000000000100";
        let h101a = "0x000000000000000000000000000000000000000000000000000000000001010a";
        let h101b = "0x000000000000000000000000000000000000000000000000000000000001010b";
        let tx_a = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let tx_b = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let hdr = |n: &str, h: &str, p: &str| json!({"number": n, "hash": h, "parentHash": p, "timestamp": n});
        let result = match method {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x60806040"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => match body["params"][0].as_str().unwrap_or("latest") {
                "latest" => {
                    let n = phase_rpc.fetch_add(1, Ordering::SeqCst);
                    match n {
                        0 => hdr("0x64", h100, h99),  // startup at 100
                        1 => hdr("0x65", h101a, h100), // original block 101 (hash A)
                        _ => hdr("0x65", h101b, h100), // same-height replacement block 101 (hash B)
                    }
                }
                "0x64" => hdr("0x64", h100, h99),
                "0x65" => {
                    if phase_rpc.load(Ordering::SeqCst) <= 2 {
                        hdr("0x65", h101a, h100)
                    } else {
                        hdr("0x65", h101b, h100)
                    }
                }
                _ => JsonValue::Null,
            },
            "eth_getLogs" => {
                let topic0 = body["params"][0]["topics"][0].as_str().unwrap_or_default();
                let hash = body["params"][0]["blockHash"].as_str().unwrap_or_default();
                if topic0.eq_ignore_ascii_case(&fill_topic) && [h101a, h101b].contains(&hash) {
                    // Two identical events in tx_a are legitimate. Both shift by
                    // one log in the replacement, which also includes tx_b.
                    let fill_a = |idx: &str| make_susde_fill_log(
                        "0x65", hash, tx_a, idx, 0,
                        990_000_000_000_000_000_000,
                        1_000_000_000_000_000_000_000,
                        990_000_000_000_000_000_000,
                    );
                    if hash == h101a {
                        json!([fill_a("0x4"), fill_a("0x5")])
                    } else {
                        json!([fill_a("0x5"), fill_a("0x6"), make_susde_fill_log(
                            "0x65", hash, tx_b, "0x7", 1,
                            1_000_000_000_000_000_000_000,
                            970_000_000_000_000_000_000,
                            970_000_000_000_000_000_000,
                        )])
                    }
                } else if topic0.eq_ignore_ascii_case(&index_topic) && [h101a, h101b].contains(&hash) {
                    json!([make_susde_index_log(
                        "0x65",
                        tx_a,
                        "0x2",
                        1_000_000_000_000_000_000,
                    )])
                } else {
                    json!([])
                }
            }
            other => panic!("unexpected rpc method {other}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));

    with_recorder_env(
        "pendle_lob_same_height_reorg",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("RPC_URL", Some(&rpc_url)),
            ("RPC_WEBSOCKET_URL", None),
            ("RUN_SECONDS", Some("1")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let replayed = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let trades: Vec<_> = replayed
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| u.as_trade_update())
                .collect();
            assert_eq!(
                trades.len(),
                3,
                "replacement block fill must be captured and duplicate tx_a skipped: {trades:?}"
            );
            assert!((trades[0].price - 0.99).abs() < 1e-12);
            assert!((trades[1].price - 0.99).abs() < 1e-12);
            assert!((trades[2].price - 0.97).abs() < 1e-12);
        },
    );
}

#[test]
fn ws_ahead_of_http_empty_logs_does_not_skip_block() {
    use super::fills::order_filled_v2_topic;
    use crate::pendle::events::yt_new_interest_index_topic;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));

    let http_caught_up = Arc::new(AtomicBool::new(false));
    let http_caught_up_ws = http_caught_up.clone();
    let http_caught_up_rpc = http_caught_up.clone();

    // Fake newHeads WS announces block 101 immediately while HTTP is still at 100.
    let rpc_ws_url = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let _ = socket.next().await; // eth_subscribe
                socket
                    .send(Message::Text(
                        json!({"jsonrpc": "2.0", "id": 1, "result": "0xsub1"})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                // Push head 101 while HTTP is still lagging at 100.
                socket
                    .send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "eth_subscription",
                            "params": {
                                "subscription": "0xsub1",
                                "result": {"number": "0x65"}
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(250)).await;
                http_caught_up_ws.store(true, Ordering::SeqCst);
                while socket.next().await.is_some() {}
            }
        });
        url
    });

    let fill_topic = order_filled_v2_topic().to_owned();
    let index_topic = yt_new_interest_index_topic().to_owned();
    let block101_calls = Arc::new(AtomicU64::new(0));
    let block101_calls_rpc = block101_calls.clone();
    let missing_header = AtomicBool::new(true);
    // After one missing header a fresh replica serves every header.
    // A lagging replica would return
    // an empty range, but reports an unknown block for a hash-bound request.
    let rpc_url = runtime.block_on(serve_json(move |_, body| {
        let method = body
            .get("method")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        let h99 = "0x0000000000000000000000000000000000000000000000000000000000000099";
        let h100 = "0x0000000000000000000000000000000000000000000000000000000000000100";
        let h101 = "0x0000000000000000000000000000000000000000000000000000000000000101";
        let tx_c = "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let hdr = |n: &str, h: &str, p: &str| json!({"number": n, "hash": h, "parentHash": p, "timestamp": n});
        let caught_up = http_caught_up_rpc.load(Ordering::SeqCst);
        let result = match method {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x60806040"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => match body["params"][0].as_str().unwrap_or("latest") {
                "latest" => {
                    if caught_up {
                        hdr("0x65", h101, h100)
                    } else {
                        hdr("0x64", h100, h99)
                    }
                }
                "0x64" => hdr("0x64", h100, h99),
                "0x65" => {
                    if caught_up && !missing_header.swap(false, Ordering::SeqCst) {
                        hdr("0x65", h101, h100)
                    } else {
                        JsonValue::Null
                    }
                }
                _ => JsonValue::Null,
            },
            "eth_getLogs" => {
                let topic0 = body["params"][0]["topics"][0].as_str().unwrap_or_default();
                let hash = body["params"][0]["blockHash"].as_str().unwrap_or_default();
                if topic0.eq_ignore_ascii_case(&fill_topic) && hash == h101 {
                    let call = block101_calls_rpc.fetch_add(1, Ordering::SeqCst) + 1;
                    if !caught_up || call == 1 {
                        return (200, json!({"jsonrpc":"2.0","id":id,"error":{
                            "code": -32000, "message":"unknown block"
                        }}));
                    } else {
                        json!([make_susde_fill_log(
                            "0x65",
                            h101,
                            tx_c,
                            "0x4",
                            0,
                            980_000_000_000_000_000_000,
                            1_000_000_000_000_000_000_000,
                            980_000_000_000_000_000_000,
                        )])
                    }
                } else if topic0.eq_ignore_ascii_case(&index_topic) && hash == h101 {
                    json!([make_susde_index_log(
                        "0x65",
                        tx_c,
                        "0x2",
                        1_000_000_000_000_000_000,
                    )])
                } else {
                    json!([])
                }
            }
            other => panic!("unexpected rpc method {other}"),
        };
        (200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }));

    with_recorder_env(
        "pendle_lob_ws_http_skew_empty",
        &[json!({"chain_id":143,"market_address":SUSDE_MARKET,"kind":"pt"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("RPC_URL", Some(&rpc_url)),
            ("RPC_WEBSOCKET_URL", Some(&rpc_ws_url)),
            ("RUN_SECONDS", Some("1")),
        ],
        |root| {
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            run_until_done(&runtime, run_from_env).unwrap();
            assert_eq!(block101_calls.load(Ordering::SeqCst), 2);
            let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let replayed = reader
                .load_packets(&InstrumentId::from(SUSDE_PT), before_ns, after_ns)
                .unwrap();
            let trades: Vec<_> = replayed
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| u.as_trade_update())
                .collect();
            assert_eq!(
                trades.len(),
                1,
                "block 101 fill must not be skipped during WS/HTTP empty-logs skew: {trades:?}"
            );
            assert!((trades[0].price - 0.98).abs() < 1e-12);
        },
    );
}

#[tokio::test]
async fn a_stalled_http_head_does_not_stop_the_recorder() {
    use super::fills::{ChainFillConfig, WatchedTarget, spawn_fill_watchers};
    use std::sync::atomic::{AtomicU64, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        socket.next().await.unwrap().unwrap();
        for msg in [
            json!({"jsonrpc":"2.0","id":1,"result":"0xsub1"}),
            json!({"jsonrpc":"2.0","method":"eth_subscription","params":{
                "subscription":"0xsub1","result":{"number":"0x200"}
            }}),
        ] {
            socket
                .send(Message::Text(msg.to_string().into()))
                .await
                .unwrap();
        }
        while socket.next().await.is_some() {}
    });
    let height = Arc::new(AtomicU64::new(100));
    let next = height.clone();
    let http_url = serve_json(move |_, body| {
        let result = match body["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x6080"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" => {
                let tag = body["params"][0].as_str().unwrap();
                let n = if tag == "latest" {
                    next.fetch_add(1, Ordering::SeqCst).min(116)
                } else {
                    u64::from_str_radix(&tag[2..], 16).unwrap()
                };
                json!({"number": format!("0x{n:x}"), "timestamp": format!("0x{n:x}"),
                    "hash":format!("0x{n:064x}"), "parentHash":format!("0x{:064x}",n-1)})
            }
            "eth_getLogs" => json!([]),
            method => panic!("unexpected {method}"),
        };
        (200, json!({"jsonrpc":"2.0","id":1,"result":result}))
    })
    .await;
    let mut rx = spawn_fill_watchers(
        vec![ChainFillConfig {
            chain_id: 143,
            limit_router: monte_venues::pendle_lob::LIMIT_ROUTER.to_owned(),
            http_url,
            ws_url: Some(ws_url),
            poll_interval: Duration::from_millis(50),
            max_block_range: 100,
            silence_limit: Duration::from_millis(400),
            ws_subscribe_timeout: Duration::from_secs(1),
            targets: vec![WatchedTarget {
                target_index: 0,
                sy_address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".to_owned(),
                yt_address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".to_owned(),
                pt_decimals: 18,
                token_kind: monte_venues::pendle::definition::PendleTokenKind::Pt,
            }],
        }],
        None,
    )
    .unwrap();
    // 16 advancing polls take 0.8 s, then the head stalls past the limit.
    let msg = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(msg.is_err(), "the watcher stopped: {msg:?}");
    let polls = height.load(Ordering::SeqCst);
    assert!(polls > 116, "the head never stalled: {polls}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        height.load(Ordering::SeqCst) > polls,
        "a stalled watcher must keep polling"
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Probe {
    Fork,
    Index,
    Stall,
    Quiet,
}

async fn run_probe(case: Probe) {
    use super::fills::{
        ChainFillConfig, WatchedTarget, order_filled_v2_topic, spawn_fill_watchers,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    let ws_url = if case == Probe::Quiet {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                json!({"jsonrpc":"2.0","id":1,"result":"0xsub1"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            while ws.next().await.is_some() {}
        });
        Some(url)
    } else {
        None
    };
    let calls = Arc::new(AtomicU64::new(0));
    let scans = Arc::new(AtomicU64::new(0));
    // Log reads fail for longer than the 1 s silence limit, then recover.
    let outage_ends = tokio::time::Instant::now() + Duration::from_millis(1400);
    let c = calls.clone();
    let l = scans.clone();
    let ancestor_probes = AtomicU64::new(0);
    let http_url = serve_json(move |_, body| {
        let id = body["id"].clone();
        let hash = |n: u64, fork: u64| format!("0x{:064x}", fork * 1000 + n);
        let hdr = |n: u64, fork: u64| {
            json!({"number":format!("0x{n:x}"), "timestamp":format!("0x{n:x}"),
                "hash":hash(n,fork),"parentHash":hash(n-1,if n==100 {0}else{fork})})
        };
        let result = match body["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x6080"),
            "eth_call" => {
                // The number-only call is routed to fork A. Branch B has a different index.
                let wrong = case == Probe::Index
                    && body["params"][1] != json!({"blockHash":hash(101,1),"requireCanonical":true});
                let idx = if wrong {
                    1_100_000_000_000_000_000u128
                } else {
                    1_000_000_000_000_000_000
                };
                json!(format!("0x{idx:064x}"))
            }
            "eth_getBlockByNumber" => {
                let tag = body["params"][0].as_str().unwrap();
                if tag == "latest" {
                    let i = c.fetch_add(1, Ordering::SeqCst);
                    match case {
                        Probe::Fork => match i {
                            0 => hdr(99, 0),
                            1 => hdr(100, 0),
                            _ => hdr(102, 1),
                        },
                        Probe::Stall => hdr(100 + i % 2, 0),
                        Probe::Index => hdr(100 + i.min(1), 1),
                        Probe::Quiet => hdr(100, 0),
                    }
                } else {
                    let n = u64::from_str_radix(&tag[2..], 16).unwrap();
                    // First two number reads return A100 for the original scan and stale ancestor check.
                    let fork = match case {
                        Probe::Fork
                            if n == 100 && ancestor_probes.fetch_add(1, Ordering::SeqCst) < 2 =>
                        {
                            0
                        }
                        Probe::Fork if n >= 100 => 1,
                        Probe::Index => 1,
                        _ => 0,
                    };
                    hdr(n, fork)
                }
            }
            "eth_getLogs" => {
                l.fetch_add(1, Ordering::SeqCst);
                if case == Probe::Stall && tokio::time::Instant::now() < outage_ends {
                    return (
                        200,
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"block unavailable"}}),
                    );
                }
                let n = if case == Probe::Fork { 100 } else { 101 };
                let target = hash(n, u64::from(case != Probe::Stall));
                if body["params"][0]["blockHash"] == target
                    && body["params"][0]["topics"][0] == order_filled_v2_topic()
                {
                    let fill = make_susde_fill_log(
                        &format!("0x{n:x}"),
                        &target,
                        &hash(888, 1),
                        "0x4",
                        0,
                        900_000_000_000_000_000_000,
                        1_000_000_000_000_000_000_000,
                        900_000_000_000_000_000_000,
                    );
                    json!([fill])
                } else {
                    json!([])
                }
            }
            x => panic!("unexpected {x}"),
        };
        (200, json!({"jsonrpc":"2.0","id":id,"result":result}))
    })
    .await;
    let mut rx = spawn_fill_watchers(
        vec![ChainFillConfig {
            chain_id: 143,
            limit_router: monte_venues::pendle_lob::LIMIT_ROUTER.into(),
            http_url,
            ws_url,
            poll_interval: Duration::from_millis(if case == Probe::Quiet { 1200 } else { 50 }),
            silence_limit: Duration::from_secs(1),
            ws_subscribe_timeout: Duration::from_secs(1),
            max_block_range: 100,
            targets: vec![WatchedTarget {
                target_index: 0,
                sy_address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".into(),
                yt_address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".into(),
                pt_decimals: 18,
                token_kind: monte_venues::pendle::definition::PendleTokenKind::Pt,
            }],
        }],
        None,
    )
    .unwrap();
    let wait = if case == Probe::Stall { 4000 } else { 1800 };
    let msg = tokio::time::timeout(Duration::from_millis(wait), rx.recv()).await;
    let heads = calls.load(Ordering::SeqCst);
    let logs = scans.load(Ordering::SeqCst);
    match case {
        Probe::Fork | Probe::Index | Probe::Stall => {
            let batch = msg
                .unwrap_or_else(|_| {
                    panic!("missed fill after {heads} heads and {logs} log queries")
                })
                .unwrap()
                .unwrap();
            assert_eq!(batch[0].fill.price, 0.9);
        }
        Probe::Quiet => assert!(
            msg.is_err(),
            "healthy provider stopped after {heads} heads: {msg:?}"
        ),
    }
}
#[tokio::test]
async fn stale_ancestor_cannot_skip_a_replacement_block() {
    run_probe(Probe::Fork).await
}
#[tokio::test]
async fn historical_index_uses_the_fill_fork() {
    run_probe(Probe::Index).await
}
#[tokio::test]
async fn a_stalled_scan_resumes_and_keeps_the_outage_fills() {
    run_probe(Probe::Stall).await
}
#[tokio::test]
async fn quiet_ws_allows_http_poll_after_silence_limit() {
    run_probe(Probe::Quiet).await
}
#[test]
fn separately_flushed_snapshot_and_delayed_trade_replay_separately() {
    use super::fills::NormalizedFill;

    use monte_core::Side;

    let (tmp, mut app, base_ns, snap_ts) = recorder_with_flushed_snapshot();
    let stale_fill_ts = snap_ts - 1;
    super::record_trade(
        &mut app.instruments[0],
        stale_fill_ts,
        app.last_rotation_ns,
        stale_fill_ts,
        NormalizedFill {
            side: Side::Sell,
            price: 0.99,
            size: 50.0,
            trade_id: "0xstale:0".to_owned(),
        },
    );
    app.flush_all().unwrap();
    app.close_writers().unwrap();
    let reader = HistoricalMarketDataReader::new(Some(tmp.clone())).unwrap();
    let replayed = reader
        .load_packets(
            &InstrumentId::from(SUSDE_PT),
            (base_ns - 1_000_000_000) as u64,
            (base_ns + 5_000_000_000) as u64,
        )
        .unwrap();
    let _ = std::fs::remove_dir_all(&tmp);
    assert_eq!(app.instruments[0].live.sequences_taken(), 2);
    assert_eq!(
        replayed.len(),
        2,
        "two separately flushed envelopes should replay as two packets"
    );
}

#[test]
fn multichain_expand_entries_and_resolve_fill_chains_cover_all_nine_chains() {
    use super::config::{InstrumentConfig, resolve_fill_chains};
    use crate::test_env::with_env;
    use monte_venues::evm::chains::MONAD_CHAIN_ID;
    use monte_venues::pendle::definition::PendleTokenKind;

    // Same market_address across all 9 chains with different precision_decimal per chain
    // is allowed; conflicting precision on the same (chain_id, market_address) is refused.
    let precisions = [0_i8, 1, 2, 3, 0, 1, 2, 3, 3];
    let entries: Vec<RecordedMarket> = monte_venues::pendle_lob::SUPPORTED_CHAINS
        .iter()
        .zip(precisions)
        .map(|(&chain_id, precision_decimal)| RecordedMarket {
            chain_id,
            market_address: SUSDE_MARKET.to_owned(),
            kind: RecordedKind::Both,
            precision_decimal,
            expected_instrument: None,
            expected_pt_instrument: None,
            expected_yt_instrument: None,
        })
        .collect();
    assert_eq!(expand_entries(entries).unwrap().len(), 18);

    assert!(
        expand_entries(vec![
            RecordedMarket {
                chain_id: 196,
                market_address: SUSDE_MARKET.to_owned(),
                kind: RecordedKind::Pt,
                precision_decimal: 3,
                expected_instrument: None,
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
            RecordedMarket {
                chain_id: 196,
                market_address: SUSDE_MARKET.to_ascii_uppercase(),
                kind: RecordedKind::Yt,
                precision_decimal: 2,
                expected_instrument: None,
                expected_pt_instrument: None,
                expected_yt_instrument: None,
            },
        ])
        .is_err()
    );

    let instruments: Vec<InstrumentConfig> = monte_venues::pendle_lob::SUPPORTED_CHAINS
        .iter()
        .map(|&chain_id| {
            let def = MarketDefinition {
                schema_version: 1,
                instrument: format!("PENDLELOB.{chain_id}.PT_SUSDE_28JAN2027_9BF15C"),
                chain_id,
                token_kind: PendleTokenKind::Pt,
                market_address: SUSDE_MARKET.to_owned(),
                sy_address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".to_owned(),
                pt_address: "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13".to_owned(),
                yt_address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".to_owned(),
                accounting_asset_address: "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34".to_owned(),
                pt_symbol: "PT-sUSDE-28JAN2027".to_owned(),
                sy_symbol: "SY-sUSDE".to_owned(),
                accounting_asset_symbol: "USDe".to_owned(),
                pt_decimals: 18,
                sy_decimals: 18,
                accounting_asset_decimals: 18,
                expiry: 1_801_094_400,
                precision_decimal: 3,
            };
            InstrumentConfig::from_definition(&def).unwrap()
        })
        .collect();

    with_env(
        &[
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_LIMIT_ROUTER", None),
            ("ETHEREUM_RPC_URL", None),
            ("BSC_RPC_URL", None),
            ("RPC_URL", None),
            ("XLAYER_RPC_URL", None),
            ("HYPEREVM_RPC_URL", None),
            ("ROBINHOOD_RPC_URL", None),
            ("BASE_RPC_URL", None),
            ("PLASMA_RPC_URL", None),
            ("ARBITRUM_RPC_URL", None),
        ],
        || {
            let chains = resolve_fill_chains(&instruments, Duration::from_secs(60)).unwrap();
            assert_eq!(chains.len(), 9);
            for cfg in chains {
                assert_eq!(cfg.limit_router, monte_venues::pendle_lob::LIMIT_ROUTER);
                assert!(
                    cfg.http_url.starts_with("https://"),
                    "chain {}",
                    cfg.chain_id
                );
                let expected_range = if cfg.chain_id == MONAD_CHAIN_ID {
                    100
                } else {
                    400
                };
                assert_eq!(
                    cfg.max_block_range, expected_range,
                    "chain {}",
                    cfg.chain_id
                );
            }
        },
    );
}

#[test]
fn normalize_fill_handles_mixed_sy_pt_decimals_and_routed_settlements() {
    use super::fills::{LimitOrderType, RawOrderFilledV2, normalize_fill};
    use monte_core::Side;
    use monte_venues::pendle::definition::PendleTokenKind;
    use num_bigint::BigUint;

    let sy_addr = "0x3333333333333333333333333333333333333333";
    let usdc_addr = "0x4444444444444444444444444444444444444444";
    let yt_addr = "0x2222222222222222222222222222222222222222";

    // X Layer SY-sUSDat: sy=18, pt=6, pyIndex ~ 1.0534e6. Direct-SY YT_FOR_SY + routed non-SY.
    let py_index = BigUint::from(1_053_400u64);
    let py_raw = BigUint::from(100_000_000u64); // 100.0 PT/YT (6 dec)
    let yt_direct = RawOrderFilledV2 {
        block_number: 1,
        transaction_index: 0,
        log_index: 0,
        tx_hash: "0xabc".to_owned(),
        order_type: LimitOrderType::YtForSy,
        yt_address: yt_addr.to_owned(),
        token: sy_addr.to_owned(),
        net_input_from_maker: py_raw.clone(),
        net_output_to_maker: BigUint::from(4_746_535_029_428_517_182u128),
        notional_volume: BigUint::ZERO,
    };
    let yt_fill = normalize_fill(&yt_direct, &py_index, sy_addr, 6, PendleTokenKind::Yt)
        .unwrap()
        .unwrap();
    assert_eq!(yt_fill.side, Side::Buy);
    assert!((yt_fill.size - 100.0).abs() < 1e-9);
    assert!((yt_fill.price - 0.05).abs() < 1e-9);

    let routed = RawOrderFilledV2 {
        block_number: 2,
        transaction_index: 0,
        log_index: 0,
        tx_hash: "0xrouted".to_owned(),
        order_type: LimitOrderType::YtForSy,
        yt_address: yt_addr.to_owned(),
        token: usdc_addr.to_owned(),
        net_input_from_maker: py_raw,
        net_output_to_maker: BigUint::from(5_000_000u64),
        notional_volume: BigUint::from(90_184_165_559_141_826_467u128),
    };
    let routed_yt = normalize_fill(&routed, &py_index, sy_addr, 6, PendleTokenKind::Yt)
        .unwrap()
        .unwrap();
    assert_eq!(routed_yt.side, Side::Buy);
    assert!((routed_yt.price - 0.05).abs() < 1e-9);

    // Inverse sy=6 / pt=18 (pyIndex = 10^30).
    let py_index_inv = BigUint::from(1_000_000_000_000_000_000_000_000_000_000u128);
    let inv_yt = RawOrderFilledV2 {
        block_number: 3,
        transaction_index: 0,
        log_index: 0,
        tx_hash: "0xinv".to_owned(),
        order_type: LimitOrderType::SyForYt,
        yt_address: yt_addr.to_owned(),
        token: sy_addr.to_owned(),
        net_input_from_maker: BigUint::from(5_000_000u64),
        net_output_to_maker: BigUint::from(100_000_000_000_000_000_000u128),
        notional_volume: BigUint::ZERO,
    };
    let inv_fill = normalize_fill(&inv_yt, &py_index_inv, sy_addr, 18, PendleTokenKind::Yt)
        .unwrap()
        .unwrap();
    assert_eq!(inv_fill.side, Side::Sell);
    assert!((inv_fill.size - 100.0).abs() < 1e-9);
    assert!((inv_fill.price - 0.05).abs() < 1e-12);
}

/// A chain with one susde fill in each of `fill_blocks`. Each request for the
/// latest block adds one. `replaced` is the block a reorg replaces right after
/// it is first seen as the latest.
struct FakeChain {
    fill_blocks: Vec<u64>,
    /// The timestamp of block 0.
    base_s: Box<dyn Fn() -> u64 + Send + Sync>,
    head: Arc<std::sync::atomic::AtomicU64>,
    replaced: Option<u64>,
    /// The node has dropped the blocks before this one.
    oldest: u64,
}

impl FakeChain {
    fn answer(&self, body: &JsonValue) -> Result<JsonValue, String> {
        let hash = |n: u64, fork: u64| format!("0x{:064x}", n + fork * 1_000_000);
        let header = |n: u64, first_sight: bool| {
            let fork = |n| u64::from(self.replaced.is_some_and(|r| n >= r) && !first_sight);
            json!({
                "number": format!("0x{n:x}"),
                "timestamp": format!("0x{:x}", (self.base_s)() + n),
                "hash": hash(n, fork(n)),
                "parentHash": hash(n.saturating_sub(1), fork(n.saturating_sub(1))),
            })
        };
        let number = |v: &JsonValue| u64::from_str_radix(&v.as_str().unwrap()[2..], 16).unwrap();
        Ok(match body["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x6080"),
            "eth_call" => json!(format!("0x{:064x}", 1_000_000_000_000_000_000u128)),
            "eth_getBlockByNumber" if body["params"][0] == "latest" => {
                let n = self.head.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                header(n, self.replaced == Some(n))
            }
            "eth_getBlockByNumber" if number(&body["params"][0]) < self.oldest => JsonValue::Null,
            "eth_getBlockByNumber" => header(number(&body["params"][0]), false),
            "eth_getLogs" => {
                let filter = &body["params"][0];
                let (from, to) = match filter["blockHash"].as_str() {
                    Some(hash) => {
                        let n = u64::from_str_radix(&hash[2..], 16).unwrap() % 1_000_000;
                        (n, n)
                    }
                    None => (number(&filter["fromBlock"]), number(&filter["toBlock"])),
                };
                if to - from >= 10 {
                    return Err("eth_getLogs is limited to a 10 block range".to_owned());
                }
                let fills = self.fill_blocks.iter().filter(|n| {
                    (from..=to).contains(*n)
                        && filter["topics"][0] == super::fills::order_filled_v2_topic()
                });
                fills
                    .map(|&n| {
                        make_susde_fill_log(
                            &format!("0x{n:x}"),
                            header(n, false)["hash"].as_str().unwrap(),
                            &format!("0x{n:064x}"),
                            "0x4",
                            0,
                            900_000_000_000_000_000_000,
                            1_000_000_000_000_000_000_000,
                            900_000_000_000_000_000_000,
                        )
                    })
                    .collect()
            }
            method => panic!("unexpected {method}"),
        })
    }

    async fn serve(self) -> String {
        serve_json(move |_, body| {
            let id = body["id"].clone();
            let response = match self.answer(body) {
                Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
                Err(message) => json!({"jsonrpc": "2.0", "id": id,
                    "error": {"code": -32600, "message": message}}),
            };
            (200, response)
        })
        .await
    }
}

/// The fills of a restart are recorded once by the next run, by block time and
/// received late, while the archive's own and older ones are left alone.
#[test]
fn a_restart_recovers_the_fills_it_missed_once() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest = runtime.block_on(serve_json(|_, _| (200, susde_api_json())));
    let ws_url = runtime.block_on(serve_fake_socketio(HashMap::from([(
        socket_room(143, SUSDE_MARKET, 3),
        RoomScript {
            frames: vec![susde_frame(
                "994500000000000000000",
                "1988200000000000000000",
            )],
            close_after: false,
        },
    )])));
    let head = Arc::new(AtomicU64::new(100));
    // Block 100 is mined as the first run starts, however late this test does.
    let base = Arc::new(std::sync::OnceLock::new());
    let first_call = Arc::clone(&base);
    let rpc = runtime.block_on(
        FakeChain {
            // Before the first run, during it, and while the recorder is down.
            fill_blocks: vec![50, 110, 500],
            base_s: Box::new(move || {
                *first_call.get_or_init(|| now_timestamp_ns().unwrap() as u64 / 1_000_000_000 - 100)
            }),
            head: Arc::clone(&head),
            replaced: None,
            oldest: 0,
        }
        .serve(),
    );
    with_recorder_env(
        "pendle_lob_catch_up",
        &[json!({"chain_id": 143, "market_address": SUSDE_MARKET, "kind": "both"})],
        &[
            ("PENDLE_LOB_REST_URL", Some(&rest)),
            ("PENDLE_LOB_WS_URL", Some(&ws_url)),
            ("PENDLE_LOB_ENABLE_FILLS", Some("true")),
            ("PENDLE_LOB_FILLS_POLL_MS", Some("50")),
            ("PENDLE_LOB_SILENCE_SECONDS", Some("5")),
            ("RPC_URL", Some(&rpc)),
            ("RPC_WEBSOCKET_URL", None),
            ("RUN_SECONDS", Some("3")),
        ],
        |root| {
            // `run_from_env` without the archive lock, which lasts as long as
            // the process.
            let run = || async {
                let config = super::config::Config::from_env().await?;
                let schema = Box::leak(Box::new(apache_avro::Schema::parse_str(include_str!(
                    "../../schemas/pendle_lob_event.avsc"
                ))?));
                super::App::from_config(config, schema)?.run().await
            };
            let before_ns = (now_timestamp_ns().unwrap() - 60_000_000_000) as u64;
            let trades = |instrument: &str| -> Vec<(u64, u64)> {
                let after_ns = (now_timestamp_ns().unwrap() + 60_000_000_000) as u64;
                HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap()
                    .load_packets(&InstrumentId::from(instrument), before_ns, after_ns)
                    .unwrap()
                    .iter()
                    .flat_map(|p| p.updates())
                    .filter(|u| u.as_trade_update().is_some())
                    .map(|u| {
                        let block_s = u.header.venue_timestamp_ns.unwrap() / 1_000_000_000;
                        (block_s - base.get().unwrap(), u.timestamp())
                    })
                    .collect()
            };
            let blocks = |instrument| trades(instrument).iter().map(|t| t.0).collect::<Vec<_>>();
            run_until_done(&runtime, run).unwrap();
            assert_eq!(blocks(SUSDE_PT), [110]);

            head.store(1_000, Ordering::SeqCst);
            let restart_ns = now_timestamp_ns().unwrap() as u64;
            run_until_done(&runtime, run).unwrap();
            for instrument in [SUSDE_PT, SUSDE_YT] {
                assert_eq!(blocks(instrument), [110, 500], "{instrument}");
                assert!(trades(instrument)[1].1 > restart_ns);
            }

            run_until_done(&runtime, run).unwrap();
            for instrument in [SUSDE_PT, SUSDE_YT] {
                assert_eq!(blocks(instrument), [110, 500], "{instrument}");
            }
        },
    );
}

/// The live watcher scans the start block again when a reorg replaces it.
#[tokio::test]
async fn a_replaced_start_block_is_not_recovered_twice() {
    use super::fills::{CatchUp, ChainFillConfig, WatchedTarget, spawn_fill_watchers};
    let http_url = FakeChain {
        fill_blocks: vec![99, 100],
        base_s: Box::new(|| 0),
        head: Arc::new(100.into()),
        replaced: Some(100),
        oldest: 90,
    }
    .serve()
    .await;
    let chain = ChainFillConfig {
        chain_id: 143,
        limit_router: monte_venues::pendle_lob::LIMIT_ROUTER.to_owned(),
        http_url,
        ws_url: None,
        poll_interval: Duration::from_millis(50),
        max_block_range: 100,
        silence_limit: Duration::from_secs(5),
        ws_subscribe_timeout: Duration::from_secs(1),
        targets: vec![WatchedTarget {
            target_index: 0,
            sy_address: "0xd1279361528c3c4588506e1746f81175dfa5f64e".to_owned(),
            yt_address: "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd".to_owned(),
            pt_decimals: 18,
            token_kind: monte_venues::pendle::definition::PendleTokenKind::Pt,
        }],
    };
    let catch_up = CatchUp {
        events_dir: std::env::temp_dir().join("monte_pendle_lob_no_archive"),
        market_dirs: vec!["none".to_owned()],
        recording_start_ns: 0,
        lookback: Duration::from_secs(60),
    };
    let mut rx = spawn_fill_watchers(vec![chain], Some(catch_up)).unwrap();
    let mut blocks = Vec::new();
    while let Ok(fills) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await {
        blocks.extend(
            fills
                .unwrap()
                .unwrap()
                .iter()
                .map(|f| f.block_ns / 1_000_000_000),
        );
    }
    assert_eq!(blocks, [100, 99]);
}
