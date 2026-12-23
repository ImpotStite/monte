use super::*;
use crate::test_env::{
    captured_envelopes, capturing_nats, replay_recent, run_until_done, serve_json,
    with_recorder_env,
};
use monte_engine::{MarketDataEngine, MarketDataPacket};
use monte_signals::SignalRegistry;
use serde_json::json;

const INSTRUMENT: &str = "ASTER.BTCUSDTP";

async fn trade_first_socket() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        // Allow the NATS client to connect before the first publication.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let trade = json!({"data": {"e":"trade", "s":"BTCUSDT", "E":2, "T":1,
            "t":42, "p":"102", "q":"1", "m":false, "X":"MARKET"}});
        socket
            .send(Message::Text(trade.to_string().into()))
            .await
            .unwrap();
        // Keep advancing while REST completes. Only the initial image has
        // visible changes. Leave the socket open for an orderly timed stop.
        for u in 10.. {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let diff = json!({"data": {"e":"depthUpdate", "s":"BTCUSDT", "E":u, "T":u,
                "U":u, "u":u, "pu":u-1, "b":[], "a":[]}});
            if socket
                .send(Message::Text(diff.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    url
}

fn assert_session(packets: Vec<MarketDataPacket>) {
    let id = InstrumentId::from(INSTRUMENT);
    let mut engine =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::with_builtins())
            .unwrap();
    // Simulate a previous publisher that disappeared without invalidating.
    engine.on_update(MarketDataUpdate::book_snapshot(BookSnapshot::new(
        1,
        id.clone(),
        vec![FeedBookLevel::aggregate(90., 2.)],
        vec![FeedBookLevel::aggregate(91., 2.)],
    )));
    assert!(engine.feed_is_valid(&id));
    assert_eq!(packets.len(), 3);
    let first = packets[0].updates();
    assert_eq!(first.len(), 2);
    assert!(first[0].as_book_snapshot().is_some());
    assert!(matches!(
        first[1].payload,
        monte_feed::MarketDataUpdatePayload::PublicTrade(_)
    ));
    for (i, packet) in packets.into_iter().enumerate() {
        assert!(!packet.updates()[0].is_recorder_book_snapshot());
        engine.on_packet(packet);
        assert_eq!(engine.feed_is_valid(&id), i == 1, "packet {i}");
    }
}

#[test]
fn trade_first_restart_and_clean_stop_unseed_live_and_replay() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rest = runtime.block_on(serve_json(|path, _| {
        if path == "/fapi/v3/exchangeInfo" {
            (
                200,
                json!({"symbols":[{
                    "symbol":"BTCUSDT", "contractType":"PERPETUAL", "status":"TRADING",
                    "baseAsset":"BTC", "quoteAsset":"USDT", "marginAsset":"USDT",
                    "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.1"},
                               {"filterType":"LOT_SIZE","stepSize":"0.001"}]
                }]}),
            )
        } else {
            assert!(path.starts_with("/fapi/v3/depth?"));
            (
                200,
                json!({"lastUpdateId":10, "bids":[["100","1"]], "asks":[["102","1"]]}),
            )
        }
    }));
    let ws = runtime.block_on(trade_first_socket());
    let (nats, payloads) = capturing_nats();
    with_recorder_env(
        "aster_trade_first",
        &[json!({"symbol":"BTCUSDT"})],
        &[
            ("ASTER_REST_URL", Some(&rest)),
            ("ASTER_WS_URL", Some(&ws)),
            ("MARKET_DATA_NATS_URL", Some(&nats)),
            ("RUN_SECONDS", Some("1")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).unwrap();
            let replay = replay_recent(&root.join("market_data"), INSTRUMENT).unwrap();
            let live = captured_envelopes(&payloads, INSTRUMENT, 3);
            assert_eq!(live[0].meta.publisher_sequence, Some(0));
            assert_session(live.into_iter().map(|env| env.packet.unwrap()).collect());
            assert_session(replay);
        },
    );
}
