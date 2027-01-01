//! OKX recorder latency, receive to publish, the way the live stream reports
//! it: `published_ts_ns - received_ts_ns` of every envelope, over a synthetic
//! BTC-USDT book and trades stream, one book message per millisecond. Run with
//! `cargo test -p monte-market-data --release okx_recorder_latency -- --ignored --nocapture`.
use super::recorder_tests::with_okx_vars;
use super::*;
use crate::latency_bench::{STEPS, TrueBook, bench_vars, fake_nats, price, report, size};
use crate::test_env::run_until_done;
use rand::{Rng, SeedableRng, rngs::StdRng};

fn level(tick: i64, quantity: f64) -> JsonValue {
    json!([price(tick), size(quantity), "0", "1"])
}

fn book_message(
    action: &str,
    sequence: i64,
    bids: Vec<JsonValue>,
    asks: Vec<JsonValue>,
) -> JsonValue {
    json!({
        "arg": {"channel": DEFAULT_BOOK_CHANNEL, "instId": "BTC-USDT"},
        "action": action,
        "data": [{
            "asks": asks,
            "bids": bids,
            "ts": chrono::Utc::now().timestamp_millis().to_string(),
            "seqId": sequence,
            "prevSeqId": sequence - 1,
        }]
    })
}

fn stream(seed: u64) -> Vec<Vec<(bool, JsonValue)>> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let (bids, asks) = book.window(400);
    let mut steps = vec![vec![(
        false,
        book_message(
            "snapshot",
            1,
            bids.iter()
                .map(|(tick, quantity)| level(*tick, *quantity))
                .collect(),
            asks.iter()
                .map(|(tick, quantity)| level(*tick, *quantity))
                .collect(),
        ),
    )]];
    for step in 0..STEPS {
        let changes = book.step(&mut rng);
        let side = |bid: bool| {
            changes
                .iter()
                .filter(|change| change.bid == bid)
                .map(|change| level(change.tick, change.size))
                .collect()
        };
        let mut messages = vec![(
            false,
            book_message("update", step as i64 + 2, side(true), side(false)),
        )];
        if rng.random_bool(0.2) {
            let (bid, ask) = book.touch();
            let buy = rng.random_bool(0.5);
            messages.push((
                true,
                json!({
                    "arg": {"channel": "trades", "instId": "BTC-USDT"},
                    "data": [{
                        "instId": "BTC-USDT",
                        "tradeId": step.to_string(),
                        "px": price(if buy { ask } else { bid }),
                        "sz": size(rng.random_range(0.001..1.0)),
                        "side": if buy { "buy" } else { "sell" },
                        "ts": chrono::Utc::now().timestamp_millis().to_string(),
                        "count": "1",
                    }]
                }),
            ));
        }
        steps.push(messages);
    }
    steps
}

/// Serves the two connections `okx_recorder` opens in default `books` mode:
/// fast (`bbo-tbt`, `trades`) and deep (`books`), pacing each step a
/// millisecond apart.
async fn paced_split_socket(
    steps: Vec<Vec<(bool, JsonValue)>>,
) -> (String, crate::latency_bench::SendTimes) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let sends = crate::latency_bench::SendTimes::default();
    let kept = sends.clone();
    let venue = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    std::thread::spawn(move || {
        venue.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let mut fast_ws = None;
            let mut deep_ws = None;
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let sub = socket.next().await.unwrap().unwrap().into_text().unwrap();
                if sub.contains(r#""channel":"books""#) {
                    deep_ws = Some(socket);
                } else {
                    fast_ws = Some(socket);
                }
            }
            let (mut fast_ws, mut deep_ws) = (fast_ws.unwrap(), deep_ws.unwrap());
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(1));
            for step in steps {
                tick.tick().await;
                for (is_fast, message) in step {
                    let text = message.to_string();
                    kept.lock().unwrap().push(now_timestamp_ns().unwrap());
                    let target = if is_fast { &mut fast_ws } else { &mut deep_ws };
                    target.send(Message::Text(text.into())).await.unwrap();
                }
            }
            let _ = fast_ws.send(Message::Close(None)).await;
            let _ = deep_ws.send(Message::Close(None)).await;
            while fast_ws.next().await.is_some() {}
        })
    });
    (url, sends)
}

#[test]
#[ignore = "benchmark"]
fn okx_recorder_latency() {
    let steps = stream(7);
    let sent: usize = steps.iter().map(Vec::len).sum();
    let runtime = crate::latency_bench::bench_runtime();
    let (nats_url, latencies) = fake_nats();
    let (socket, sends) = runtime.block_on(paced_split_socket(steps));
    with_okx_vars(
        &runtime,
        "okx_latency_bench",
        &["BTC-USDT"],
        &socket,
        Some("spot"),
        &bench_vars(&nats_url),
        |_| {
            // The socket closes once the stream is sent, which ends the
            // recorder with an error.
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    report(sent, &latencies, Some(&sends));
}
