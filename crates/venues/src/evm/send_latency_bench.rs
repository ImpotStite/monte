//! Where an on-chain send's time goes between the strategy enqueueing an order
//! (just after `decision_ts`) and its send starting (`send_start_ts`), step by
//! step. Ignored; run in release with
//! `cargo test --release -p monte-venues send_latency -- --ignored --nocapture`.
//!
//! Each iteration sleeps first, so threads are idle when work arrives, as they
//! are between a live strategy's actions.

use super::signer::{Eip1559Transaction, EvmLocalSigner};
use super::sync_send::{SendOutcome, SignedTransaction, SyncSender};
use crate::evm::abi::{encode_call, uint_word};
use crate::evm::nonce::NonceSequence;
use crate::mock_rpc::mock_rpc;
use crate::worker::now_timestamp_ns;
use serde_json::{Value, json};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const ITERATIONS: usize = 300;
const IDLE: Duration = Duration::from_millis(2);
const SEND_THREAD_STACK: usize = 256 * 1024;
const BENCH_GAS_LIMIT: u64 = 500_000;

fn report(step: &str, mut micros: Vec<f64>) {
    micros.sort_by(f64::total_cmp);
    let at = |p: f64| micros[((micros.len() - 1) as f64 * p) as usize];
    println!(
        "{step:<44} p50 {:>7.1} us  p90 {:>7.1}  p99 {:>7.1}  max {:>7.1}",
        at(0.5),
        at(0.9),
        at(0.99),
        micros[micros.len() - 1]
    );
}

fn signer() -> EvmLocalSigner {
    EvmLocalSigner::from_private_key_hex(
        "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
    )
    .unwrap()
}

fn encode_order_call(id: u64) -> Vec<u8> {
    encode_call(
        "replaceOrder(uint256,uint256,uint256)",
        &[
            uint_word(id.into()),
            uint_word(61_346_000),
            uint_word(20_000),
        ],
    )
}

fn transaction(nonce: u64, data: Vec<u8>) -> Eip1559Transaction {
    Eip1559Transaction {
        chain_id: 143,
        nonce,
        max_priority_fee_per_gas: 2_000_000_000,
        max_fee_per_gas: 120_000_000_000,
        gas_limit: BENCH_GAS_LIMIT,
        to: [0x34; 20],
        value: 0,
        data,
    }
}

/// Time `run`, after sleeping first when `idle`, so the thread's caches and
/// core have gone cold as a live venue's have between actions.
fn time(step: &str, idle: bool, mut run: impl FnMut(usize)) {
    let micros = (0..ITERATIONS)
        .map(|i| {
            if idle {
                thread::sleep(IDLE);
            }
            let start = Instant::now();
            run(i);
            start.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    report(step, micros);
}

#[test]
#[ignore = "benchmark"]
fn send_latency() {
    let signer = signer();
    // The precomputed tables load on the first signature.
    signer.sign_eip1559(&transaction(0, vec![0])).unwrap();

    time("encode replaceOrder calldata", false, |i| {
        std::hint::black_box(encode_order_call(i as u64));
    });
    let data = encode_order_call(1);
    time("sign EIP-1559 (RLP, keccak, secp256k1)", false, |i| {
        std::hint::black_box(
            signer
                .sign_eip1559(&transaction(i as u64, data.clone()))
                .unwrap(),
        );
    });
    time("sign EIP-1559 after the thread idled", true, |i| {
        std::hint::black_box(
            signer
                .sign_eip1559(&transaction(i as u64, data.clone()))
                .unwrap(),
        );
    });
    let raw = signer.sign_eip1559(&transaction(1, data.clone())).unwrap();
    time("hash and hex the signed transaction", false, |i| {
        std::hint::black_box(SignedTransaction::new(raw.clone(), i as u64, 1));
    });

    // A fresh send thread: spawn until its first instruction.
    let mut micros = Vec::new();
    for _ in 0..ITERATIONS {
        thread::sleep(IDLE);
        let (tx, rx) = mpsc::channel();
        let start = Instant::now();
        thread::Builder::new()
            .stack_size(SEND_THREAD_STACK)
            .spawn(move || tx.send(Instant::now()).unwrap())
            .unwrap();
        let running = rx.recv().unwrap();
        micros.push(running.duration_since(start).as_secs_f64() * 1e6);
    }
    report("spawn a send thread until it runs", micros);

    // An idle thread blocked on a queue, as the venue worker waits.
    let (tx, rx) = mpsc::sync_channel::<Instant>(16);
    let (woke_tx, woke_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        while let Ok(sent) = rx.recv_timeout(Duration::from_millis(250)) {
            woke_tx.send(sent.elapsed().as_secs_f64() * 1e6).unwrap();
        }
    });
    let mut micros = Vec::new();
    for _ in 0..ITERATIONS {
        thread::sleep(IDLE);
        tx.try_send(Instant::now()).unwrap();
        micros.push(woke_rx.recv().unwrap());
    }
    drop(tx);
    waiter.join().unwrap();
    report("wake an idle thread through a queue", micros);

    // Enqueue to send start through a worker thread, as a live venue runs it.
    let reply = json!({"result": {"status": "0x1"}});
    let (url, server) = mock_rpc(vec![("eth_sendRawTransactionSync", reply); ITERATIONS]);
    let sender = SyncSender::new("Bench", &url, NonceSequence::starting_at(0)).unwrap();
    let (command_tx, command_rx) = mpsc::sync_channel::<u64>(16);
    let (timing_tx, timing_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        let signer = self::signer();
        while let Ok(enqueued) = command_rx.recv() {
            let received = now_timestamp_ns();
            let data = encode_order_call(enqueued);
            let nonce = sender.next_nonce(|| Ok::<_, ()>(0)).unwrap();
            let raw = signer.sign_eip1559(&transaction(nonce, data)).unwrap();
            let signed = SignedTransaction::new(raw, nonce, 1);
            let handed_off = now_timestamp_ns();
            let timing_tx = timing_tx.clone();
            sender
                .send::<Value>(signed, String::new(), move |outcome, timing| {
                    assert!(matches!(outcome, SendOutcome::Receipt(..)));
                    let start = timing.send_start_ts.unwrap();
                    timing_tx
                        .send([enqueued, received, handed_off, start])
                        .unwrap();
                })
                .unwrap();
        }
    });
    let mut steps = Vec::new();
    for _ in 0..ITERATIONS {
        // Longer than the mock server's accept poll, so each send has returned.
        thread::sleep(Duration::from_millis(8));
        command_tx.try_send(now_timestamp_ns()).unwrap();
        steps.push(timing_rx.recv().unwrap());
    }
    drop(command_tx);
    worker.join().unwrap();
    server.join().unwrap();
    let between = |from: usize, to: usize| -> Vec<f64> {
        steps
            .iter()
            .map(|s| s[to].saturating_sub(s[from]) as f64 / 1e3)
            .collect()
    };
    report("end to end: wake the venue worker", between(0, 1));
    report("end to end: build, nonce, sign, hash", between(1, 2));
    report("end to end: hand to a send thread", between(2, 3));
    report("end to end: enqueue to send start", between(0, 3));
}
