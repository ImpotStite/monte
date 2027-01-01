use super::kuru_live::KuruLiveSafetyVenue;
use super::live::{between_messages, tests::quoting_strategy_runtime};
use super::*;
use monte_execution::{ExecutionLimits, FundingPayment, GuardedExecutionVenue};
use std::sync::{Arc, Mutex};

const KURU2: &str = "KURU2.CBBTCUSDC";
const CRYSTAL: &str = "CRYSTAL.WBTCUSDC";

/// A venue that records each batch it is sent and answers from outside the
/// loop, as a worker thread does.
#[derive(Clone, Default)]
struct FakeVenue(Arc<Mutex<FakeVenueState>>);

#[derive(Default)]
struct FakeVenueState {
    batches: Vec<Vec<InternalOrderId>>,
    cancel_all_calls: Vec<Vec<InternalOrderId>>,
    submitted: Vec<InternalOrderId>,
    canceled: Vec<InternalOrderId>,
    events: Vec<OrderEvent>,
    funding: Vec<FundingPayment>,
    failure: Option<ExecutionError>,
    /// Refuse every batch, having sent nothing.
    refuse_batches: bool,
    defers: bool,
}

impl FakeVenue {
    fn state(&self) -> std::sync::MutexGuard<'_, FakeVenueState> {
        self.0.lock().unwrap()
    }

    fn slot(&self, label: &'static str) -> LiveVenueSlot {
        LiveVenueSlot::Test {
            label,
            venue: Box::new(self.clone()),
        }
    }

    /// Accept every order submitted so far.
    fn accept_all(&self) {
        let mut state = self.state();
        let accepted = state
            .submitted
            .iter()
            .enumerate()
            .map(|(index, id)| OrderEvent::Accepted {
                timestamp: now_timestamp_ns(),
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(format!("{id}-{index}")),
                transaction_hash: None,
            })
            .collect::<Vec<_>>();
        state.events.extend(accepted);
    }
}

impl TestVenue for FakeVenue {}

impl ExecutionVenue for FakeVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.state().submitted.push(request.internal_order_id);
        Ok(())
    }

    /// Every cancel succeeds at once, as a venue's acknowledgement.
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let mut state = self.state();
        state.events.push(OrderEvent::CancelAccepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: request.internal_order_id.clone(),
            transaction_hash: None,
        });
        state.canceled.push(request.internal_order_id);
        Ok(())
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        if self.state().refuse_batches {
            return Err(ExecutionError::new("rpc down").into());
        }
        self.state().batches.push(
            requests
                .iter()
                .map(|request| request.internal_order_id().clone())
                .collect(),
        );
        for request in requests {
            self.send(request.clone())?;
        }
        Ok(())
    }

    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        if self.state().refuse_batches {
            return Err(ExecutionError::new("rpc down").into());
        }
        let ids: Vec<InternalOrderId> = cancels
            .iter()
            .map(|cancel| cancel.internal_order_id.clone())
            .collect();
        self.state().cancel_all_calls.push(ids);
        for cancel in cancels {
            self.cancel(cancel)?;
        }
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        std::mem::take(&mut self.state().events)
    }

    fn poll_funding(&mut self) -> Vec<FundingPayment> {
        std::mem::take(&mut self.state().funding)
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.state().defers
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}

fn submit(instrument: &str, id: &str) -> OrderRequest {
    OrderRequest::Submit(SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: monte_core::ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side: monte_core::Side::Buy,
        price: 1.0,
        quantity: 1.0,
        order_type: monte_core::OrderType::Limit,
        time_in_force: monte_core::TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
    })
}

fn ids(values: &[&str]) -> Vec<InternalOrderId> {
    values.iter().map(|id| InternalOrderId::from(*id)).collect()
}

fn two_venues(kuru2: &FakeVenue, crystal: &FakeVenue) -> MultiLiveVenue {
    MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), kuru2.slot("kuru")),
        (InstrumentId::from(CRYSTAL), crystal.slot("crystal")),
    ])
    .unwrap()
}

/// Each venue is sent only its own requests, as one batch in the order the
/// strategy made them, so KURU2 can still pack a cycle into one transaction.
#[test]
fn a_batch_reaches_each_venue_as_its_own_batch_in_order() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    venue
        .send_batch(&[
            submit(KURU2, "k1"),
            submit(CRYSTAL, "p1"),
            submit(KURU2, "k2"),
            submit(CRYSTAL, "p2"),
        ])
        .unwrap();
    venue.send_batch(&[submit(CRYSTAL, "p3")]).unwrap();

    assert_eq!(kuru2.state().batches, vec![ids(&["k1", "k2"])]);
    assert_eq!(
        crystal.state().batches,
        vec![ids(&["p1", "p2"]), ids(&["p3"])]
    );
    assert_eq!(venue.venue_label(), "kuru+crystal");
}

/// Funding settles on each venue's own account, and all of it reaches the
/// strategy through the wrappers.
#[test]
fn funding_is_polled_from_every_venue() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let payment = |instrument, quote| FundingPayment {
        instrument: InstrumentId::from(instrument),
        quote,
        timestamp: 1,
    };
    kuru2.state().funding.push(payment(KURU2, -0.5));
    crystal.state().funding.push(payment(CRYSTAL, 0.25));
    let mut venue = GuardedExecutionVenue::new(
        two_venues(&kuru2, &crystal),
        "Test",
        ExecutionLimits::default(),
    );

    assert_eq!(
        venue.poll_funding(),
        vec![payment(KURU2, -0.5), payment(CRYSTAL, 0.25)]
    );
    assert!(venue.poll_funding().is_empty());
}

/// One venue refusing its batch does not keep the other's from going out,
/// and the error names every request that did, so the runner keeps their
/// records.
#[test]
fn a_refused_batch_still_sends_the_other_venues_requests() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    kuru2.state().refuse_batches = true;
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[submit(KURU2, "k1"), submit(CRYSTAL, "p1")])
        .unwrap_err();

    assert_eq!(error.error.message(), "rpc down");
    assert_eq!(error.sent_internal_order_ids, ids(&["p1"]));
    assert_eq!(crystal.state().batches, vec![ids(&["p1"])]);
}

/// A cycle on one instrument reaches its venue as it came, and the other
/// venue is sent nothing, not an empty batch. A failure passes through with
/// the venue's own account of what went out.
#[test]
fn a_one_instrument_cycle_reaches_only_its_venue() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    venue
        .send_batch(&[submit(CRYSTAL, "p1"), submit(CRYSTAL, "p2")])
        .unwrap();
    venue.send_batch(&[]).unwrap();

    assert_eq!(crystal.state().batches, vec![ids(&["p1", "p2"])]);
    assert!(kuru2.state().batches.is_empty());

    crystal.state().refuse_batches = true;
    let error = venue.send_batch(&[submit(CRYSTAL, "p3")]).unwrap_err();
    assert_eq!(error.error.message(), "rpc down");
    assert!(error.sent_internal_order_ids.is_empty());
}

/// When the second venue refuses its part of a mixed cycle, the first
/// venue's requests are still named as sent.
#[test]
fn a_later_venues_failure_names_the_earlier_venues_requests_as_sent() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    crystal.state().refuse_batches = true;
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[
            submit(CRYSTAL, "p1"),
            submit(KURU2, "k1"),
            submit(KURU2, "k2"),
        ])
        .unwrap_err();

    assert_eq!(error.sent_internal_order_ids, ids(&["k1", "k2"]));
}

/// A request for an instrument no venue trades is refused, not guessed at.
#[test]
fn a_request_for_an_untraded_instrument_is_refused() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[submit(KURU2, "k1"), submit("CRYSTAL.MONUSDC", "c1")])
        .unwrap_err();

    assert!(
        error
            .error
            .message()
            .contains("no venue trades CRYSTAL.MONUSDC")
    );
    assert!(kuru2.state().batches.is_empty(), "nothing is sent");
}

#[test]
fn each_instrument_has_one_venue_and_venues_agree_on_action_timing() {
    let (a, b) = (FakeVenue::default(), FakeVenue::default());
    let error = MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), a.slot("a")),
        (InstrumentId::from(KURU2), b.slot("b")),
    ])
    .err()
    .unwrap();
    assert!(
        error.to_string().contains("traded by two venues"),
        "{error}"
    );

    b.state().defers = true;
    let error = MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), a.slot("a")),
        (InstrumentId::from(CRYSTAL), b.slot("b")),
    ])
    .err()
    .unwrap();
    assert!(error.to_string().contains("action timing"), "{error}");
}

/// A failed venue is named, so the operator knows which one stopped the run.
#[test]
fn a_venue_failure_names_the_venue() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    crystal.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue.check_health().unwrap_err();

    assert_eq!(error.message(), "crystal: nonce moved under the venue");
}

/// One venue alone fails its shutdown as it always has: nothing else is left
/// to drain.
#[test]
fn one_venue_alone_still_fails_its_shutdown() {
    let kuru2 = FakeVenue::default();
    kuru2.state().failure = Some(ExecutionError::new("worker died"));
    let mut venue =
        MultiLiveVenue::new(vec![(InstrumentId::from(KURU2), kuru2.slot("kuru"))]).unwrap();

    venue.begin_shutdown();

    assert_eq!(venue.check_health().unwrap_err().message(), "worker died");
    assert!(venue.failed_venues().is_empty());
}

/// The strategy quotes on both venues, one venue's worker dies, and the run
/// stops: the other venue's quotes are still canceled, and the shutdown fails
/// naming the venue that left its orders resting.
#[test]
fn a_failed_venue_does_not_keep_the_others_quotes_resting_at_shutdown() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut runtime = quoting_strategy_runtime(
        two_venue_config_json(),
        two_venues(&kuru2, &crystal),
        &[KURU2, CRYSTAL, "COINBASE.BTCUSD"],
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let kuru2_quotes = kuru2.state().submitted.clone();
    let crystal_quotes = crystal.state().submitted.clone();
    assert!(
        !kuru2_quotes.is_empty() && !crystal_quotes.is_empty(),
        "both venues quote"
    );
    kuru2.accept_all();
    crystal.accept_all();
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(
        runtime.open_order_count(),
        kuru2_quotes.len() + crystal_quotes.len()
    );

    crystal.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let error = between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    let mut canceled = kuru2.state().canceled.clone();
    canceled.sort();
    let mut expected = kuru2_quotes.clone();
    expected.sort();
    assert_eq!(canceled, expected, "every KURU2 quote is canceled");
    assert!(
        crystal.state().canceled.is_empty(),
        "the failed venue is sent nothing"
    );
    assert_eq!(runtime.open_order_count(), crystal_quotes.len());
    let message = error.to_string();
    assert!(
        message.contains("crystal: nonce moved under the venue"),
        "{message}"
    );
    assert!(
        message.contains("graceful shutdown failed")
            && message.contains("failed_venues=[crystal(nonce moved under the venue)]"),
        "{message}"
    );
}

/// The live strategy's config across both venues: what `live_runtime` builds
/// the strategy from, with each venue's key named.
fn two_venue_config_json() -> &'static str {
    r#"
    {
      "strategy_id": "Strategy:test",
      "venues": [
        {
          "type": "Kuru2",
          "instrument": "KURU2.CBBTCUSDC",
          "tick_size": 0.1,
          "market_address": "0xmarket",
          "order_entry": "direct",
          "private_key_env": "KURU2_PRIVATE_KEY"
        },
        {
          "type": "Crystal",
          "instrument": "CRYSTAL.WBTCUSDC",
          "tick_size": 0.1,
          "market_address": "0xcrystal",
          "deposited_balances": false,
          "private_key_env": "CRYSTAL_PRIVATE_KEY"
        }
      ],
      "strategy": {
        "actors": [
          {
            "id": "Quoter:kuru2",
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "KURU2.CBBTCUSDC",
            "quantity": 0.0002,
            "iterations_widen": 4,
            "iterations_max": 6,
            "baseline_edge_bps": 4,
            "prop_skew_entry": 0.15,
            "prop_skew_exit": 0.05,
            "prop_maintain": 0.4,
            "post_only": true,
            "price_change_mode": "cancel_and_submit"
          },
          {
            "id": "Quoter:crystal",
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "CRYSTAL.WBTCUSDC",
            "quantity": 0.0002,
            "iterations_widen": 4,
            "iterations_max": 6,
            "baseline_edge_bps": 5,
            "prop_skew_entry": 0.15,
            "prop_skew_exit": 0.075,
            "prop_maintain": 0.2,
            "post_only": true,
            "price_change_mode": "modify"
          }
        ],
        "signals": [
          {"id": "Midpoint:fair", "type": "Midpoint", "instrument": "COINBASE.BTCUSD"}
        ],
        "feeds": [
          {"instrument": "KURU2.CBBTCUSDC"},
          {"instrument": "CRYSTAL.WBTCUSDC"},
          {"instrument": "COINBASE.BTCUSD"}
        ],
        "pnl_mark_signal": "Midpoint:fair",
        "pnl_monitor_params": {
          "drawdown_reduce": 10,
          "drawdown_shutdown": 20
        }
      }
    }
    "#
}

/// A two-venue strategy validates and dry-runs with neither venue reachable
/// nor either key set.
#[test]
fn a_two_venue_config_validates_and_dry_runs_offline() {
    let dir = crate::bot::tests::test_dir("multi-venue-dry-run");
    let mut runtime: serde_json::Value = serde_json::from_str(two_venue_config_json()).unwrap();
    let strategy = runtime.as_object_mut().unwrap().remove("strategy").unwrap();
    let (config, strategy_path) = (dir.join("runtime.json"), dir.join("strategy.json"));
    fs::write(&config, runtime.to_string()).unwrap();
    fs::write(&strategy_path, strategy.to_string()).unwrap();
    for (mode, expected) in [
        ("--validate-only", "valid runtime config"),
        ("--dry-run", "dry-run runtime assembled"),
    ] {
        let output = crate::bot::run([
            "--config".to_owned(),
            config.to_string_lossy().into_owned(),
            "--strategy".to_owned(),
            strategy_path.to_string_lossy().into_owned(),
            mode.to_owned(),
        ])
        .unwrap();
        assert!(output.starts_with(expected), "{mode}: {output}");
    }
}

/// Two key names holding one key are judged as one key: a KURU2 venue
/// through Relay sends no transaction, so it may share Crystal's key, while a
/// direct one would take Crystal's nonces and is refused before startup.
#[test]
fn venues_sharing_a_key_are_refused_only_where_their_nonces_collide() {
    // A well-known test key, never funded.
    const KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    // Names only this test reads.
    unsafe {
        std::env::set_var("MULTI_VENUE_TEST_KEY_A", KEY);
        std::env::set_var("MULTI_VENUE_TEST_KEY_B", KEY);
    }
    let config = |order_entry: &str| {
        let json = two_venue_config_json()
            .replace("KURU2_PRIVATE_KEY", "MULTI_VENUE_TEST_KEY_A")
            .replace("CRYSTAL_PRIVATE_KEY", "MULTI_VENUE_TEST_KEY_B")
            .replace(
                r#""order_entry": "direct""#,
                &format!(r#""order_entry": "{order_entry}", "account_id": 12"#),
            );
        RuntimeConfig::from_json(&json).unwrap()
    };

    refuse_shared_signers(&config("relay")).unwrap();
    let error = refuse_shared_signers(&config("direct"))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains(
            "Kuru2 (MULTI_VENUE_TEST_KEY_A) and Crystal (MULTI_VENUE_TEST_KEY_B) sign with the \
             same key"
        ),
        "{error}"
    );
}

#[test]
fn hyperliquid_distinct_api_wallets_cannot_share_a_vault_balance() {
    use serde_json::json;
    const VAULT: &str = "0x076c54ad0d44620723cf7a3280455a09382478bb";
    let venue = |n: usize, coin: &str| {
        let key = format!("MULTI_VENUE_HL_TEST_KEY_{n}");
        // Distinct test keys under names only this test reads.
        unsafe { std::env::set_var(&key, format!("0x{n:064x}")) };
        json!({"type": "Hyperliquid", "instrument": format!("HYPERLIQUID.{coin}USDCP"),
               "native_id": coin, "tick_size": 1, "leverage": 5,
               "private_key_env": key, "vault_address": VAULT})
    };
    let json = two_venue_config_json()
        .replace(KURU2, "HYPERLIQUID.ETHUSDCP")
        .replace(CRYSTAL, "HYPERLIQUID.BTCUSDCP");
    let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
    config["venues"] = json!([venue(1, "ETH"), venue(2, "BTC")]);
    let config = RuntimeConfig::from_json(&config.to_string()).unwrap();
    let error = refuse_shared_signers(&config).unwrap_err().to_string();
    assert!(
        error.contains(&format!("share one balance (vault_address {VAULT})")),
        "{error}"
    );
    assert!(!error.contains("nonce"), "{error}");
}

/// A Lighter API key, 32 bytes for ECDSA or 40 for Schnorr, is told apart by its
/// account and index, not an Ethereum address. Beside another venue it starts,
/// and two venues signing with one key are still refused.
#[test]
fn a_lighter_venue_runs_beside_another_but_not_on_the_same_api_key() {
    use serde_json::json;
    for key_bytes in [32, 40] {
        // Names only this test reads.
        unsafe {
            std::env::set_var("MULTI_VENUE_LIGHTER_TEST_EVM", format!("0x{:064x}", 7));
            std::env::set_var("MULTI_VENUE_LIGHTER_TEST_KEY_A", "07".repeat(key_bytes));
            std::env::set_var("MULTI_VENUE_LIGHTER_TEST_KEY_B", "07".repeat(key_bytes));
        }
        let lighter = |coin: &str, market_index: i64, env: &str| {
            json!({"type": "Lighter", "instrument": format!("LIGHTER.{coin}USDCP"), "tick_size": 0.1,
                   "market_index": market_index, "account_index": 7, "api_key_index": 5,
                   "private_key_env": format!("MULTI_VENUE_LIGHTER_TEST_{env}")})
        };
        let json = two_venue_config_json()
            .replace("KURU2_PRIVATE_KEY", "MULTI_VENUE_LIGHTER_TEST_EVM")
            .replace(CRYSTAL, "LIGHTER.BTCUSDCP")
            .replace(r#""modify""#, r#""cancel_and_submit""#);
        let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
        config["venues"][1] = lighter("BTC", 1, "KEY_A");
        refuse_shared_signers(&RuntimeConfig::from_json(&config.to_string()).unwrap()).unwrap();

        let json = config.to_string().replace(KURU2, "LIGHTER.ETHUSDCP");
        let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
        config["venues"][0] = lighter("ETH", 0, "KEY_B");
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();
        let error = refuse_shared_signers(&config).unwrap_err().to_string();
        assert!(error.contains("sign with the same key"), "{error}");
    }
}

/// An Arcus position and collateral belong to a wallet's subaccount, and one
/// API key's timestamps may not repeat, so venues can share neither.
#[test]
fn arcus_venues_need_their_own_subaccount_and_api_key() {
    use serde_json::json;
    const OWNER: &str = "0x00000000000000000000000000000000000000aa";
    // Names only this test reads.
    for (n, key) in [("A", 1), ("B", 2), ("COPY_OF_A", 1)] {
        unsafe { std::env::set_var(format!("MULTI_VENUE_ARCUS_{n}"), format!("{key:064x}")) };
    }
    let check = |keys: [&str; 2], indexes: [u8; 2]| {
        let venue = |n: usize, coin: &str| {
            json!({"type": "Arcus", "instrument": format!("ARCUS.{coin}USDGP"), "tick_size": 0.1,
                   "market": format!("{coin}-USD"), "account_address": OWNER,
                   "account_index": indexes[n],
                   "private_key_env": format!("MULTI_VENUE_ARCUS_{}", keys[n])})
        };
        let json = two_venue_config_json()
            .replace(KURU2, "ARCUS.ETHUSDGP")
            .replace(CRYSTAL, "ARCUS.BTCUSDGP")
            .replace(r#""modify""#, r#""cancel_and_submit""#);
        let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
        config["venues"] = json!([venue(0, "ETH"), venue(1, "BTC")]);
        let config = RuntimeConfig::from_json(&config.to_string()).unwrap();
        refuse_shared_signers(&config).map_err(|error| error.to_string())
    };

    check(["A", "B"], [0, 1]).unwrap();
    let error = check(["A", "B"], [0, 0]).unwrap_err();
    assert!(error.contains(&format!("arcus-{OWNER}-0")), "{error}");
    assert!(error.contains("Arcus (account_address)"), "{error}");
    let error = check(["A", "COPY_OF_A"], [0, 1]).unwrap_err();
    assert!(
        error.contains("Arcus (MULTI_VENUE_ARCUS_COPY_OF_A)"),
        "{error}"
    );
}

/// Two Bitget perpetuals of one strategy whose API keys trade `uids`, on a fake
/// REST API that names each key's account and keeps every request line.
fn two_bitget_venues(uids: [&'static str; 2]) -> (RuntimeConfig, Arc<Mutex<Vec<String>>>) {
    use serde_json::json;
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let rest_url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let lines = BufReader::new(stream.try_clone().unwrap()).lines();
            let head = lines.map(Result::unwrap);
            let head: Vec<_> = head.take_while(|line| !line.is_empty()).collect();
            let second = head.join("\n").contains(": BITGET_TEST_KEY_1");
            seen.lock().unwrap().push(head[0].clone());
            let account = json!({"uid": uids[usize::from(second)]});
            let body = json!({"code": "00000", "data": account}).to_string();
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", body.len());
            let _ = write!(stream, "{head}Connection: close\r\n\r\n{body}");
        }
    });
    let venue = |n: usize, symbol: &str| {
        let key = format!("BITGET_TEST_KEY_{n}");
        // Names only these tests read.
        unsafe { std::env::set_var(&key, &key) };
        json!({"type": "Bitget", "instrument": format!("BITGET.{symbol}P"), "symbol": symbol,
               "tick_size": 0.1, "leverage": 5, "set_leverage_at_startup": true,
               "rest_url": rest_url, "api_key_env": key, "api_secret_env": key,
               "api_passphrase_env": key})
    };
    let json = two_venue_config_json()
        .replace(KURU2, "BITGET.ETHUSDTP")
        .replace(CRYSTAL, "BITGET.BTCUSDTP")
        .replace(r#""modify""#, r#""cancel_and_submit""#);
    let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
    config["venues"] = json!([venue(0, "ETHUSDT"), venue(1, "BTCUSDT")]);
    let config = RuntimeConfig::from_json(&config.to_string());
    (config.unwrap(), requests)
}

/// All Bitget sees is each key's account read: no leverage is set, no order
/// cancelled, and no dead-man switch armed.
#[test]
fn two_bitget_venues_on_one_account_are_refused_before_either_changes_anything() {
    let reads = ["GET /api/v3/account/settings HTTP/1.1"; 2];
    let (config, requests) = two_bitget_venues(["shared", "shared"]);
    let sink = RuntimePostTradeSink::disconnected();
    let signals = monte_signals::SignalRegistry::with_builtins();
    let error = live_runtime(&config, sink, 0, &signals, false).err();
    let error = error.expect("refused").to_string();
    assert!(error.contains("2 Bitget venues trade one account (shared)"));
    assert_eq!(*requests.lock().unwrap(), reads);

    let (config, requests) = two_bitget_venues(["one", "two"]);
    refuse_shared_signers(&config).unwrap();
    assert_eq!(*requests.lock().unwrap(), reads);
}

fn cancel_order_req(instrument: &str, id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: monte_core::ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side: monte_core::Side::Buy,
    }
}

#[test]
fn multi_venue_forwards_cancel_all_natively_instead_of_send_batch() {
    const UNIV4: &str = "UNIV4.143.MONUSDC_500";
    let (univ4, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = MultiLiveVenue::new(vec![
        (InstrumentId::from(UNIV4), univ4.slot("univ4")),
        (InstrumentId::from(CRYSTAL), crystal.slot("crystal")),
    ])
    .unwrap();

    venue
        .send_shutdown_cancels(&[
            OrderRequest::Cancel(cancel_order_req(UNIV4, "u1")),
            OrderRequest::Cancel(cancel_order_req(UNIV4, "u2")),
            OrderRequest::Cancel(cancel_order_req(CRYSTAL, "c1")),
        ])
        .unwrap();

    assert_eq!(
        univ4.state().cancel_all_calls,
        vec![ids(&["u1", "u2"])],
        "UNIV4 must receive one native cancel_all call"
    );
    assert!(
        univ4.state().batches.is_empty(),
        "UNIV4 must not fall back to send_batch"
    );
    assert_eq!(crystal.state().batches, vec![ids(&["c1"])]);
    assert!(crystal.state().cancel_all_calls.is_empty());

    // Direct mixed-venue cancel_all during shutdown sets aside a failing venue
    // while still forwarding native cancel_all to the healthy venue.
    univ4.state().cancel_all_calls.clear();
    crystal.state().refuse_batches = true;
    venue.begin_shutdown();
    venue
        .cancel_all(vec![
            cancel_order_req(CRYSTAL, "c2"),
            cancel_order_req(UNIV4, "u3"),
        ])
        .unwrap();
    assert_eq!(univ4.state().cancel_all_calls, vec![ids(&["u3"])]);
    assert_eq!(venue.failed_venues(), vec!["crystal(rpc down)"]);
}

#[test]
fn worker_venue_runs_shutdown_sweep_when_cancels_outlast_grace() {
    use crate::worker_venue::guard;
    use monte_venues::clmm::abi::{ClmmTarget, LIMIT_PLACED_SIG};
    use monte_venues::clmm::live::{ClmmLiveSettings, spawn_clmm_live_venue};
    use monte_venues::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
    use monte_venues::evm::abi::{event_topic_hex, int_word, uint_word};
    use monte_venues::evm::hex::{address_hex, hex_data};
    use monte_venues::evm::transport::{ChainLog, ChainReceipt, ChainTransport};
    use monte_venues::univ4::PoolKey;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const UNIV4_INST: &str = "UNIV4.143.MONUSDC_500";
    const EXECUTOR: [u8; 20] = [0x22; 20];
    const POOL_MANAGER: [u8; 20] = [0x33; 20];

    struct SlowCancelTransport {
        pool_hash_hex: String,
        sent: Arc<Mutex<Vec<String>>>,
        receipts: Vec<ChainReceipt>,
        next_tx: u64,
        place_confirmed: bool,
    }

    impl ChainTransport for SlowCancelTransport {
        fn send(&mut self, _data: Vec<u8>, _gas_limit: u64) -> Result<String, ExecutionError> {
            self.next_tx += 1;
            let hash = format!("0x{:064x}", self.next_tx);
            self.sent.lock().unwrap().push(hash.clone());
            // Confirm only the first LimitPlaced so the order rests; hold back
            // cancel receipts so shutdown grace expires with an open order.
            if !self.place_confirmed {
                self.place_confirmed = true;
                let mut data = Vec::new();
                for word in [
                    int_word(-323_280),
                    int_word(-323_220),
                    uint_word(1_000_000),
                    uint_word(0),
                    uint_word(2_500_000),
                ] {
                    data.extend_from_slice(&word);
                }
                self.receipts.push(ChainReceipt {
                    transaction_hash: hash.clone(),
                    timestamp: now_timestamp_ns(),
                    success: true,
                    out_of_gas: false,
                    logs: vec![ChainLog {
                        address: address_hex(&EXECUTOR),
                        topics: vec![
                            event_topic_hex(LIMIT_PLACED_SIG),
                            self.pool_hash_hex.clone(),
                            hex_data(uint_word(1)),
                        ],
                        data: hex_data(data),
                        log_index: "0x0".to_owned(),
                        removed: false,
                    }],
                });
            }
            Ok(hash)
        }

        fn poll(&mut self) -> Result<Vec<ChainReceipt>, ExecutionError> {
            Ok(std::mem::take(&mut self.receipts))
        }
    }

    let params = ClmmPoolParams {
        instrument: InstrumentId::from(UNIV4_INST),
        chain_id: 143,
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0; 20],
                currency1: [0x44; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 500,
        protocol_fee: 0,
        tick_spacing: 10,
        range_tick_spacings: 1,
        inverted: false,
    };
    let sent = Arc::new(Mutex::new(Vec::new()));
    let sweeps = Arc::new(AtomicUsize::new(0));
    let sweeps_hook = Arc::clone(&sweeps);
    let clmm = ClmmExecutionVenue::new(
        SlowCancelTransport {
            pool_hash_hex: params.target.pool_key_hash_hex(),
            sent: Arc::clone(&sent),
            receipts: Vec::new(),
            next_tx: 0,
            place_confirmed: false,
        },
        params.clone(),
    )
    .unwrap()
    .with_fatal_sweep(Box::new(move |_| {
        sweeps_hook.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }));
    let worker = spawn_clmm_live_venue(
        "UNIV4",
        "test-univ4-sweep",
        clmm,
        ClmmLiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 5,
        },
    )
    .unwrap();
    let multi = MultiLiveVenue::new(vec![(
        InstrumentId::from(UNIV4_INST),
        LiveVenueSlot::Worker(Box::new(guard(worker, None, None))),
    )])
    .unwrap();

    let config_json = r#"
    {
      "strategy_id": "Strategy:test",
      "venues": [
        {
          "type": "Univ4",
          "instrument": "UNIV4.143.MONUSDC_500",
          "currency0": "0x0000000000000000000000000000000000000000",
          "currency1": "0x4444444444444444444444444444444444444444",
          "fee": 500,
          "tick_spacing": 10,
          "tick_size": 0.0001,
          "executor_address": "0x2222222222222222222222222222222222222222"
        }
      ],
      "strategy": {
        "actors": [
          {
            "id": "Quoter:u4",
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "UNIV4.143.MONUSDC_500",
            "quantity": 10.0,
            "iterations_widen": 2,
            "iterations_max": 4,
            "baseline_edge_bps": 10,
            "prop_skew_entry": 0.1,
            "prop_skew_exit": 0.05,
            "prop_maintain": 0.4,
            "post_only": true,
            "price_change_mode": "modify"
          }
        ],
        "signals": [
          {"id": "Midpoint:fair", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
        ],
        "feeds": [
          {"instrument": "UNIV4.143.MONUSDC_500"},
          {"instrument": "COINBASE.MONUSD"}
        ],
        "pnl_mark_signal": "Midpoint:fair",
        "pnl_monitor_params": {
          "drawdown_reduce": 10,
          "drawdown_shutdown": 20
        }
      }
    }
    "#;
    let config = RuntimeConfig::from_json(config_json).unwrap();
    let engine = build_strategy_engine_starting_at(
        &config,
        &SignalRegistry::with_builtins(),
        0,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut runtime = LiveRuntime::new(
        StrategyRunner::new(engine, multi, RuntimePostTradeSink::disconnected()),
        &config,
        Duration::from_millis(25),
    )
    .unwrap();
    runtime.apply_initial_mode(Some(monte_strategy::StrategyMode::Normal));

    // Place a resting order directly through the runner so it lands on the worker.
    let intents = vec![monte_actors::OrderIntent::SubmitLimit {
        actor_id: monte_core::ActorId::from("Quoter:u4"),
        instrument: InstrumentId::from(UNIV4_INST),
        side: monte_core::Side::Buy,
        price: 0.025,
        quantity: 10.0,
        post_only: true,
    }];
    let requests = runtime
        .runner
        .engine
        .order_manager
        .apply_intents(intents, now_timestamp_ns())
        .unwrap();
    runtime.runner.venue.send_batch(&requests).unwrap();

    // Wait for the worker to confirm placement (venue_order_id assigned while still open).
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let _ = runtime.runner.poll_venue().unwrap();
        let confirmed_open = runtime
            .runner
            .engine
            .order_manager
            .orders()
            .values()
            .any(|o| o.venue_order_id.is_some() && o.is_open());
        if confirmed_open {
            break;
        }
        assert!(Instant::now() < deadline, "order never confirmed on worker");
        std::thread::sleep(Duration::from_millis(5));
    }

    let mut stats = ShadowLiveStats::default();
    let summary = super::live::graceful_shutdown(&mut runtime, &mut stats, "venue_error").unwrap();
    assert_eq!(
        sweeps.load(Ordering::SeqCst),
        1,
        "Worker venue with unresolved resting order must run shutdown sweep when grace expires"
    );
    assert!(
        summary.contains("univ4_shutdown_sweep_cancels=1"),
        "expected sweep summary, got: {summary}"
    );
    // Clean shutdown with zero open orders does not invoke the Worker fatal sweep.
    let clean_sweeps = Arc::new(AtomicUsize::new(0));
    let clean_sweeps_hook = Arc::clone(&clean_sweeps);
    let clean_clmm = ClmmExecutionVenue::new(
        SlowCancelTransport {
            pool_hash_hex: params.target.pool_key_hash_hex(),
            sent: Arc::new(Mutex::new(Vec::new())),
            receipts: Vec::new(),
            next_tx: 0,
            place_confirmed: false,
        },
        params.clone(),
    )
    .unwrap()
    .with_fatal_sweep(Box::new(move |_| {
        clean_sweeps_hook.fetch_add(1, Ordering::SeqCst);
        Ok(0)
    }));
    let clean_worker = spawn_clmm_live_venue(
        "UNIV4",
        "test-univ4-clean",
        clean_clmm,
        ClmmLiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 5,
        },
    )
    .unwrap();
    let clean_multi = MultiLiveVenue::new(vec![(
        InstrumentId::from(UNIV4_INST),
        LiveVenueSlot::Worker(Box::new(guard(clean_worker, None, None))),
    )])
    .unwrap();
    let clean_engine = build_strategy_engine_starting_at(
        &config,
        &SignalRegistry::with_builtins(),
        0,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut clean_runtime = LiveRuntime::new(
        StrategyRunner::new(
            clean_engine,
            clean_multi,
            RuntimePostTradeSink::disconnected(),
        ),
        &config,
        Duration::from_millis(25),
    )
    .unwrap();
    let mut clean_stats = ShadowLiveStats::default();
    let _ = super::live::graceful_shutdown(&mut clean_runtime, &mut clean_stats, "signal").unwrap();
    assert_eq!(clean_sweeps.load(Ordering::SeqCst), 0);

    // A panic shutdown still sweeps healthy Worker venues even with zero tracked open orders.
    let panic_sweeps = Arc::new(AtomicUsize::new(0));
    let panic_sweeps_hook = Arc::clone(&panic_sweeps);
    let panic_clmm = ClmmExecutionVenue::new(
        SlowCancelTransport {
            pool_hash_hex: params.target.pool_key_hash_hex(),
            sent: Arc::new(Mutex::new(Vec::new())),
            receipts: Vec::new(),
            next_tx: 0,
            place_confirmed: false,
        },
        params.clone(),
    )
    .unwrap()
    .with_fatal_sweep(Box::new(move |_| {
        panic_sweeps_hook.fetch_add(1, Ordering::SeqCst);
        Ok(0)
    }));
    let panic_worker = spawn_clmm_live_venue(
        "UNIV4",
        "test-univ4-panic",
        panic_clmm,
        ClmmLiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 5,
        },
    )
    .unwrap();
    let panic_multi = MultiLiveVenue::new(vec![(
        InstrumentId::from(UNIV4_INST),
        LiveVenueSlot::Worker(Box::new(guard(panic_worker, None, None))),
    )])
    .unwrap();
    let panic_engine = build_strategy_engine_starting_at(
        &config,
        &SignalRegistry::with_builtins(),
        0,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut panic_runtime = LiveRuntime::new(
        StrategyRunner::new(
            panic_engine,
            panic_multi,
            RuntimePostTradeSink::disconnected(),
        ),
        &config,
        Duration::from_millis(25),
    )
    .unwrap();
    let mut panic_stats = ShadowLiveStats::default();
    let _ = super::live::graceful_shutdown(&mut panic_runtime, &mut panic_stats, "panic").unwrap();
    assert_eq!(panic_sweeps.load(Ordering::SeqCst), 1);

    // An unhealthy Worker whose fatal sweep already failed must surface that
    // cached error during shutdown even when OrderManager tracks zero open orders.
    struct FailingPollTransport;
    impl ChainTransport for FailingPollTransport {
        fn send(&mut self, _data: Vec<u8>, _gas_limit: u64) -> Result<String, ExecutionError> {
            Err(ExecutionError::new("transport failed"))
        }

        fn poll(&mut self) -> Result<Vec<ChainReceipt>, ExecutionError> {
            Err(ExecutionError::new("poll failed"))
        }
    }

    let fatal_sweeps = Arc::new(AtomicUsize::new(0));
    let fatal_sweeps_hook = Arc::clone(&fatal_sweeps);
    let fatal_clmm = ClmmExecutionVenue::new(FailingPollTransport, params)
        .unwrap()
        .with_fatal_sweep(Box::new(move |_| {
            fatal_sweeps_hook.fetch_add(1, Ordering::SeqCst);
            Err(ExecutionError::new("cached sweep rpc failure"))
        }));
    let fatal_worker = spawn_clmm_live_venue(
        "UNIV4",
        "test-univ4-fatal-sweep",
        fatal_clmm,
        ClmmLiveSettings {
            poll_interval: Duration::from_millis(5),
            max_consecutive_poll_failures: 1,
        },
    )
    .unwrap();
    let fatal_multi = MultiLiveVenue::new(vec![(
        InstrumentId::from(UNIV4_INST),
        LiveVenueSlot::Worker(Box::new(guard(fatal_worker, None, None))),
    )])
    .unwrap();
    let fatal_engine = build_strategy_engine_starting_at(
        &config,
        &SignalRegistry::with_builtins(),
        0,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let mut fatal_runtime = LiveRuntime::new(
        StrategyRunner::new(
            fatal_engine,
            fatal_multi,
            RuntimePostTradeSink::disconnected(),
        ),
        &config,
        Duration::from_millis(25),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while fatal_runtime.runner.venue.check_health().is_ok() {
        assert!(Instant::now() < deadline, "worker never marked unhealthy");
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut fatal_stats = ShadowLiveStats::default();
    let err = super::live::graceful_shutdown(&mut fatal_runtime, &mut fatal_stats, "venue_error")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("cached sweep rpc failure"),
        "expected cached fatal sweep error, got: {err}"
    );
    assert_eq!(
        fatal_sweeps.load(Ordering::SeqCst),
        1,
        "fatal sweep must not run a second time on shutdown"
    );
}

/// A KURU2 client that accepts the first order at once and the others only
/// once it is sent a cancel, as receipts that land during shutdown do. It
/// numbers orders from 100.
#[derive(Clone, Default)]
struct LateReceipts(Arc<Mutex<LateReceiptsState>>);

#[derive(Default)]
struct LateReceiptsState {
    submitted: usize,
    unanswered: Vec<(InternalOrderId, usize)>,
    canceled: usize,
    events: Vec<KuruOrderEvent>,
}

impl LateReceiptsState {
    fn accept(&mut self, id: InternalOrderId, index: usize) {
        self.events.push(KuruOrderEvent::Accepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: id,
            venue_order_id: VenueOrderId::from((100 + index).to_string()),
            transaction_hash: None,
        });
    }
}

impl KuruExecutionClient for LateReceipts {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        let mut state = self.0.lock().unwrap();
        let index = state.submitted;
        state.submitted += 1;
        if index == 0 {
            state.accept(request.internal_order_id, index);
        } else {
            state.unanswered.push((request.internal_order_id, index));
        }
        Ok(())
    }

    fn submit_ioc(&mut self, _: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        unreachable!("a Quoter sends no IOC")
    }

    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        let mut state = self.0.lock().unwrap();
        state.canceled += 1;
        state.events.push(KuruOrderEvent::CancelAccepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: request.internal_order_id,
            transaction_hash: None,
        });
        for (id, index) in std::mem::take(&mut state.unanswered) {
            state.accept(id, index);
        }
        Ok(())
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        std::mem::take(&mut self.0.lock().unwrap().events)
    }
}

impl TestVenue for KuruLiveSafetyVenue<LateReceipts> {
    fn begin_shutdown(&mut self) {
        KuruLiveSafetyVenue::begin_shutdown(self);
    }

    fn rejected_fill(&self) -> Option<&ExecutionError> {
        KuruLiveSafetyVenue::rejected_fill(self)
    }
}

/// A held fill that does not fit its order stops the run, but KURU2 still
/// takes cancels: the shutdown cancels every order there, one accepted while
/// it runs too, and then names the fill. That holds for a strategy on one
/// venue or two, and whether the fill caused the shutdown or turned up in it.
#[test]
fn a_rejected_held_fill_does_not_keep_the_shutdown_cancels_from_kuru2() {
    for two_venues in [false, true] {
        for (rejected_order, during_shutdown) in [("100", false), ("101", true)] {
            let case = format!("two venues {two_venues}, during shutdown {during_shutdown}");
            let instrument = if two_venues { KURU2 } else { "KURU2.XAUT0USDC" };
            let client = LateReceipts::default();
            let mut kuru2 = KuruLiveSafetyVenue::new(KuruExecutionVenue::new(
                client.clone(),
                monte_venues::kuru::KuruMarket::new(instrument, "0xmarket"),
            ));
            let fill = crate::Kuru2PassiveFill {
                venue_order_id: VenueOrderId::from(rejected_order),
                timestamp: now_timestamp_ns(),
                fill_id: "kuru2:off-price".to_owned(),
                side: monte_core::Side::Buy,
                price: 1e9,
                quantity: 0.0001,
                fee_quote: 0.0,
                transaction_hash: None,
                left_book: false,
            };
            kuru2.hold_fills(vec![fill], now_timestamp_ns());
            let slot = LiveVenueSlot::Test {
                label: "kuru",
                venue: Box::new(kuru2),
            };
            let crystal = FakeVenue::default();
            let mut runtime = if two_venues {
                let venues = vec![
                    (InstrumentId::from(instrument), slot),
                    (InstrumentId::from(CRYSTAL), crystal.slot("crystal")),
                ];
                quoting_strategy_runtime(
                    two_venue_config_json(),
                    MultiLiveVenue::new(venues).unwrap(),
                    &[KURU2, CRYSTAL, "COINBASE.BTCUSD"],
                )
            } else {
                quoting_strategy_runtime(
                    crate::bot::tests::runtime_config_json(),
                    MultiLiveVenue::new(vec![(InstrumentId::from(instrument), slot)]).unwrap(),
                    &["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", instrument],
                )
            };
            // Time for a second round, which the late acceptance needs.
            runtime.shutdown_grace = std::time::Duration::from_secs(5);
            crystal.accept_all();
            let comms = strategy_control::StrategyComms::offline("Strategy:test");
            let mut stats = ShadowLiveStats::default();

            let stopped = between_messages(&mut runtime, &comms, &mut stats);
            let outcome = if during_shutdown {
                assert!(stopped.is_ok(), "{case}");
                super::live::graceful_shutdown(&mut runtime, &mut stats, "signal")
                    .map(|_| ())
                    .unwrap_err()
            } else {
                stopped.map(|_| ()).unwrap_err()
            }
            .to_string();

            let state = client.0.lock().unwrap();
            assert_eq!(state.submitted, 2, "{case}");
            assert_eq!(state.canceled, 2, "{case}: {outcome}");
            assert_eq!(runtime.open_order_count(), 0, "{case}: {outcome}");
            assert!(
                outcome.contains("rejected_fills=[kuru(KURU2 rejected held fill kuru2:off-price"),
                "{case}: {outcome}"
            );
            assert!(!outcome.contains("failed_venues"), "{case}: {outcome}");
        }
    }
}
