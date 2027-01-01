//! A read-only proof against a live network: build real order transactions
//! and run them through the node's transaction simulation.
//!
//! Nothing here signs or broadcasts. The executor is the default one, which
//! refuses to submit, and transaction simulation needs no signature. The
//! sender is whoever the environment names; no address is checked in.
//!
//! ```sh
//! AFTERMATH_PROOF_SENDER=0x... AFTERMATH_PROOF_CAPABILITY=0x... \
//! AFTERMATH_PROOF_MARKET=0x... AFTERMATH_PROOF_BASE_FEED=0x... \
//! AFTERMATH_PROOF_COLLATERAL_FEED=0x... \
//! cargo test -p monte-venues aftermath_perps::order_entry::live_proof -- --ignored --nocapture
//! ```
//!
//! Optional: `AFTERMATH_PROOF_CANCEL` (a resting order ID of the account, to
//! simulate a cancel and a cancel-and-place), `AFTERMATH_PROOF_API=1` (ask
//! the venue's HTTP API to build the same order and compare commands),
//! `AFTERMATH_PROOF_QUICK=1` (skip the refusals: place, cancel, priority gas
//! price, and timestamp expiration only, as for an agent capability),
//! `SUI_GRPC_URL` (default: the public mainnet full node).
//!
//! The capability may be the owner's (`ADMIN`) or an agent wallet's
//! (`ASSISTANT`); the sender is the address that holds it.

use super::aborts::reject_reason;
use super::calls::{
    CancelMode, LimitOrder, SessionEnd, VenueOrderType, cancel_orders, place_orders,
};
use super::contracts::{Deployment, Market, TradingAccount, account_from, market_from};
use super::events::{CanceledOrder, FilledMakerOrders, PostedOrder, decode};
use super::ids::order_side;
use super::units::{raw_to_f64, snap_price, snap_size};
use crate::sui::exec::sui_sdk_types::{Argument, Command, Input};
use crate::sui::exec::{
    Address, Execution, Executor, GasPaymentSource, GasSettings, GrpcTransport, Json,
    ProgrammableTransaction, Ptb, SimulateError, SubmitPolicy, Transaction, TransactionKind,
    Transport, ValidDuring, assemble, bcs,
};
use base64::Engine;
use monte_core::Side;
use std::str::FromStr;

const DEFAULT_ENDPOINT: &str = "https://fullnode.mainnet.sui.io:443";
/// The budget the market makers read on mainnet set for a cancel-and-place.
const GAS_BUDGET: u64 = 25_000_000;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn address(name: &str) -> Address {
    let value = env(name).unwrap_or_else(|| panic!("set {name}"));
    Address::from_str(&value).unwrap_or_else(|err| panic!("{name} is not an address: {err}"))
}

/// Each command with its arguments resolved to what they name, so two
/// transactions that number their inputs differently compare equal.
fn describe(programmable: &ProgrammableTransaction) -> Vec<String> {
    let argument = |argument: &Argument| match argument {
        Argument::Input(index) => match &programmable.inputs[usize::from(*index)] {
            Input::Pure(bytes) => format!("pure:{}", hex::encode(bytes)),
            Input::Shared(shared) => format!(
                "shared:{}@{}:{:?}",
                shared.object_id(),
                shared.version(),
                shared.mutability()
            ),
            other => format!("{other:?}"),
        },
        Argument::Result(command) => format!("result:{command}"),
        Argument::NestedResult(command, index) => format!("result:{command}.{index}"),
        other => format!("{other:?}"),
    };
    programmable
        .commands
        .iter()
        .map(|command| match command {
            Command::MoveCall(call) => format!(
                "{}::{}::{}<{}>({})",
                call.package,
                call.module,
                call.function,
                call.type_arguments
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                call.arguments
                    .iter()
                    .map(argument)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Command::MakeMoveVector(vector) => format!(
                "MakeMoveVec<{}>({})",
                vector
                    .type_
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                vector
                    .elements
                    .iter()
                    .map(argument)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            other => format!("{other:?}"),
        })
        .collect()
}

fn report(deployment: &Deployment, label: &str, result: &Result<Execution, SimulateError>) {
    println!("\n== {label}");
    let execution = match result {
        Ok(execution) => {
            println!("status: success");
            execution
        }
        Err(SimulateError::Failed { failure, execution }) => {
            println!("status: FAILED: {failure}");
            if let Some(abort) = &failure.abort {
                println!(
                    "abort: code {} in {}::{}::{} instruction {:?}, command {:?}",
                    abort.code,
                    abort.package.as_deref().unwrap_or("?"),
                    abort.module.as_deref().unwrap_or("?"),
                    abort.function.as_deref().unwrap_or("?"),
                    abort.instruction,
                    failure.command,
                );
                println!("maps to: {:?}", reject_reason(deployment, failure));
            }
            execution
        }
        Err(other) => {
            println!("status: REFUSED before running: {other}");
            return;
        }
    };
    let gas = execution.gas;
    println!(
        "gas: computation {} storage {} rebate {} non-refundable {} net {} MIST",
        gas.computation_cost,
        gas.storage_cost,
        gas.storage_rebate,
        gas.non_refundable_storage_fee,
        gas.net_cost()
    );
    for event in &execution.events {
        let name = event.event_type.rsplit("::").next().unwrap_or_default();
        if event.event_type == deployment.event_type("PostedOrder") {
            let posted: PostedOrder = decode(&event.contents).expect("PostedOrder layout");
            println!(
                "event PostedOrder: account {} order {} ({:?}) client_order_id {:?} size {} expiration {:?}",
                posted.account_id,
                posted.order_id,
                order_side(posted.order_id),
                posted.client_order_id,
                posted.order_size,
                posted.expiration_timestamp_ms
            );
        } else if event.event_type == deployment.event_type("CanceledOrder") {
            let canceled: CanceledOrder = decode(&event.contents).expect("CanceledOrder layout");
            println!(
                "event CanceledOrder: account {} order {} size {}",
                canceled.account_id, canceled.order_id, canceled.size
            );
        } else if event.event_type == deployment.event_type("FilledMakerOrders") {
            let filled: FilledMakerOrders =
                decode(&event.contents).expect("FilledMakerOrders layout");
            for fill in filled.fills {
                println!(
                    "event FilledMakerOrders: maker account {} taker account {} order {} filled {} canceled {} (reason {:?}) remaining {}",
                    fill.maker_account_id,
                    fill.taker_account_id,
                    fill.order_id,
                    fill.filled_size,
                    fill.canceled_size,
                    fill.cancelation_reason,
                    fill.remaining_size
                );
            }
        } else {
            println!("event {name} ({} bytes)", event.contents.len());
        }
    }
}

struct Proof {
    executor: Executor<GrpcTransport>,
    deployment: Deployment,
    market: Market,
    account: TradingAccount,
    sender: Address,
    gas: GasSettings,
    nonce: u32,
}

impl Proof {
    fn transaction(&mut self, programmable: ProgrammableTransaction) -> Transaction {
        self.nonce += 1;
        let mut gas = self.gas.clone();
        if let GasPaymentSource::AddressBalance(valid_during) = &mut gas.payment {
            valid_during.nonce = self.nonce;
        }
        assemble(self.sender, programmable, &gas)
    }

    fn place(&self, orders: &[LimitOrder]) -> ProgrammableTransaction {
        let mut ptb = Ptb::new();
        place_orders(
            &mut ptb,
            &self.deployment,
            &self.market,
            &self.account,
            orders,
            SessionEnd::default(),
        )
        .unwrap();
        ptb.finish()
    }

    fn cancel_and_place(
        &self,
        cancel: &[u128],
        mode: CancelMode,
        orders: &[LimitOrder],
    ) -> ProgrammableTransaction {
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            &self.deployment,
            &self.market,
            &self.account,
            cancel,
            mode,
        )
        .unwrap();
        place_orders(
            &mut ptb,
            &self.deployment,
            &self.market,
            &self.account,
            orders,
            SessionEnd::default(),
        )
        .unwrap();
        ptb.finish()
    }

    async fn simulate(
        &mut self,
        label: &str,
        programmable: ProgrammableTransaction,
    ) -> Result<Execution, SimulateError> {
        let transaction = self.transaction(programmable);
        let result = self.executor.simulate(&transaction).await;
        report(&self.deployment, label, &result);
        result
    }
}

/// The venue's HTTP API's build of one limit order, decoded.
fn api_built_order(
    sender: Address,
    account: &TradingAccount,
    market: &Market,
    order: &LimitOrder,
) -> ProgrammableTransaction {
    let body = serde_json::json!({
        "accountId": format!("{}n", account.account_id),
        "accountCapId": account.capability.id.to_string(),
        "walletAddress": sender.to_string(),
        "marketId": market.clearing_house.id.to_string(),
        "side": u8::from(order.side == Side::Sell),
        "size": format!("{}n", order.size),
        "price": format!("{}n", order.price),
        "orderType": order.order_type.code(),
        "collateralChange": 0,
        "hasPosition": true,
        "reduceOnly": order.reduce_only,
        "cancelSlTp": false,
        "clientOrderId": order.client_order_id.map(|id| format!("{id}n")),
        "expiryTimestamp": order.expiration_timestamp_ms.map(|at| format!("{at}n")),
    });
    let started = std::time::Instant::now();
    let response = reqwest::blocking::Client::builder()
        // The API refuses clients that do not look like a browser.
        .user_agent("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36")
        .build()
        .unwrap()
        .post("https://aftermath.finance/api/perpetuals/account/transactions/place-limit-order")
        .json(&body)
        .send()
        .expect("the API answers");
    let status = response.status();
    let text = response.text().unwrap();
    println!(
        "\nAPI build: HTTP {status} in {:?} (the round trip a native build saves)",
        started.elapsed()
    );
    assert!(status.is_success(), "{text}");
    let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
    let kind = base64::engine::general_purpose::STANDARD
        .decode(reply["txKind"].as_str().expect("txKind"))
        .unwrap();
    match bcs::from_bytes::<TransactionKind>(&kind).expect("a transaction kind") {
        TransactionKind::ProgrammableTransaction(programmable) => programmable,
        other => panic!("the API built {other:?}"),
    }
}

#[test]
#[ignore = "reads a live Sui network; needs AFTERMATH_PROOF_* in the environment"]
fn simulate_orders_on_a_live_market() {
    let sender = address("AFTERMATH_PROOF_SENDER");
    let endpoint = env("SUI_GRPC_URL").unwrap_or_else(|| DEFAULT_ENDPOINT.to_owned());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let (mut proof, far_ask, best_bid) = runtime.block_on(async {
        let mut transport = GrpcTransport::connect(&endpoint).unwrap();
        let deployment = Deployment::mainnet();

        let clearing_house = transport
            .object(address("AFTERMATH_PROOF_MARKET"))
            .await
            .unwrap();
        let base_feed = transport
            .object(address("AFTERMATH_PROOF_BASE_FEED"))
            .await
            .unwrap();
        let collateral_feed = transport
            .object(address("AFTERMATH_PROOF_COLLATERAL_FEED"))
            .await
            .unwrap();
        let market = market_from(&deployment, &clearing_house, &base_feed, &collateral_feed)
            .expect("the market resolves");
        let capability = transport
            .object(address("AFTERMATH_PROOF_CAPABILITY"))
            .await
            .unwrap();
        let account_id = capability
            .json
            .as_ref()
            .and_then(|json| json.at(&["for"]))
            .and_then(Json::as_text)
            .and_then(|id| Address::from_str(id).ok())
            .expect("the capability names its account");
        let account_object = transport.object(account_id).await.unwrap();
        let account = account_from(&deployment, &market, sender, &capability, &account_object)
            .expect("the account resolves");

        let epoch = transport.epoch().await.unwrap();
        let chain = transport.chain_id().await.unwrap();
        let balance = transport.sui_address_balance(sender).await.unwrap();
        let book = |side: &str| {
            clearing_house
                .json
                .as_ref()
                .and_then(|json| json.at(&["orderbook", side]))
                .and_then(Json::as_u64)
                .expect("a two-sided book")
        };
        let (best_bid, best_ask) = (book("best_bid_price"), book("best_ask_price"));

        println!("endpoint: {endpoint}");
        println!(
            "epoch {} reference gas price {} chain {chain}",
            epoch.epoch, epoch.reference_gas_price
        );
        println!(
            "market: collateral {} tick {} lot {} best bid {} best ask {}",
            market.collateral,
            market.grid.tick_size,
            market.grid.lot_size,
            raw_to_f64(best_bid),
            raw_to_f64(best_ask)
        );
        println!(
            "account: id {} role {:?}; capability is a party object from version {}",
            account.account_id, account.role, account.capability.initial_shared_version
        );
        println!("sender SUI address balance: {balance} MIST (gas budget {GAS_BUDGET})");

        let executor = Executor::new(transport);
        assert_eq!(executor.submit_policy(), SubmitPolicy::Disabled);

        // Two dollars of the base asset at the ask, on the lot: above the
        // market's one-dollar minimum.
        let size = snap_size(
            (2e18 / best_ask as f64) as u64 + market.grid.lot_size,
            market.grid.lot_size,
        );
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let far_ask = LimitOrder {
            side: Side::Sell,
            size,
            // Two percent above the best ask: it rests, and cannot cross.
            price: snap_price(best_ask + best_ask / 50, market.grid.tick_size, Side::Sell),
            order_type: VenueOrderType::PostOnly,
            client_order_id: Some(now_ms),
            reduce_only: false,
            expiration_timestamp_ms: Some(now_ms + 60_000),
        };
        let gas = GasSettings {
            price: epoch.reference_gas_price,
            budget: GAS_BUDGET,
            payment: GasPaymentSource::AddressBalance(ValidDuring {
                epoch: epoch.epoch,
                through_next_epoch: false,
                chain,
                nonce: 0,
            }),
            sponsor: None,
        };
        let proof = Proof {
            executor,
            deployment,
            market,
            account,
            sender,
            gas,
            nonce: now_ms as u32,
        };
        (proof, far_ask, best_bid)
    });

    let native = proof.place(&[far_ask]);
    println!("\nnative place-order commands:");
    for line in describe(&native) {
        println!("  {line}");
    }
    if env("AFTERMATH_PROOF_API").is_some() {
        let api = api_built_order(sender, &proof.account, &proof.market, &far_ask);
        println!("API-built place-order commands:");
        for line in describe(&api) {
            println!("  {line}");
        }
        let same = describe(&native) == describe(&api);
        println!(
            "native and API-built commands are {}",
            if same { "IDENTICAL" } else { "DIFFERENT" }
        );
    }

    let quick = env("AFTERMATH_PROOF_QUICK").is_some();
    runtime.block_on(async {
        let placed = proof
            .simulate(
                &format!(
                    "place: post-only ask 2% above the best ask ({:?} capability)",
                    proof.account.role
                ),
                native,
            )
            .await;
        // In quick mode an account without free collateral may refuse the
        // order at the session's end (abort 30), which still shows the
        // capability authorized the session; report it and go on.
        let placed = match placed {
            Ok(placed) => Some(placed),
            Err(_) if quick => None,
            Err(err) => panic!("a resting post-only order simulates successfully: {err}"),
        };
        if let Some(placed) = &placed {
            let posted: Vec<PostedOrder> = placed
                .events_of(&proof.deployment.event_type("PostedOrder"))
                .map(|event| decode(&event.contents).unwrap())
                .collect();
            assert_eq!(posted.len(), 1);
            assert_eq!(posted[0].client_order_id, far_ask.client_order_id);
            assert_eq!(posted[0].account_id, proof.account.account_id);
            assert_eq!(posted[0].order_size, far_ask.size);
            assert_eq!(super::ids::order_price(posted[0].order_id), far_ask.price);
        }

        let far_bid = LimitOrder {
            side: Side::Buy,
            price: snap_price(
                best_bid - best_bid / 50,
                proof.market.grid.tick_size,
                Side::Buy,
            ),
            client_order_id: far_ask.client_order_id.map(|id| id + 1),
            ..far_ask
        };

        if let Some(cancel) = env("AFTERMATH_PROOF_CANCEL") {
            let order_id: u128 = cancel.parse().expect("AFTERMATH_PROOF_CANCEL is a u128");
            let cancel_only = proof.cancel_and_place(&[order_id], CancelMode::SkipMissing, &[]);
            let _ = proof
                .simulate("cancel: one resting order (try_cancel_orders)", cancel_only)
                .await;
            let replace = proof.cancel_and_place(
                &[order_id],
                CancelMode::AbortOnMissing,
                &[far_bid, far_ask],
            );
            let _ = proof
                .simulate(
                    "cancel-and-place: cancel one order, place a bid and an ask, one transaction",
                    replace,
                )
                .await;
        }

        // The same order at twice the reference gas price: Sui's priority
        // fee. The venue reads it too (`start_session` compares the price
        // with the reference), so the session is charged the market's
        // priority taker fee on anything it takes.
        let reference = proof.gas.price;
        proof.gas.price = reference * 2;
        let priority = proof
            .simulate(
                &format!(
                    "priority gas price: the same ask at {} (reference {reference})",
                    reference * 2
                ),
                proof.place(&[far_ask]),
            )
            .await;
        proof.gas.price = reference;
        if let (Some(placed), Ok(at_priority)) = (&placed, &priority) {
            println!(
                "computation cost at the reference price {} MIST, at twice it {} MIST",
                placed.gas.computation_cost, at_priority.gas.computation_cost
            );
        }

        // A sub-epoch bound: `max_timestamp` in the ValidDuring expiration,
        // one minute ahead. Whether mainnet accepts it decides whether an
        // unanswered submit can be resolved in seconds instead of at the end
        // of the epoch.
        let mut bounded = proof.transaction(proof.place(&[far_ask]));
        if let crate::sui::exec::TransactionExpiration::ValidDuring { max_timestamp, .. } =
            &mut bounded.expiration
        {
            let now_s = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            *max_timestamp = Some(now_s + 60);
        }
        let result = proof.executor.simulate(&bounded).await;
        report(
            &proof.deployment,
            "expiration: ValidDuring with max_timestamp one minute ahead",
            &result,
        );

        if quick {
            let missing = super::ids::order_id(Side::Sell, proof.market.grid.tick_size, 1);
            let _ = proof
                .simulate(
                    "skipped: try_cancel_orders of an order that does not rest",
                    proof.cancel_and_place(&[missing], CancelMode::SkipMissing, &[]),
                )
                .await;
            return;
        }

        // A post-only ask at the best bid. Whether it aborts depends on whose
        // bid that is: the venue cancels the sender's own resting order
        // rather than trade against it, and that is not a fill.
        let at_the_bid = LimitOrder {
            price: best_bid,
            ..far_ask
        };
        let _ = proof
            .simulate("post-only ask at the best bid", proof.place(&[at_the_bid]))
            .await;

        // What the venue refuses, and with which abort. Ten percent through
        // the bid, the ask meets other accounts' bids too.
        let crossing = LimitOrder {
            price: snap_price(
                best_bid - best_bid / 10,
                proof.market.grid.tick_size,
                Side::Sell,
            ),
            ..far_ask
        };
        let crossed = proof
            .simulate(
                "refused: post-only ask 10% through the best bid",
                proof.place(&[crossing]),
            )
            .await;
        match crossed {
            Err(SimulateError::Failed { failure, .. }) => {
                let abort = failure.abort.expect("a Move abort");
                assert_eq!(abort.module.as_deref(), Some("clearing_house"));
                assert_eq!(abort.code, 47);
            }
            Err(other) => panic!("a crossing post-only order must abort, got {other}"),
            Ok(_) => panic!("a crossing post-only order must abort, and it succeeded"),
        }

        let off_tick = LimitOrder {
            price: far_ask.price + 1,
            ..far_ask
        };
        let _ = proof
            .simulate("refused: price off the tick", proof.place(&[off_tick]))
            .await;
        let off_lot = LimitOrder {
            size: far_ask.size + 1,
            ..far_ask
        };
        let _ = proof
            .simulate("refused: size off the lot", proof.place(&[off_lot]))
            .await;
        let too_small = LimitOrder {
            size: proof.market.grid.lot_size,
            ..far_ask
        };
        let _ = proof
            .simulate(
                "refused: one lot, under the minimum value",
                proof.place(&[too_small]),
            )
            .await;
        let expired = LimitOrder {
            expiration_timestamp_ms: Some(1),
            ..far_ask
        };
        let _ = proof
            .simulate("refused: already expired", proof.place(&[expired]))
            .await;
        // An order ID nobody holds: an ask at a price of one raw unit.
        let missing = super::ids::order_id(Side::Sell, proof.market.grid.tick_size, 1);
        let _ = proof
            .simulate(
                "skipped: try_cancel_orders of an order that does not rest",
                proof.cancel_and_place(&[missing], CancelMode::SkipMissing, &[]),
            )
            .await;
        let _ = proof
            .simulate(
                "refused: cancel_orders of an order that does not rest",
                proof.cancel_and_place(&[missing], CancelMode::AbortOnMissing, &[far_ask]),
            )
            .await;
        let huge = LimitOrder {
            size: snap_size(
                far_ask.size.saturating_mul(10_000_000),
                proof.market.grid.lot_size,
            ),
            ..far_ask
        };
        let _ = proof
            .simulate(
                "refused: far more size than the account can margin",
                proof.place(&[huge]),
            )
            .await;

        // The same order from an address that does not hold the capability.
        let stranger = Address::new([0x11; 32]);
        let mut gas = proof.gas.clone();
        gas.sponsor = None;
        let foreign = assemble(stranger, proof.place(&[far_ask]), &gas);
        let result = proof.executor.simulate(&foreign).await;
        report(
            &proof.deployment,
            "refused: the same order from an address without the capability",
            &result,
        );
        assert!(result.is_err());
    });
}
