//! Phoenix Eternal live order entry on a `phoenix-oe` worker thread.
//!
//! Orders go out as Solana transactions signed with the repo's own stack
//! (`crate::solana`): single post-only and limit orders through
//! `PlaceLimitOrder`, batches of 2+ post-only orders through
//! `PlaceMultiLimitOrder`, IOC orders through `PlaceMarketOrder`, cancels
//! coalesced into `CancelOrdersById`, and startup/fatal/cancel-all sweeps as
//! one `CancelAll`. It does not modify orders:
//! a cancel of an order that has just filled only logs, so a cancel and
//! place in one transaction would still rest the new order. What happened
//! to them is read from the `traderState` WebSocket stream, with
//! `getSignatureStatuses` for whether each transaction landed. It trades the
//! cross-margin subaccount 0 only, and refuses isolated-only markets. See
//! `docs/venues/order-entry/phoenix.md`.
//!
//! `instructions`, `multi_limit_order`, and `account_instructions` also
//! build the Phoenix instructions order entry does not send
//! (`PlaceMultiLimitOrderV2`, `CancelUpTo`, trader registration, and
//! collateral moves), re-exported here.

mod account_instructions;
mod adapter;
mod instructions;
mod multi_limit_order;
mod reconcile;
mod stream;
mod timing;
mod wire;
mod worker;

#[cfg(test)]
mod order_entry_tests;

pub use account_instructions::{
    ASSOCIATED_TOKEN_PROGRAM_ID, CollateralAccounts, EMBER_PROGRAM_ID, MAINNET_USDC_MINT,
    MAX_SUBACCOUNT_INDEX, MAX_TRADER_POSITIONS, PREFERENCE_DISABLE_COLLATERAL_SWEEP,
    RegisterTrader, RegisterTraderError, SPL_TOKEN_PROGRAM_ID, associated_token_account,
    ember_state, ember_vault, global_vault, register_trader,
};
pub use instructions::{
    CancelUpTo, FifoOrderId, MAX_CANCEL_IDS, MarketAccounts, PROD_PROGRAM_ID, ProgramAccounts,
    spline_collection, trader_account,
};
pub use multi_limit_order::{
    CondensedOrder, CondensedOrderV2, MAX_SCALE_SET_ID, MultipleOrderPacket, MultipleOrderPacketV2,
    PacketError,
};

use self::adapter::{MarketRules, Tracker};
use self::reconcile::{StartupOrders, fetch_snapshot, subaccount};
use self::wire::{ExchangeMarket, ExchangeView as TradingView, Payload};
use self::worker::{PriorityFeeCache, Session, TxSender, VENUE, open_socket};
use super::definition::{
    ExchangeView, MarketDefinition, MarketRequest, instrument_id_for, resolve_exchange_markets,
};
use crate::live_session::{RecoveryLimits, spawn_session_with};
use crate::resting_at_startup::cancel_resting_at_startup;
use crate::solana::{
    BlockhashCache, Commitment, Pubkey, SendTransactionOptions, SolanaRpcClient, SolanaSigner,
    rpc::DEFAULT_BLOCKHASH_TTL,
};
use crate::units::DecimalStep;
use crate::wallet_balances::WalletBalance;
use crate::worker::{COMMAND_CAPACITY, WorkerCommand, WorkerVenue};
use monte_core::InstrumentId;
use monte_execution::ExecutionError;
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::AtomicU32;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

/// Startup reads the exchange and the account, may cancel and confirm, and
/// waits for the first stream snapshot.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
const REST_TIMEOUT: Duration = Duration::from_secs(15);
/// The quote asset every Phoenix Eternal market settles in, and its lot.
const COLLATERAL_ASSET: &str = "USDC";
const COLLATERAL_LOT: &str = "0.000001";
const LAMPORTS_PER_SOL: f64 = 1e9;

/// A live Phoenix order-entry session on one instrument.
pub struct PhoenixLiveConfig {
    /// Markets on this trader that the same strategy will sweep next.
    pub pending_markets: Vec<(InstrumentId, Option<u32>)>,
    /// Reads, status polls, and the primary send.
    pub rpc_url: String,
    /// Extra endpoints each transaction is also sent to.
    pub send_urls: Vec<String>,
    pub rest_url: String,
    pub ws_url: String,
    pub signer: SolanaSigner,
    pub instrument: InstrumentId,
    /// Pins the listing when the symbol was relisted.
    pub asset_id: Option<u32>,
    pub program_id: Pubkey,
    pub trader_pda_index: u8,
    /// Must be `0`, the cross-margin subaccount; isolated subaccounts are refused.
    pub subaccount_index: u8,
    pub compute_unit_limit: u32,
    /// Fixed SIMD-0385 v1 priority fee in total lamports; `None` polls
    /// `getRecentPrioritizationFees` in the background, clamped to
    /// `max_priority_fee_lamports`.
    pub priority_fee_lamports: Option<u64>,
    pub max_priority_fee_lamports: u64,
    pub skip_preflight: bool,
    pub commitment: Commitment,
    /// Checked against the exchange's tick at startup.
    pub expected_tick_size: Option<f64>,
    /// Fees charged to each fill; by default the market's, times the
    /// trader's fee override multiplier.
    pub maker_fee_bps: Option<f64>,
    pub taker_fee_bps: Option<f64>,
    /// The normal shutdown budget. Cleanup can outlast it while a placement
    /// can still land.
    pub shutdown_grace: Duration,
}

/// What startup found.
#[derive(Clone, Debug)]
pub struct PhoenixStartupInfo {
    pub definition: MarketDefinition,
    pub starting_position: f64,
    pub cancelled_at_startup: usize,
    /// The signing wallet, base58.
    pub authority: String,
    /// The trader account PDA, base58.
    pub trader_account: String,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
}

/// Resolve the market, cancel what the account rests, read its position,
/// and start the `phoenix-oe` worker.
pub fn connect_phoenix_live_venue(
    config: PhoenixLiveConfig,
) -> Result<(WorkerVenue, PhoenixStartupInfo), ExecutionError> {
    connect_with_limits(config, RecoveryLimits::default())
}

pub(crate) fn connect_with_limits(
    config: PhoenixLiveConfig,
    limits: RecoveryLimits,
) -> Result<(WorkerVenue, PhoenixStartupInfo), ExecutionError> {
    connect_with_queue(config, limits, mpsc::channel(COMMAND_CAPACITY))
}

fn connect_with_queue(
    config: PhoenixLiveConfig,
    limits: RecoveryLimits,
    (command_tx, commands): (mpsc::Sender<WorkerCommand>, mpsc::Receiver<WorkerCommand>),
) -> Result<(WorkerVenue, PhoenixStartupInfo), ExecutionError> {
    spawn_session_with(
        VENUE,
        "phoenix-oe",
        command_tx,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            let (info, session) = startup(runtime, config, commands, output, limits)?;
            Ok((info, session.run()))
        },
    )
    .map(|(venue, info)| (venue.with_verified_shutdown(), info))
}

/// The exchange's listing of `instrument`: the one whose symbol names it.
fn find_market<'a>(
    view: &'a TradingView,
    instrument: &InstrumentId,
    asset_id: Option<u32>,
) -> Result<&'a ExchangeMarket, String> {
    let matches: Vec<&ExchangeMarket> = view
        .markets
        .iter()
        .filter(|market| asset_id.is_none_or(|id| market.asset_id == id))
        .filter(|market| {
            instrument_id_for(&market.symbol, COLLATERAL_ASSET)
                .is_ok_and(|id| id == instrument.as_str())
        })
        .collect();
    match matches.as_slice() {
        [only] => Ok(only),
        [] => Err(format!("Phoenix lists no market for {instrument}")),
        many => Err(format!(
            "Phoenix lists {} markets for {instrument} (asset IDs {}); pin one with asset_id",
            many.len(),
            many.iter()
                .map(|market| market.asset_id.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The one market definition the exchange view resolves for `market`.
fn definition_of(
    listing: &ExchangeView,
    market: &ExchangeMarket,
) -> Result<MarketDefinition, String> {
    resolve_exchange_markets(
        listing,
        &[MarketRequest {
            symbol: market.symbol.clone(),
            asset_id: Some(market.asset_id),
        }],
    )?
    .into_iter()
    .next()
    .ok_or_else(|| {
        format!(
            "the Phoenix exchange view resolves no market {}",
            market.symbol
        )
    })
}

/// The cross-margin subaccount, the only one order entry trades.
const CROSS_MARGIN_SUBACCOUNT: u8 = 0;

/// Order entry trades the cross-margin subaccount only: an isolated
/// subaccount holds collateral of its own that it must be funded with, and
/// a market listed isolated-only refuses orders from subaccount 0.
fn check_cross_margin(market: &ExchangeMarket, subaccount_index: u8) -> Result<(), String> {
    if subaccount_index != CROSS_MARGIN_SUBACCOUNT {
        return Err(format!(
            "Phoenix order entry trades the cross-margin subaccount 0 only, not \
             subaccount {subaccount_index}"
        ));
    }
    if market.isolated_only {
        return Err(format!(
            "Phoenix market {} is isolated-margin only, and order entry trades the \
             cross-margin subaccount 0 only",
            market.symbol
        ));
    }
    Ok(())
}

fn pubkey(text: &str, what: &str) -> Result<Pubkey, String> {
    Pubkey::from_str(text.trim()).map_err(|error| format!("Phoenix {what} {text:?}: {error}"))
}

fn startup(
    runtime: &Runtime,
    config: PhoenixLiveConfig,
    commands: mpsc::Receiver<WorkerCommand>,
    output: crate::worker::WorkerOutput,
    limits: RecoveryLimits,
) -> Result<(PhoenixStartupInfo, Session), String> {
    let http = reqwest::Client::builder()
        .timeout(REST_TIMEOUT)
        .build()
        .map_err(|error| format!("cannot build the Phoenix HTTP client: {error}"))?;

    // 1. The market and the exchange's accounts.
    let url = format!("{}/v1/view/exchange", config.rest_url.trim_end_matches('/'));
    let view_json: Value =
        runtime.block_on(crate::market_rest::get_json(&http, "PHOENIX", &url))?;
    let trading: TradingView = serde_json::from_value(view_json.clone())
        .map_err(|error| format!("bad Phoenix exchange view: {error}"))?;
    let market = find_market(&trading, &config.instrument, config.asset_id)?.clone();
    let listing: ExchangeView = serde_json::from_value(view_json)
        .map_err(|error| format!("bad Phoenix exchange view: {error}"))?;
    let definition = definition_of(&listing, &market)?;
    if !matches!(market.market_status.as_str(), "active" | "postOnly") {
        return Err(format!(
            "Phoenix market {} is {}, not open for orders",
            market.symbol, market.market_status
        ));
    }
    check_cross_margin(&market, config.subaccount_index)?;
    if let Some(listed) = &trading.keys.program_id
        && pubkey(listed, "program ID")? != config.program_id
    {
        return Err(format!(
            "the Phoenix API serves program {listed}, not the configured {}",
            config.program_id
        ));
    }
    let price_tick = DecimalStep::parse(&definition.price_tick, VENUE, "price tick")?;
    let quantity_step = DecimalStep::parse(&definition.quantity_step, VENUE, "quantity step")?;
    if let Some(expected) = config.expected_tick_size
        && (price_tick.value() - expected).abs() > price_tick.value() * 1e-9
    {
        return Err(format!(
            "Phoenix {} tick is {}, config expects {expected}",
            market.symbol,
            price_tick.value()
        ));
    }

    // 2. The accounts every instruction names.
    let program = ProgramAccounts::derive(config.program_id).map_err(|error| error.to_string())?;
    let orderbook = pubkey(&market.market_pubkey, "market")?;
    let spline = spline_collection(&config.program_id, &orderbook).map_err(|e| e.to_string())?;
    if spline != pubkey(&market.spline_pubkey, "spline")? {
        return Err(format!(
            "Phoenix lists spline {} for {}, but the program derives {spline}",
            market.spline_pubkey, market.symbol
        ));
    }
    if program.global_config != pubkey(&trading.keys.global_config, "global config")? {
        return Err(format!(
            "Phoenix lists global config {}, but the program derives {}",
            trading.keys.global_config, program.global_config
        ));
    }
    let authority = config.signer.pubkey();
    let trader = trader_account(
        &config.program_id,
        &authority,
        config.trader_pda_index,
        config.subaccount_index,
    )
    .map_err(|error| error.to_string())?;
    let keys = |list: &[String], what: &str| -> Result<Vec<Pubkey>, String> {
        if list.is_empty() {
            return Err(format!("the Phoenix exchange view lists no {what}"));
        }
        list.iter().map(|key| pubkey(key, what)).collect()
    };
    let accounts = MarketAccounts {
        program,
        authority,
        trader_account: trader,
        perp_asset_map: pubkey(&trading.keys.perp_asset_map, "perp asset map")?,
        global_trader_index: keys(&trading.keys.global_trader_index, "global trader index")?,
        active_trader_buffer: keys(&trading.keys.active_trader_buffer, "active trader buffer")?,
        orderbook,
        spline_collection: spline,
    };
    let rpc = SolanaRpcClient::new(config.rpc_url.clone()).map_err(|error| error.to_string())?;
    let priority_fee = match config.priority_fee_lamports {
        Some(lamports) => PriorityFeeCache::fixed(lamports),
        None => runtime.block_on(PriorityFeeCache::start_polling(
            rpc.clone(),
            vec![orderbook, config.program_id],
            config.compute_unit_limit,
            config.max_priority_fee_lamports,
        )),
    };
    let sender = TxSender {
        rpc,
        extra_urls: config.send_urls.clone(),
        blockhash: BlockhashCache::new(DEFAULT_BLOCKHASH_TTL, config.commitment),
        signer: config.signer,
        accounts,
        // The node retries the send until the blockhash expires.
        options: SendTransactionOptions {
            skip_preflight: config.skip_preflight,
            preflight_commitment: config.commitment,
            max_retries: None,
        },
        compute_unit_limit: config.compute_unit_limit,
        priority_fee,
        sweeps: AtomicU32::new(0),
    };

    // 3. The trader account, its fees, and what it rests.
    let authority_text = authority.to_string();
    let state = runtime.block_on(fetch_snapshot(
        &http,
        &config.rest_url,
        &authority_text,
        config.trader_pda_index,
    ))?;
    subaccount(&state, config.subaccount_index)?;
    let maker_fee_bps = config
        .maker_fee_bps
        .unwrap_or(market.maker_fee * 10_000.0 * state.snapshot.maker_fee_override_multiplier);
    let taker_fee_bps = config
        .taker_fee_bps
        .unwrap_or(market.taker_fee * 10_000.0 * state.snapshot.taker_fee_override_multiplier);
    let (cancelled_at_startup, cancelled_at, swept) = {
        let pending_symbols = config
            .pending_markets
            .iter()
            .map(|(instrument, asset)| {
                find_market(&trading, instrument, *asset).map(|m| m.symbol.as_str())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut resting = StartupOrders {
            pending_symbols,
            runtime,
            http: &http,
            rest_url: &config.rest_url,
            authority: authority_text.clone(),
            trader_pda_index: config.trader_pda_index,
            subaccount: config.subaccount_index,
            symbol: &market.symbol,
            sender: &sender,
            cancelled_at: None,
            swept: Default::default(),
        };
        let count =
            cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.to_string())?;
        (count, resting.cancelled_at, resting.swept)
    };

    // 4. The stream, and the position it starts from.
    let (socket, first) = runtime.block_on(open_socket(
        &config.ws_url,
        &authority_text,
        config.trader_pda_index,
    ))?;
    let Payload::Snapshot(snapshot) = &first.payload else {
        return Err("the Phoenix stream's first message is not a snapshot".to_string());
    };
    let start = snapshot
        .subaccount(config.subaccount_index)
        .ok_or_else(|| {
            format!(
                "the Phoenix stream lists no subaccount {}",
                config.subaccount_index
            )
        })?;
    let rules = MarketRules {
        symbol: market.symbol.clone(),
        instrument: config.instrument.clone(),
        price_tick,
        quantity_step,
        maker_fee_bps,
        taker_fee_bps,
        maker_fee_configured: config.maker_fee_bps.is_some(),
        taker_fee_configured: config.taker_fee_bps.is_some(),
    };
    let seed = u128::from(rand::random::<u64>()) << 64;
    let mut tracker = Tracker::new(rules, config.subaccount_index, seed);
    tracker.start(start, first.cursor(), cancelled_at)?;
    tracker.terminal_seqs = swept;
    let starting_position = tracker.rules().quantity(tracker.position_lots());

    let info = PhoenixStartupInfo {
        definition,
        starting_position,
        cancelled_at_startup,
        authority: authority_text.clone(),
        trader_account: trader.to_string(),
        maker_fee_bps,
        taker_fee_bps,
    };
    let session = Session {
        http,
        rest_url: config.rest_url,
        sender: std::sync::Arc::new(sender),
        tracker,
        commands,
        output,
        untimed: timing::ActionTimings::default(),
        socket: Some(socket),
        ws_url: config.ws_url,
        authority: authority_text,
        trader_pda_index: config.trader_pda_index,
        limits,
        shutdown_grace: config.shutdown_grace,
        sent_at: HashMap::new(),
    };
    Ok((info, session))
}

/// What wallet telemetry reads for a Phoenix trader.
#[derive(Clone, Debug)]
pub struct PhoenixBalanceParams {
    pub rest_url: String,
    pub rpc_url: String,
    /// The signing wallet, base58.
    pub authority: String,
    pub trader_pda_index: u8,
    pub subaccount_index: u8,
    pub venue_symbol: String,
    pub instrument: String,
    /// The market's base lot, as a decimal (`MarketDefinition::quantity_step`).
    pub quantity_step: String,
}

/// The trader's collateral, the wallet's SOL for fees, and the position.
pub(crate) fn read_wallet_balances_blocking(
    params: &PhoenixBalanceParams,
) -> Result<Vec<WalletBalance>, String> {
    let quantity_step = DecimalStep::parse(&params.quantity_step, VENUE, "quantity step")?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("tokio runtime error: {error}"))?;
    let http = reqwest::Client::builder()
        .timeout(REST_TIMEOUT)
        .build()
        .map_err(|error| error.to_string())?;
    let state = runtime.block_on(fetch_snapshot(
        &http,
        &params.rest_url,
        &params.authority,
        params.trader_pda_index,
    ))?;
    let sub = subaccount(&state, params.subaccount_index)?;
    let collateral = wire::parse_i64(&sub.collateral, "collateral")?;
    let position = sub.position_lots(&params.venue_symbol)?;
    let rpc = SolanaRpcClient::new(params.rpc_url.clone()).map_err(|error| error.to_string())?;
    let owner = pubkey(&params.authority, "authority")?;
    let lamports = runtime
        .block_on(rpc.get_balance(&owner, Commitment::Confirmed))
        .map_err(|error| error.to_string())?;
    let collateral_step = DecimalStep::parse(COLLATERAL_LOT, VENUE, "collateral lot")?;
    Ok(vec![
        WalletBalance {
            asset: COLLATERAL_ASSET.to_string(),
            amount: collateral_step.format_signed_units(i128::from(collateral)),
            kind: "deposited collateral".to_string(),
        },
        WalletBalance {
            asset: "SOL".to_string(),
            amount: format!("{}", lamports as f64 / LAMPORTS_PER_SOL),
            kind: "wallet".to_string(),
        },
        WalletBalance {
            asset: params.instrument.clone(),
            amount: quantity_step.format_signed_units(i128::from(position)),
            kind: "position".to_string(),
        },
    ])
}

/// `instrument`'s market definition, read from the live exchange view.
pub fn fetch_definition_blocking(
    rest_url: &str,
    instrument: &InstrumentId,
    asset_id: Option<u32>,
) -> Result<MarketDefinition, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("tokio runtime error: {error}"))?;
    let http = reqwest::Client::builder()
        .timeout(REST_TIMEOUT)
        .build()
        .map_err(|error| error.to_string())?;
    let url = format!("{}/v1/view/exchange", rest_url.trim_end_matches('/'));
    let view_json: Value =
        runtime.block_on(crate::market_rest::get_json(&http, "PHOENIX", &url))?;
    let trading: TradingView = serde_json::from_value(view_json.clone())
        .map_err(|error| format!("bad Phoenix exchange view: {error}"))?;
    let market = find_market(&trading, instrument, asset_id)?;
    let listing: ExchangeView = serde_json::from_value(view_json)
        .map_err(|error| format!("bad Phoenix exchange view: {error}"))?;
    definition_of(&listing, market)
}
