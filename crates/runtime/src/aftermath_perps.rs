//! Assembling the Aftermath Perpetuals live venue on Sui from runtime config
//! and environment secrets.
//!
//! Startup verifies every on-chain object once (`ClearingHouse`, both
//! `PriceFeedStorage` shared objects — auto-resolved by `storage_id` over Sui
//! GraphQL when omitted from config — `Account`, and `AuthorityCap`), refuses
//! frozen/paused markets and foreign-market resting orders, claims exclusive
//! locks on both the signer address and the Aftermath account, optionally
//! initializes the market position / sets leverage / sweeps resting orders when
//! `submit_enabled: true`, and spawns the `aftermath-perps-oe` worker thread.

use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use crate::{RuntimeBuildError, wallet_lock};
use monte_config::{
    AftermathCapabilityRole, AftermathFeedMode, AftermathIocOrderType, AftermathPerpsVenueConfig,
    VenueConfig,
};
use monte_execution::ExecutionError;
use monte_market_data::aftermath_perps::fetch_market_definition;
use monte_strategy::OrderSizeRules;
use monte_venues::sui::chain::objects::{MAINNET_GRAPHQL, ObjectReader};
use monte_venues::sui::chain::{AftermathStreamConfig, SuiFeedMode};
use monte_venues::sui::exec::{
    Address, Executor, GasLimits, GrpcTransport, HybridPqMultisigSigner, MlDsa65Signer, Ptb,
    Signer, SubmitPolicy, SuiAccountSigner, Transport, apply_net_gas_cost,
    assemble_address_balance,
};
use monte_venues::aftermath_perps::balances::fetch_account_snapshot_blocking;
use monte_venues::aftermath_perps::definition::{
    DEFAULT_API_URL as DEFAULT_AFPERPS_API_URL, MarketDefinition,
};
use monte_venues::aftermath_perps::order_entry::adapter::{
    AftermathPerpsOrderEntry, IocOrderMode, OrderEntryConfig,
};
use monte_venues::aftermath_perps::order_entry::calls::{
    CancelMode, SessionEnd, cancel_orders, create_market_position, leverage_to_margin_ratio_u256,
    set_position_initial_margin_ratio,
};
use monte_venues::aftermath_perps::order_entry::contracts::{
    BuilderCode, CapabilityRole, Deployment, Market, TradingAccount, account_from, market_from,
};
use monte_venues::aftermath_perps::order_entry::units::price_to_raw;
use monte_venues::aftermath_perps::order_entry::worker::{
    AftermathPerpsWorkerSettings, SuiChainContext, spawn_aftermath_perps_worker,
};
use monte_venues::resting_at_startup::{
    RestingAtStartup, RestingOrders, cancel_resting_at_startup,
};
use monte_venues::strategy_key;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 10;
const DEFAULT_PENDING_TIMEOUT_SECS: u64 = 30;
const DEFAULT_MAX_GAS_PRICE_MIST: u64 = 1_000;

pub fn aftermath_perps_venue_config(
    venue: &VenueConfig,
) -> Result<&AftermathPerpsVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::AftermathPerps(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn aftermath_perps_shutdown_grace(venue: &AftermathPerpsVenueConfig) -> Duration {
    Duration::from_secs(
        venue
            .shutdown_grace_secs
            .unwrap_or(DEFAULT_SHUTDOWN_GRACE_SECS),
    )
}

/// Parse a single Sui signing key string in Bech32 (`suiprivkey1...`), Base64
/// `sui.keystore` (`flag || key`), or raw 32-byte hex (`0x...` / 64 hex chars,
/// Ed25519) format.
pub fn parse_sui_signer(raw: &str) -> Result<SuiAccountSigner, String> {
    SuiAccountSigner::parse(raw).map_err(|err| err.to_string())
}

/// Loads the Sui signer key (`suiprivkey1...` Bech32, Base64 keystore key, or
/// 32-byte hex Ed25519 key) from `env_name`. Supports Ed25519 and post-quantum
/// ML-DSA-65 accounts.
pub fn load_sui_signer(env_name: &str) -> Result<SuiAccountSigner, RuntimeBuildError> {
    let raw = strategy_key::from_env_named(env_name).map_err(RuntimeBuildError::Venue)?;
    parse_sui_signer(&raw)
        .map_err(|err| RuntimeBuildError::Venue(format!("invalid Sui signing key in {env_name}: {err}")))
}

/// Loads a single-key (Ed25519 or ML-DSA-65) or 2-of-2 Hybrid Ed25519 + ML-DSA-65
/// multisig signer from the venue configuration, applying any configured Sui
/// Address Alias sender override.
pub fn load_sui_signer_for_venue(
    venue_config: &VenueConfig,
    venue: &AftermathPerpsVenueConfig,
) -> Result<(SuiAccountSigner, Option<(Address, Address)>), RuntimeBuildError> {
    let primary = load_sui_signer(venue_config.private_key_env())?;
    let signer = match venue.pq_private_key_env.as_deref() {
        Some(pq_env) => {
            let ed = match primary {
                SuiAccountSigner::Ed25519(ed) => ed,
                other => {
                    return Err(RuntimeBuildError::Venue(format!(
                        "pq_private_key_env requires primary {} to be an Ed25519 key, got {:?}",
                        venue_config.private_key_env(),
                        other.scheme()
                    )));
                }
            };
            let pq_raw = strategy_key::from_env_named(pq_env).map_err(RuntimeBuildError::Venue)?;
            let pq_trimmed = pq_raw.trim();
            let pq = if pq_trimmed.starts_with("suiprivkey") {
                MlDsa65Signer::from_suiprivkey(pq_trimmed)
            } else {
                MlDsa65Signer::from_base64(pq_trimmed)
            }
            .map_err(|err| {
                RuntimeBuildError::Venue(format!("invalid ML-DSA-65 key in {pq_env}: {err}"))
            })?;
            SuiAccountSigner::HybridMultisig(Box::new(HybridPqMultisigSigner::new(ed, pq)))
        }
        None => primary,
    };
    let key_addr = signer.key_address();
    match venue.sender_address.as_deref() {
        Some(raw) => {
            let alias_sender = parse_address(raw, "venue.sender_address")?;
            let alias = (alias_sender != key_addr).then_some((alias_sender, key_addr));
            Ok((signer.with_sender_address(alias_sender), alias))
        }
        None => Ok((signer, None)),
    }
}

/// Account identifier used for wallet telemetry and position reads.
pub fn aftermath_perps_account(venue: &AftermathPerpsVenueConfig) -> Result<String, String> {
    venue
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .ok_or_else(|| "venue.account_id is required for AftermathPerps".to_owned())
}

fn parse_address(raw: &str, field: &'static str) -> Result<Address, RuntimeBuildError> {
    Address::from_str(raw.trim()).map_err(|err| RuntimeBuildError::InvalidField {
        field,
        message: format!("invalid Sui address: {err}"),
    })
}

/// Refuse a configured instrument that is not the market at `venue.market_id`:
/// the strategy would price orders from one market's feed and send them to
/// another market's book.
fn check_instrument_is_market(
    instrument: &str,
    definition: &MarketDefinition,
) -> Result<(), RuntimeBuildError> {
    if definition.instrument == instrument {
        return Ok(());
    }
    Err(RuntimeBuildError::InvalidField {
        field: "venue.instrument",
        message: format!(
            "{instrument} is not the market at venue.market_id {}, which is {}",
            definition.clearing_house_id, definition.instrument
        ),
    })
}

fn build_deployment(venue: &AftermathPerpsVenueConfig) -> Result<Deployment, RuntimeBuildError> {
    let base = Deployment::mainnet();
    match (
        venue.call_package_override.as_deref(),
        venue.package_version_override,
    ) {
        (Some(pkg), Some(version)) => Ok(base.with_package_override(
            parse_address(pkg, "venue.call_package_override")?,
            version,
        )),
        (None, None) => Ok(base),
        _ => Err(RuntimeBuildError::InvalidField {
            field: "venue.call_package_override",
            message: "call_package_override and package_version_override must be set together"
                .to_owned(),
        }),
    }
}

/// Connect to Sui + Aftermath Perpetuals, verify every on-chain object, claim
/// wallet and account locks, optionally prepare the account on chain when
/// `submit_enabled: true`, and spawn the `aftermath-perps-oe` worker thread.
pub fn build_aftermath_perps_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = aftermath_perps_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let ioc_mode = match venue.ioc_order_type {
        AftermathIocOrderType::Ioc => IocOrderMode::ImmediateOrCancel,
        AftermathIocOrderType::Fok => IocOrderMode::FillOrKill,
        // Refused by config validation too: a market order carries no limit
        // price, and the order manager refuses a fill past the IOC limit.
        AftermathIocOrderType::Market => {
            return Err(RuntimeBuildError::InvalidField {
                field: "venue.ioc_order_type",
                message: "\"market\" is not supported: it sends no limit price".to_owned(),
            });
        }
    };
    let grpc_url = venue
        .grpc_url
        .as_deref()
        .ok_or(RuntimeBuildError::MissingField("venue.grpc_url"))?
        .trim()
        .to_owned();
    let graphql_url = venue
        .graphql_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(MAINNET_GRAPHQL)
        .to_owned();
    let api_url = venue
        .api_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_AFPERPS_API_URL)
        .to_owned();

    let market_addr = parse_address(
        venue
            .market_id
            .as_deref()
            .ok_or(RuntimeBuildError::MissingField("venue.market_id"))?,
        "venue.market_id",
    )?;
    let account_addr = parse_address(
        venue
            .account_id
            .as_deref()
            .ok_or(RuntimeBuildError::MissingField("venue.account_id"))?,
        "venue.account_id",
    )?;
    let cap_addr = parse_address(
        venue
            .capability_id
            .as_deref()
            .ok_or(RuntimeBuildError::MissingField("venue.capability_id"))?,
        "venue.capability_id",
    )?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot build Sui startup tokio runtime: {err}"))
        })?;

    // Before anything is signed: the instrument must be the market traded.
    let definition = rt
        .block_on(fetch_market_definition(
            &graphql_url,
            &api_url,
            &market_addr.to_string(),
        ))
        .map_err(|err| {
            RuntimeBuildError::Venue(format!(
                "cannot resolve the Aftermath market at {market_addr}: {err:#}"
            ))
        })?;
    check_instrument_is_market(instrument.as_str(), &definition)?;

    let (signer, sender_alias) = load_sui_signer_for_venue(venue_config, venue)?;
    let sender = signer.address();
    wallet_lock::claim(&sender.to_string())?;
    if let Some((_, key_addr)) = sender_alias
        && key_addr != sender
    {
        wallet_lock::claim(&key_addr.to_string())?;
    }
    wallet_lock::claim_account(&format!(
        "aftermath-perps-{}",
        account_addr.to_string().to_ascii_lowercase()
    ))?;

    let deployment = build_deployment(venue)?;
    let builder_code = match &venue.builder_code {
        Some(cfg) => Some(
            BuilderCode::from_bps(cfg.integrator_id, cfg.integrator_fee_bps)
                .map_err(RuntimeBuildError::Venue)?,
        ),
        None => None,
    };

    let (market, account, mut context, transport) = rt.block_on(async {
        let mut transport = GrpcTransport::connect(&grpc_url).map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot connect Sui gRPC {grpc_url}: {err}"))
        })?;
        let ch_obj = transport.object(market_addr).await.map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot read ClearingHouse {market_addr}: {err}"))
        })?;
        let (base_feed_addr, collat_feed_addr) = resolve_price_feeds(
            venue,
            &deployment,
            &graphql_url,
            &ch_obj,
        )
        .await?;
        let base_feed_obj = transport.object(base_feed_addr).await.map_err(|err| {
            RuntimeBuildError::Venue(format!(
                "cannot read base PriceFeedStorage {base_feed_addr}: {err}"
            ))
        })?;
        let collat_feed_obj = transport.object(collat_feed_addr).await.map_err(|err| {
            RuntimeBuildError::Venue(format!(
                "cannot read collateral PriceFeedStorage {collat_feed_addr}: {err}"
            ))
        })?;
        let market = market_from(&deployment, &ch_obj, &base_feed_obj, &collat_feed_obj)
            .map_err(|err| RuntimeBuildError::Venue(format!("invalid Aftermath market: {err}")))?;

        let cap_obj = transport.object(cap_addr).await.map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot read AuthorityCap {cap_addr}: {err}"))
        })?;
        let account_obj = transport.object(account_addr).await.map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot read Account {account_addr}: {err}"))
        })?;
        let account = account_from(&deployment, &market, sender, &cap_obj, &account_obj)
            .map_err(|err| RuntimeBuildError::Venue(format!("invalid Aftermath account: {err}")))?;
        if let Some(expected_role) = venue.capability_role {
            let expected = match expected_role {
                AftermathCapabilityRole::Admin => CapabilityRole::Admin,
                AftermathCapabilityRole::Assistant => CapabilityRole::Assistant,
            };
            if account.role != expected {
                return Err(RuntimeBuildError::Venue(format!(
                    "capability {cap_addr} has on-chain role {:?}, expected {:?}",
                    account.role, expected
                )));
            }
        }

        let epoch = transport
            .epoch()
            .await
            .map_err(|err| RuntimeBuildError::Venue(format!("cannot read Sui epoch: {err}")))?;
        let chain_digest = transport
            .chain_id()
            .await
            .map_err(|err| RuntimeBuildError::Venue(format!("cannot read Sui chain ID: {err}")))?;
        let balance_mist = transport
            .sui_address_balance(sender)
            .await
            .map_err(|err| {
                RuntimeBuildError::Venue(format!(
                    "cannot read SUI address balance for {sender}: {err}"
                ))
            })?;
        let seed_nonce = SuiAccountSigner::random_nonce_seed().map_err(|err| {
            RuntimeBuildError::Venue(format!("cannot seed Sui transaction nonce: {err}"))
        })?;
        let context = SuiChainContext {
            epoch: epoch.epoch,
            reference_gas_price: epoch.reference_gas_price,
            chain_digest,
            initial_sui_balance_mist: balance_mist,
            initial_nonce: seed_nonce,
        };
        Ok::<_, RuntimeBuildError>((market, account, context, transport))
    })?;

    price_to_raw(tick_size, market.grid).map_err(|reason| RuntimeBuildError::InvalidField {
        field: "venue.tick_size",
        message: format!(
            "tick_size {tick_size} does not land on the market's 9-decimal tick grid ({}): {reason:?}",
            market.grid.tick_size
        ),
    })?;
    let order_rules = crate::order_rules::aftermath_order_rules(&market);

    let submit_policy = if venue.submit_enabled {
        SubmitPolicy::Enabled
    } else {
        SubmitPolicy::Disabled
    };
    const DYNAMIC_MAX_GAS_PRICE_CEILING_MIST: u64 = 50_000;
    let max_price = match venue.gas_price_mist {
        Some(explicit) => explicit.max(DEFAULT_MAX_GAS_PRICE_MIST),
        None => context
            .reference_gas_price
            .clamp(DEFAULT_MAX_GAS_PRICE_MIST, DYNAMIC_MAX_GAS_PRICE_CEILING_MIST),
    };
    let gas_limits = GasLimits {
        max_budget: venue.max_gas_budget_mist,
        max_price,
    };
    let gas_price = venue
        .gas_price_mist
        .unwrap_or(context.reference_gas_price)
        .max(context.reference_gas_price);

    let target_market_hex = market_addr.to_string().to_ascii_lowercase();
    let mut startup = AftermathStartup {
        rt: &rt,
        api_url: &api_url,
        grpc_url: &grpc_url,
        deployment: &deployment,
        market: &market,
        account: &account,
        signer: &signer,
        sender,
        sender_alias,
        context: &mut context,
        gas_limits,
        gas_price,
        gas_budget: venue.max_gas_budget_mist,
        submit_policy,
        target_market_hex: &target_market_hex,
        instrument: instrument.as_str(),
        saw_own_position: false,
    };
    cancel_resting_at_startup(&mut startup, "AftermathPerps")
        .map_err(|err| RuntimeBuildError::Venue(err.message().to_owned()))?;
    let needs_position = !startup.saw_own_position;

    if submit_policy == SubmitPolicy::Enabled && (needs_position || venue.leverage.is_some()) {
        let mut startup_ptb = Ptb::new();
        if needs_position {
            create_market_position(&mut startup_ptb, &deployment, &market, &account).map_err(
                |err| RuntimeBuildError::Venue(format!("startup position init PTB: {err}")),
            )?;
        }
        if let Some(lev) = venue.leverage {
            let ratio = leverage_to_margin_ratio_u256(lev).map_err(RuntimeBuildError::Venue)?;
            set_position_initial_margin_ratio(
                &mut startup_ptb,
                &deployment,
                &market,
                &account,
                ratio,
            )
            .map_err(|err| RuntimeBuildError::Venue(format!("startup leverage PTB: {err}")))?;
        }
        let execution = submit_startup_ptb(
            &rt,
            &grpc_url,
            &signer,
            sender,
            sender_alias,
            &mut context,
            gas_limits,
            gas_price,
            venue.max_gas_budget_mist,
            startup_ptb,
        )
        .map_err(|err| RuntimeBuildError::Venue(format!("startup preparation PTB failed: {err}")))?;
        context.initial_sui_balance_mist =
            apply_net_gas_cost(context.initial_sui_balance_mist, execution.gas.net_cost());
    }

    let first_client_order_id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let feed_mode = match venue.feed_mode {
        AftermathFeedMode::Finalized => SuiFeedMode::Finalized,
        AftermathFeedMode::Executed => SuiFeedMode::Executed,
    };
    let stream_config = match venue.stream_url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(endpoint) => {
            let api_key = match venue.stream_api_key_env.as_deref() {
                Some(env_name) => {
                    Some(strategy_key::from_env_named(env_name).map_err(RuntimeBuildError::Venue)?)
                }
                None => None,
            };
            Some(AftermathStreamConfig {
                endpoint: endpoint.to_owned(),
                api_key,
            })
        }
        None => None,
    };
    let adapter = AftermathPerpsOrderEntry::new(
        OrderEntryConfig {
            deployment,
            market,
            account,
            instrument,
            session_end: SessionEnd {
                allocate_missing_margin: venue.allocate_missing_margin,
                deallocate_free_collateral: venue.deallocate_free_collateral,
            },
            order_ttl_ms: venue.order_ttl_ms,
            builder_code,
            ioc_mode,
        },
        first_client_order_id,
    );
    let settings = AftermathPerpsWorkerSettings {
        gas_limits,
        gas_price_mist: venue.gas_price_mist,
        gas_budget_mist: venue.max_gas_budget_mist,
        submit_policy,
        feed_mode,
        checkpoint_grpc_url: Some(grpc_url),
        stream_config,
        sender_alias,
        reconcile_timeout: Duration::from_secs(
            venue
                .pending_timeout_secs
                .unwrap_or(DEFAULT_PENDING_TIMEOUT_SECS),
        ),
        ..AftermathPerpsWorkerSettings::default()
    };
    let live = spawn_aftermath_perps_worker(adapter, transport, signer, context, settings)
        .map_err(|err| RuntimeBuildError::Venue(err.to_string()))?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

async fn resolve_price_feeds(
    venue: &AftermathPerpsVenueConfig,
    deployment: &Deployment,
    graphql_url: &str,
    ch_obj: &monte_venues::sui::exec::ObjectInfo,
) -> Result<(Address, Address), RuntimeBuildError> {
    if let (Some(base), Some(collat)) = (
        venue.base_price_feed_id.as_deref(),
        venue.collateral_price_feed_id.as_deref(),
    ) {
        return Ok((
            parse_address(base, "venue.base_price_feed_id")?,
            parse_address(collat, "venue.collateral_price_feed_id")?,
        ));
    }
    let storage_id = |name: &str| {
        ch_obj
            .json
            .as_ref()
            .and_then(|j| j.at(&["market_params", "core_params", name]))
            .and_then(monte_venues::sui::exec::Json::as_u64)
            .ok_or_else(|| {
                RuntimeBuildError::Venue(format!(
                    "ClearingHouse missing market_params.core_params.{name}"
                ))
            })
    };
    let base_sid = storage_id("base_storage_id")?;
    let collat_sid = storage_id("collateral_storage_id")?;
    let reader = ObjectReader::new(graphql_url);
    let feed_type = format!(
        "{}::price_feed_storage::PriceFeedStorage",
        deployment.oracle_package
    );
    let feeds = reader
        .objects_by_type_json(&feed_type)
        .await
        .map_err(|err| {
            RuntimeBuildError::Venue(format!(
                "cannot resolve PriceFeedStorage objects via Sui GraphQL: {err}"
            ))
        })?;
    let find = |sid: u64| {
        feeds
            .iter()
            .find(|(_, json)| {
                json["storage_id"]
                    .as_u64()
                    .or_else(|| json["storage_id"].as_str().and_then(|s| s.parse().ok()))
                    == Some(sid)
            })
            .map(|(id, _)| Address::new(*id))
    };
    let base_addr = match venue.base_price_feed_id.as_deref() {
        Some(raw) => parse_address(raw, "venue.base_price_feed_id")?,
        None => find(base_sid).ok_or_else(|| {
            RuntimeBuildError::Venue(format!(
                "no PriceFeedStorage object found for base_storage_id {base_sid}"
            ))
        })?,
    };
    let collat_addr = match venue.collateral_price_feed_id.as_deref() {
        Some(raw) => parse_address(raw, "venue.collateral_price_feed_id")?,
        None => find(collat_sid).ok_or_else(|| {
            RuntimeBuildError::Venue(format!(
                "no PriceFeedStorage object found for collateral_storage_id {collat_sid}"
            ))
        })?,
    };
    Ok((base_addr, collat_addr))
}

#[allow(clippy::too_many_arguments)]
fn submit_startup_ptb(
    rt: &tokio::runtime::Runtime,
    grpc_url: &str,
    signer: &SuiAccountSigner,
    sender: Address,
    sender_alias: Option<(Address, Address)>,
    context: &mut SuiChainContext,
    gas_limits: GasLimits,
    gas_price: u64,
    gas_budget: u64,
    ptb: Ptb,
) -> Result<monte_venues::sui::exec::Execution, String> {
    let tx = assemble_address_balance(
        sender,
        ptb.finish(),
        gas_price,
        gas_budget,
        context.epoch,
        context.chain_digest,
        context.initial_nonce,
    );
    context.initial_nonce = context.initial_nonce.wrapping_add(1);
    let sig = signer
        .sign_transaction(&tx)
        .map_err(|err| format!("startup PTB signing failed: {err}"))?;
    let transport = GrpcTransport::connect(grpc_url)
        .map_err(|err| format!("cannot connect Sui gRPC {grpc_url}: {err}"))?;
    let mut exec = Executor::new(transport)
        .with_gas_limits(gas_limits)
        .with_submit_policy(SubmitPolicy::Enabled);
    if let Some((alias_sender, alias_key)) = sender_alias {
        exec = exec.with_sender_alias(alias_sender, alias_key);
    }
    rt.block_on(exec.submit(&tx, &[sig]))
        .map_err(|err| err.to_string())
}

struct AftermathStartup<'a> {
    rt: &'a tokio::runtime::Runtime,
    api_url: &'a str,
    grpc_url: &'a str,
    deployment: &'a Deployment,
    market: &'a Market,
    account: &'a TradingAccount,
    signer: &'a SuiAccountSigner,
    sender: Address,
    sender_alias: Option<(Address, Address)>,
    context: &'a mut SuiChainContext,
    gas_limits: GasLimits,
    gas_price: u64,
    gas_budget: u64,
    submit_policy: SubmitPolicy,
    target_market_hex: &'a str,
    instrument: &'a str,
    saw_own_position: bool,
}

impl RestingAtStartup for AftermathStartup<'_> {
    type Order = u128;

    fn resting_orders(&mut self) -> Result<RestingOrders<u128>, ExecutionError> {
        let snapshot = fetch_account_snapshot_blocking(self.api_url, self.account.account_id)
            .map_err(|err| ExecutionError::new(err.to_string()))?;
        let other_market = snapshot.positions.iter().find_map(|pos| {
            (pos.market_id != self.target_market_hex && !pos.pending_order_ids.is_empty()).then(
                || {
                    ExecutionError::new(format!(
                        "AftermathPerps account {} has {} resting order(s) on foreign market {}; \
                         cancel them before trading {}",
                        self.account.account_id,
                        pos.pending_order_ids.len(),
                        pos.market_id,
                        self.instrument
                    ))
                },
            )
        });
        let own_pos = snapshot
            .positions
            .iter()
            .find(|pos| pos.market_id == self.target_market_hex);
        self.saw_own_position = own_pos.is_some();
        let own = own_pos
            .map(|pos| pos.pending_order_ids.clone())
            .unwrap_or_default();
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, orders: &[u128]) -> Result<(), ExecutionError> {
        if self.submit_policy != SubmitPolicy::Enabled {
            return Err(ExecutionError::new(
                "cannot cancel resting orders while submit_enabled is false",
            ));
        }
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            self.deployment,
            self.market,
            self.account,
            orders,
            CancelMode::SkipMissing,
        )
        .map_err(|err| ExecutionError::new(format!("startup cancel sweep PTB: {err}")))?;
        let execution = submit_startup_ptb(
            self.rt,
            self.grpc_url,
            self.signer,
            self.sender,
            self.sender_alias,
            self.context,
            self.gas_limits,
            self.gas_price,
            self.gas_budget,
            ptb,
        )
        .map_err(|err| ExecutionError::new(format!("startup cancel sweep failed: {err}")))?;
        self.context.initial_sui_balance_mist = apply_net_gas_cost(
            self.context.initial_sui_balance_mist,
            execution.gas.net_cost(),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::sui::exec::Ed25519Signer;

    #[test]
    fn parses_ed25519_hex_suiprivkey_base64_and_mldsa65_signers() {
        // Raw 32-byte hex Ed25519 (with and without 0x)
        let seed = [0x11u8; 32];
        let expected_ed = Ed25519Signer::from_secret_key(seed);
        let hex_key = format!("0x{}", "11".repeat(32));
        let parsed_hex = parse_sui_signer(&hex_key).unwrap();
        assert_eq!(parsed_hex.address(), expected_ed.address());
        assert!(!parsed_hex.is_post_quantum());

        // Ed25519 suiprivkey1... and Base64 keystore
        let ed_bech32 = expected_ed.to_suiprivkey().unwrap();
        assert_eq!(
            parse_sui_signer(&ed_bech32).unwrap().address(),
            expected_ed.address()
        );
        let ed_b64 = expected_ed.to_base64();
        assert_eq!(
            parse_sui_signer(&ed_b64).unwrap().address(),
            expected_ed.address()
        );

        // Post-quantum ML-DSA-65 suiprivkey1... and Base64 keystore
        let pq = MlDsa65Signer::generate().unwrap();
        let pq_parsed = parse_sui_signer(&pq.to_suiprivkey().unwrap()).unwrap();
        assert_eq!(pq_parsed.address(), pq.address());
        assert!(pq_parsed.is_post_quantum());
        let pq_b64 = parse_sui_signer(&pq.to_base64()).unwrap();
        assert_eq!(pq_b64.address(), pq.address());

        // Hybrid 2-of-2 Ed25519 + ML-DSA-65 multisig with Address Alias
        let hybrid = HybridPqMultisigSigner::new(expected_ed, pq);
        let alias = Address::new([0xaa; 32]);
        let aliased = SuiAccountSigner::HybridMultisig(Box::new(hybrid)).with_sender_address(alias);
        assert_eq!(aliased.address(), alias);
        assert_ne!(aliased.key_address(), alias);
        assert!(aliased.is_post_quantum());
    }

    #[test]
    fn an_instrument_that_is_not_the_configured_market_is_refused() {
        let btc = MarketDefinition {
            schema_version: 1,
            instrument: "AFPERPS.BTCUSDCP".to_owned(),
            clearing_house_id: format!("0x{}", "05".repeat(32)),
            kind: monte_venues::evm::market_definition::MarketKind::Perp,
            market_symbol: "BTCUSD".to_owned(),
            base: "BTC".to_owned(),
            quote: "USDC".to_owned(),
            collateral_coin_type: "0x2::usdc::USDC".to_owned(),
            collateral_decimals: 6,
            price_decimals: 9,
            size_decimals: 9,
            lot_size: 1,
            tick_size: 1_000_000,
        };
        assert!(check_instrument_is_market("AFPERPS.BTCUSDCP", &btc).is_ok());
        let err = check_instrument_is_market("AFPERPS.ETHUSDCP", &btc).unwrap_err();
        assert!(
            matches!(
                &err,
                RuntimeBuildError::InvalidField { field: "venue.instrument", message }
                    if message.contains("AFPERPS.BTCUSDCP")
            ),
            "{err:?}"
        );
    }
}
