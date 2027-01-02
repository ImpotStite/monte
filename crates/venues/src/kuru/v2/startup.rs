//! What a KURU2 venue reads from chain before it trades.
use super::lost_intent::{CHAIN_CATCH_UP, finalized_block_past_ts};
use super::*;
use crate::evm::abi::{address_word, encode_call, uint_word, word_to_u64};
use crate::evm::hex::{address_hex, parse_address};
use crate::evm::multicall::{
    MULTICALL3_ADDRESS, MulticallCall, decode_aggregate, encode_aggregate,
};
use crate::evm::signer::EvmLocalSigner;
use crate::kuru2::views::{self, MarketParams};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, STARTUP, cancel_resting};
use num_bigint::BigUint;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Read what a KURU2 market and account need before trading: the market's
/// scales and minimum, which account to trade, and that the signer may trade
/// it. Read-only; once every check has passed, the caller cancels what the
/// account rests with [`cancel_kuru2_resting_at_startup`].
pub fn fetch_kuru2_params(
    client: &KuruRpcTransactionClient,
    market_address: &str,
    account_id: Option<u64>,
    gas: Kuru2Gas,
) -> Result<KuruOrderBookParams, KuruClientError> {
    let call = |signature: &str, args: &[u128]| -> Result<Vec<u8>, KuruClientError> {
        let words: Vec<_> = args.iter().map(|arg| uint_word(*arg)).collect();
        Ok(client
            .rpc
            .eth_call(market_address, &encode_call(signature, &words))?)
    };
    let word = |data: &[u8], index: usize, field: &str| -> Result<u128, KuruClientError> {
        data.get(index * 32..index * 32 + 32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new(format!("KURU2 {field} is missing or too large")))
    };
    let data = call(views::GET_MARKET_PARAMS, &[])?;
    let market = MarketParams::decode(|index| word(&data, index, "getMarketParams"))?;
    let price_precision = u64::try_from(market.price_precision)
        .map_err(|_| KuruClientError::new("KURU2 pricePrecision exceeds u64"))?;
    let size_precision = market.size_precision;
    let tick_size = u64::try_from(market.tick_size)
        .map_err(|_| KuruClientError::new("KURU2 tickSize exceeds u64"))?;
    let min_quote_notional = market.min_quote_notional;
    let quote_decimals = word(
        &call(views::QUOTE_TOKEN_DECIMALS, &[])?,
        0,
        "quoteTokenDecimals",
    )?;
    let base_size_multiplier = word(
        &call(views::BASE_SIZE_MULTIPLIER, &[])?,
        0,
        "baseSizeMultiplier",
    )?;
    let market_state = word(&call(views::MARKET_STATE, &[])?, 0, "marketState")?;
    if market_state != 0 {
        return Err(KuruClientError::new(format!(
            "KURU2 market {market_address} is not active (marketState {market_state})"
        )));
    }
    let base_decimals = (base_size_multiplier * size_precision).ilog10();

    let account_core =
        format!(
            "0x{}",
            hex::encode(call(views::ACCOUNT_CORE, &[])?.get(12..32).ok_or_else(|| {
                KuruClientError::new("KURU2 accountCore() returned no address")
            })?)
        );
    // AccountCore views take an address argument, so encode by hand.
    let core_call = |signature: &str, words: &[[u8; 32]]| -> Result<Vec<u8>, KuruClientError> {
        Ok(client
            .rpc
            .eth_call(&account_core, &encode_call(signature, words))?)
    };
    let mut signer = [0u8; 32];
    signer[12..].copy_from_slice(&parse_evm_address("signer", &client.address_hex())?);

    let root_of_signer = word(
        &core_call("rootAccountIdOf(address)", &[signer])?,
        0,
        "rootAccountIdOf",
    )?;
    let account_id = match account_id {
        Some(account_id) => account_id,
        None if root_of_signer != 0 => root_of_signer as u64,
        None => {
            return Err(KuruClientError::new(format!(
                "signer {} has no KURU2 account; deposit into AccountCore {account_core} \
                 first or configure venue.account_id",
                client.address_hex()
            )));
        }
    };
    ensure_u40("account_id", account_id)?;
    let trade_permission = word(&core_call("ACCOUNT_PERMISSION_TRADE()", &[])?, 0, "TRADE")?;
    let authorized = word(
        &core_call(
            "isAuthorizedAccountSignerById(uint40,address,uint32)",
            &[
                uint_word(u128::from(account_id)),
                signer,
                uint_word(trade_permission),
            ],
        )?,
        0,
        "isAuthorizedAccountSignerById",
    )? != 0;
    if !authorized {
        return Err(KuruClientError::new(format!(
            "signer {} may not trade KURU2 account {account_id}; grant it TRADE with \
             kuru2_onboard",
            client.address_hex()
        )));
    }

    Ok(KuruOrderBookParams::new(
        price_precision,
        size_precision,
        base_decimals,
        u32::try_from(quote_decimals)
            .map_err(|_| KuruClientError::new("KURU2 quoteTokenDecimals exceeds u32"))?,
        Arc::new(Kuru2Context::new(
            account_id,
            market_address,
            tick_size,
            min_quote_notional,
            gas,
            SlotBook::with_occupants(&[]),
        )),
    ))
}

/// How KURU2 calls reach the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kuru2OrderEntry {
    /// Signed as trading-wallet intents and sent by Kuru Relay, which pays the
    /// gas. The signer must be an EIP-7702 delegated `KuruTradingWallet` with
    /// `TRADE` on the account.
    Relay,
    /// Sent as the signer's own transactions, paying its own gas.
    Direct,
}

impl Kuru2OrderEntry {
    /// The venue config's `order_entry`: `relay` (the default when unset)
    /// or `direct`.
    pub fn from_config(value: Option<&str>) -> Result<Self, KuruClientError> {
        // The setting moved from the environment to the venue config; one
        // left in a secrets file must not quietly disagree with it.
        if env::var_os("KURU2_ORDER_ENTRY").is_some() {
            return Err(KuruClientError::new(
                "KURU2_ORDER_ENTRY is no longer read; remove it and set venue.order_entry \
                 (relay or direct) in the runtime config",
            ));
        }
        match value {
            None | Some("relay") => Ok(Self::Relay),
            Some("direct") => Ok(Self::Direct),
            Some(other) => Err(KuruClientError::new(format!(
                "venue.order_entry must be relay or direct; got {other}"
            ))),
        }
    }
}

/// Extra trading keys, comma-separated, each granted `TRADE` on the same
/// account. Each one adds an intent in flight; see
/// `docs/architecture/kuru-relay.md`.
pub const ADDITIONAL_TRADING_KEYS: &str = "KURU2_ADDITIONAL_TRADING_KEYS";

/// Set up `entry` for the market in `params`. For Relay: check the signer
/// and every key in [`ADDITIONAL_TRADING_KEYS`] is a delegated trading wallet
/// that may trade the account, read each one's intent state, and log each
/// in. Read-only on chain, so it belongs with the checks before startup
/// cancels. Returns the additional keys' addresses, for the caller to lock.
pub fn connect_kuru2_order_entry(
    client: &mut KuruRpcTransactionClient,
    params: &KuruOrderBookParams,
    entry: Kuru2OrderEntry,
) -> Result<Vec<String>, KuruClientError> {
    let context = &params.kuru2;
    if entry == Kuru2OrderEntry::Direct {
        client.kuru2_relays = Vec::new();
        return Ok(Vec::new());
    }
    let mut signers = vec![client.signer.clone()];
    for key in env::var(ADDITIONAL_TRADING_KEYS)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|key| !key.is_empty())
    {
        let signer = EvmLocalSigner::from_private_key_hex(key)
            .map_err(|error| KuruClientError::new(format!("{ADDITIONAL_TRADING_KEYS}: {error}")))?;
        if signers
            .iter()
            .any(|known| known.address() == signer.address())
        {
            return Err(KuruClientError::new(format!(
                "{ADDITIONAL_TRADING_KEYS} repeats trading key {}",
                signer.address_hex()
            )));
        }
        signers.push(signer);
    }
    let relays = signers
        .into_iter()
        .map(|signer| Kuru2Relay::connect(client, context, signer))
        .collect::<Result<Vec<_>, _>>()?;
    let additional = relays.iter().skip(1).map(Kuru2Relay::wallet).collect();
    client.kuru2_relays = relays;
    Ok(additional)
}

/// Cancel the orders the account already rests in the market, so every slot
/// starts free (see [`crate::resting_at_startup`]).
///
/// Sending directly, this refuses an account with transactions pending: one a
/// previous run left could still place an order after the cancels have
/// looked. Through Relay there is no account nonce to check, and less need:
/// the cancel's intent nonce is a later millisecond than any an earlier run
/// signed, so once it lands an intent still in flight from before reverts with
/// `NonceTooLow`. One that lands first is caught by the read-back after the
/// cancels, and every intent expires after `KURU_RELAY_DEADLINE_SECS` anyway.
pub fn cancel_kuru2_resting_at_startup(
    client: &mut KuruRpcTransactionClient,
    params: &KuruOrderBookParams,
) -> Result<(), KuruClientError> {
    let started_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    cancel_kuru2_resting_at_startup_at(client, params, started_at, CHAIN_CATCH_UP)
}

fn cancel_kuru2_resting_at_startup_at(
    client: &mut KuruRpcTransactionClient,
    params: &KuruOrderBookParams,
    started_at: u64,
    catch_up: Duration,
) -> Result<(), KuruClientError> {
    let context = &params.kuru2;
    if client.kuru2_relays.is_empty() {
        // Kept, so the startup cancels and the live sender continue from it
        // rather than check again.
        client.startup_next_nonce = Some(next_nonce_none_pending(
            &client.rpc,
            &client.address_hex(),
            "KURU2",
        )?);
    }
    // Anchor startup slot reads to a finalized block stamped strictly after
    // startup began so a lagging or load-balanced node cannot return stale
    // empty slots and let an unmanaged order survive a restart.
    let (anchor, _) = finalized_block_past_ts(&client.rpc, started_at, catch_up, "startup time")?;
    cancel_kuru2_resting_slots(client, context, STARTUP, Some(anchor))?;
    Ok(())
}

/// Cancel every order the account rests in the market and confirm none is
/// left; `moment` (`startup`, `shutdown`) names the pass in logs and errors.
/// When `anchor` is given, the first read is pinned to that block rather than
/// `"latest"`, and each cancel advances the read block to the cancel's receipt
/// block. Returns how many cancels were sent.
pub(super) fn cancel_kuru2_resting_slots(
    client: &mut KuruRpcTransactionClient,
    context: &Kuru2Context,
    moment: &'static str,
    anchor: Option<u64>,
) -> Result<usize, KuruClientError> {
    cancel_resting(
        &mut RestingSlots {
            client,
            market_address: &context.market_address,
            account_id: context.account_id,
            gas: context.gas,
            moment,
            read_block: anchor,
        },
        "KURU2",
        moment,
    )
    .map_err(|error| KuruClientError::new(error.message()))
}

/// An order the account rests in the market, by the slot that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OccupiedSlot {
    pub slot: u8,
    pub order_id: u64,
}

/// One reconciliation read: every occupied slot and the AccountCore base
/// balance (free + reserved), all from the single block Multicall3 reports.
#[derive(Clone, Debug, PartialEq)]
pub struct ReconcileObservation {
    /// Block the Multicall3 `aggregate` call executed at.
    pub block_number: u64,
    pub occupied: Vec<OccupiedSlot>,
    pub base_balance: f64,
}

/// Per-call HTTP timeout for reconciliation RPC calls.
const RECONCILE_CALL_TIMEOUT: Duration = Duration::from_secs(5);
/// Overall wall-clock budget for one reconciliation pass (65 calls), bounding
/// tarpitting by a slow or hostile endpoint.
const RECONCILE_PASS_TIMEOUT: Duration = Duration::from_secs(20);

/// Read `getOrderId(account_id, slot)` for all [`slots::MAX_SLOTS`] slots at
/// `block` (e.g. `"latest"` or `"0x..."`), aborting if `deadline` is exceeded.
pub(crate) fn read_occupied_slots(
    rpc: &JsonRpc,
    market_address: &str,
    account_id: u64,
    block: &str,
    deadline: Option<Instant>,
) -> Result<Vec<OccupiedSlot>, ExecutionError> {
    let mut occupied = Vec::new();
    for slot in 0..slots::MAX_SLOTS {
        if deadline.is_some_and(|limit| Instant::now() >= limit) {
            return Err(ExecutionError::new(
                "KURU2 reconciliation pass timed out reading slots",
            ));
        }
        let data = rpc.eth_call_at(
            market_address,
            &encode_call(
                views::GET_ORDER_ID,
                &[
                    uint_word(u128::from(account_id)),
                    uint_word(u128::from(slot)),
                ],
            ),
            block,
        )?;
        let order_id = data
            .get(..32)
            .and_then(word_to_u128)
            .and_then(|id| u64::try_from(id).ok())
            .ok_or_else(|| ExecutionError::new("KURU2 getOrderId is missing or too large"))?;
        if order_id != 0 {
            occupied.push(OccupiedSlot { slot, order_id });
        }
    }
    Ok(occupied)
}

/// Read-only KURU2 state reader bound to an independent reconciliation RPC.
/// Resolves `accountCore()` and `baseToken()` and verifies `eth_chainId` once
/// at construction, then reads all 62 slots and AccountCore's free + reserved
/// base balance atomically in one Multicall3 `aggregate` `eth_call` per pass.
pub struct Kuru2ReconcileReader {
    rpc: JsonRpc,
    multicall_calldata: Vec<u8>,
    base_decimals: u32,
}

impl Kuru2ReconcileReader {
    pub fn new(
        rpc_url: impl Into<String>,
        market_address: impl Into<String>,
        account_id: u64,
        expected_chain_id: u64,
        base_decimals: u32,
    ) -> Result<Self, ExecutionError> {
        let rpc = JsonRpc::new(rpc_url, Some(RECONCILE_CALL_TIMEOUT))
            .map_err(|error| ExecutionError::new(error.to_string()))?;
        let chain_id = rpc
            .hex_u64("eth_chainId", json!([]))
            .map_err(|error| ExecutionError::new(format!("reconcile RPC eth_chainId: {error}")))?;
        if chain_id != expected_chain_id {
            return Err(ExecutionError::new(format!(
                "reconcile RPC chain id {chain_id} does not match primary chain id \
                 {expected_chain_id}"
            )));
        }
        let market_address = market_address.into();
        let market_bytes = parse_address(&market_address)
            .map_err(|error| ExecutionError::new(error.to_string()))?;
        let account_core = read_contract_address(&rpc, &market_address, "accountCore()")?;
        let account_core_bytes =
            parse_address(&account_core).map_err(|error| ExecutionError::new(error.to_string()))?;
        let base_token = read_contract_address(&rpc, &market_address, "baseToken()")?;
        let base_token_word = address_word(
            &parse_address(&base_token).map_err(|error| ExecutionError::new(error.to_string()))?,
        );

        let mut calls = Vec::with_capacity(usize::from(slots::MAX_SLOTS) + 2);
        for slot in 0..slots::MAX_SLOTS {
            calls.push(MulticallCall {
                target: market_bytes,
                call_data: encode_call(
                    views::GET_ORDER_ID,
                    &[
                        uint_word(u128::from(account_id)),
                        uint_word(u128::from(slot)),
                    ],
                ),
            });
        }
        let balance_args = [uint_word(u128::from(account_id)), base_token_word];
        calls.push(MulticallCall {
            target: account_core_bytes,
            call_data: encode_call("getBalance(uint40,address)", &balance_args),
        });
        calls.push(MulticallCall {
            target: account_core_bytes,
            call_data: encode_call("getSpotReservedBalance(uint40,address)", &balance_args),
        });

        Ok(Self {
            rpc,
            multicall_calldata: encode_aggregate(&calls),
            base_decimals,
        })
    }

    /// Read all 62 slots and the AccountCore base balance (free + reserved)
    /// atomically at one block via Multicall3 `aggregate`.
    pub fn read_state(&self) -> Result<ReconcileObservation, ExecutionError> {
        self.read_state_with_deadline(Instant::now() + RECONCILE_PASS_TIMEOUT)
    }

    fn read_state_with_deadline(
        &self,
        deadline: Instant,
    ) -> Result<ReconcileObservation, ExecutionError> {
        if Instant::now() >= deadline {
            return Err(ExecutionError::new(
                "KURU2 reconciliation pass timed out before multicall",
            ));
        }
        let raw = self
            .rpc
            .eth_call(MULTICALL3_ADDRESS, &self.multicall_calldata)
            .map_err(|error| ExecutionError::new(error.to_string()))?;
        decode_reconcile_observation(&raw, self.base_decimals)
    }
}

/// Decode the `aggregate` return of [`Kuru2ReconcileReader`]'s Multicall3
/// call: 62 `getOrderId` words, then `getBalance` and `getSpotReservedBalance`.
pub fn decode_reconcile_observation(
    raw: &[u8],
    base_decimals: u32,
) -> Result<ReconcileObservation, ExecutionError> {
    let (block_number, results) =
        decode_aggregate(raw).map_err(|error| ExecutionError::new(error.to_string()))?;
    let slot_count = usize::from(slots::MAX_SLOTS);
    if results.len() != slot_count + 2 {
        return Err(ExecutionError::new(format!(
            "KURU2 reconciliation multicall returned {} results, expected {}",
            results.len(),
            slot_count + 2
        )));
    }

    let mut occupied = Vec::new();
    for (idx, data) in results[..slot_count].iter().enumerate() {
        let order_id = data
            .get(..32)
            .and_then(word_to_u64)
            .ok_or_else(|| ExecutionError::new("KURU2 getOrderId is missing or too large"))?;
        if order_id != 0 {
            occupied.push(OccupiedSlot {
                slot: idx as u8,
                order_id,
            });
        }
    }
    let free_word = results[slot_count]
        .get(..32)
        .ok_or_else(|| ExecutionError::new("KURU2 getBalance returned fewer than 32 bytes"))?;
    let reserved_word = results[slot_count + 1].get(..32).ok_or_else(|| {
        ExecutionError::new("KURU2 getSpotReservedBalance returned fewer than 32 bytes")
    })?;
    let total = BigUint::from_bytes_be(free_word) + BigUint::from_bytes_be(reserved_word);
    Ok(ReconcileObservation {
        block_number,
        occupied,
        base_balance: biguint_to_f64(&total, base_decimals)?,
    })
}

fn read_contract_address(
    rpc: &JsonRpc,
    contract: &str,
    signature: &str,
) -> Result<String, ExecutionError> {
    let data = rpc
        .eth_call(contract, &encode_call(signature, &[]))
        .map_err(|error| ExecutionError::new(format!("reconcile RPC {signature}: {error}")))?;
    let word = data.get(..32).ok_or_else(|| {
        ExecutionError::new(format!("reconcile RPC {signature} returned short word"))
    })?;
    let mut address = [0u8; 20];
    address.copy_from_slice(&word[12..32]);
    Ok(address_hex(&address))
}

fn biguint_to_f64(raw: &BigUint, decimals: u32) -> Result<f64, ExecutionError> {
    let digits = raw.to_string();
    let decimal_str = if decimals == 0 {
        digits
    } else {
        let scale = decimals as usize;
        if digits.len() <= scale {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        } else {
            let (whole, frac) = digits.split_at(digits.len() - scale);
            format!("{whole}.{frac}")
        }
    };
    decimal_str
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| ExecutionError::new("KURU2 base balance is not a finite number"))
}

/// The account's slots in the market at startup, cancelled with one
/// `replaceBySlotPacked` of empty ops. Slots are per account and market, and
/// only this market's are read: unlike the other venues, an order the account
/// rests in another KURU2 market does not stop startup.
struct RestingSlots<'a> {
    client: &'a mut KuruRpcTransactionClient,
    market_address: &'a str,
    account_id: u64,
    gas: Kuru2Gas,
    /// `startup` or `shutdown`: names the cancel call.
    moment: &'static str,
    /// Block to pin slot reads to; `None` reads `"latest"`.
    read_block: Option<u64>,
}

impl RestingAtStartup for RestingSlots<'_> {
    type Order = OccupiedSlot;

    fn resting_orders(&mut self) -> Result<RestingOrders<OccupiedSlot>, ExecutionError> {
        let block = self
            .read_block
            .map_or_else(|| "latest".to_owned(), |number| format!("0x{number:x}"));
        read_occupied_slots(
            &self.client.rpc,
            self.market_address,
            self.account_id,
            &block,
            None,
        )
        .map(RestingOrders::own_only)
    }

    fn cancel(&mut self, orders: &[OccupiedSlot]) -> Result<(), ExecutionError> {
        let ops: Vec<_> = orders
            .iter()
            .map(|order| packed_op(order.slot, 0, 0, 0))
            .collect();
        let id = InternalOrderId::new(format!("{}-cancel", self.moment));
        let client_order_id = client_order_id_word(&[&id]);
        let label = format!("{} cancel", self.moment);
        let cancel_block = if !self.client.kuru2_relays.is_empty() {
            self.client
                .relay_startup_call(&WalletIntent::Replace { ops }, client_order_id, &label)
                .map_err(|error| ExecutionError::new(error.to_string()))?
        } else {
            let data = encode_replace(self.account_id, &ops, &client_order_id);
            self.client
                .send_startup_call(
                    self.market_address,
                    data,
                    self.gas.packed(ops.len()),
                    &label,
                )
                .map_err(|error| ExecutionError::new(error.to_string()))?
        };
        // Advance the pinned block to the cancel's receipt block so the
        // read-back sees the cancel and cannot fall back to an older node.
        self.read_block = match (self.read_block, cancel_block) {
            (Some(prev), Some(block)) => Some(prev.max(block)),
            (None, Some(block)) => Some(block),
            (Some(_), None) => {
                return Err(ExecutionError::new(format!(
                    "{label} receipt has no blockNumber"
                )));
            }
            (None, None) => None,
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use crate::resting_at_startup::cancel_resting_at_startup;
    use serde_json::{Value, json};

    const MARKET: &str = "0x2222222222222222222222222222222222222222";

    /// `getOrderId` for every slot: the given orders, and zero elsewhere.
    fn slot_reads(occupied: &[(u8, u64)]) -> Vec<(&'static str, Value)> {
        (0..slots::MAX_SLOTS)
            .map(|slot| {
                let order_id = occupied
                    .iter()
                    .find(|(occupied, _)| *occupied == slot)
                    .map_or(0, |(_, order_id)| *order_id);
                ("eth_call", json!({"result": format!("0x{order_id:064x}")}))
            })
            .collect()
    }

    /// Orders an earlier run left resting: cancelled in one packed call, then
    /// read back gone.
    #[test]
    fn cancels_the_slots_the_account_rests() {
        let mut script = slot_reads(&[(4, 700_001), (11, 700_002)]);
        script.extend([
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"result": {"status": "0x1"}}),
            ),
        ]);
        script.extend(slot_reads(&[]));
        let (url, server) = mock_rpc(script);
        // Public test key, used only against the in-process mock RPC server.
        let mut client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(10, 1),
        )
        .unwrap();
        let gas = Kuru2Gas::default();
        let cancelled = cancel_resting_at_startup(
            &mut RestingSlots {
                client: &mut client,
                market_address: MARKET,
                account_id: 7,
                gas,
                moment: "startup",
                read_block: None,
            },
            "KURU2",
        )
        .unwrap();
        assert_eq!(cancelled, 2);
        let params = server.join().unwrap();
        // The send is the call after the slot reads and the nonce checks, and
        // carries an empty op for exactly the two occupied slots.
        let raw = params[usize::from(slots::MAX_SLOTS) + 2][0]
            .as_str()
            .unwrap()
            .to_owned();
        let id = InternalOrderId::new("startup-cancel");
        let data = encode_replace(
            7,
            &[packed_op(4, 0, 0, 0), packed_op(11, 0, 0, 0)],
            &client_order_id_word(&[&id]),
        );
        assert!(raw.contains(&hex::encode(data)), "{raw}");
        // The live sender continues after the cancel's nonce rather than ask a
        // node that may not have seen it yet.
        let next = client
            .live_nonces()
            .allocate(|| -> Result<u64, ()> { panic!("the nonce is known") });
        assert_eq!(next, Ok(6));
    }

    fn startup_params() -> KuruOrderBookParams {
        let context = Arc::new(Kuru2Context::new(
            7,
            MARKET,
            100,
            10_000,
            Kuru2Gas::default(),
            SlotBook::with_occupants(&[]),
        ));
        KuruOrderBookParams::new(100_000_000, 1_000_000, 18, 6, context)
    }

    fn finalized(number: &str, timestamp: u64) -> (&'static str, Value) {
        (
            "eth_getBlockByNumber",
            json!({"result": {"number": number, "timestamp": format!("0x{timestamp:x}")}}),
        )
    }

    /// Startup refuses to proceed when the node's finalized block lags startup
    /// time, rather than reading stale empty slots and letting unmanaged orders
    /// survive a restart.
    #[test]
    fn startup_refuses_to_start_when_the_finalized_block_lags_startup_time() {
        let started_at = 1_000_000;
        let (url, server) = mock_rpc(vec![finalized("0x200", started_at)]);
        let mut client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(10, 1),
        )
        .unwrap();
        client.kuru2_relays = vec![Kuru2Relay::for_test_key(
            "http://127.0.0.1:1".into(),
            1,
            3,
            0,
            true,
        )];

        let error = cancel_kuru2_resting_at_startup_at(
            &mut client,
            &startup_params(),
            started_at,
            Duration::ZERO,
        )
        .unwrap_err();

        assert!(
            error.to_string().contains("not past startup time"),
            "{error}"
        );
        // No slot reads were attempted against a stale view.
        assert_eq!(server.join().unwrap().len(), 1);
    }

    /// Startup waits for a finalized block strictly past startup time and pins
    /// every slot read to that block, never `"latest"`.
    #[test]
    fn startup_pins_slot_reads_to_a_finalized_block_past_startup_time() {
        let started_at = 1_000_000;
        let mut script = vec![
            finalized("0x1ff", started_at),
            finalized("0x200", started_at + 1),
        ];
        script.extend(slot_reads(&[]));
        let (url, server) = mock_rpc(script);
        let mut client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(10, 1),
        )
        .unwrap();
        client.kuru2_relays = vec![Kuru2Relay::for_test_key(
            "http://127.0.0.1:1".into(),
            1,
            3,
            0,
            true,
        )];

        cancel_kuru2_resting_at_startup_at(
            &mut client,
            &startup_params(),
            started_at,
            Duration::from_secs(5),
        )
        .unwrap();

        let params = server.join().unwrap();
        assert_eq!(params[0], json!(["finalized", false]));
        assert_eq!(params[1], json!(["finalized", false]));
        for call in &params[2..] {
            assert_eq!(call[1], "0x200");
        }
    }

    /// An anchored cancel whose receipt omits `blockNumber` errors rather than
    /// silently degrading the confirmation read-back to unanchored `"latest"`.
    #[test]
    fn an_anchored_cancel_without_a_receipt_block_number_is_an_error() {
        let mut script = slot_reads(&[(4, 700_001)]);
        script.extend([
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"result": {"status": "0x1"}}),
            ),
        ]);
        let (url, server) = mock_rpc(script);
        let mut client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(10, 1),
        )
        .unwrap();
        let error = cancel_resting_at_startup(
            &mut RestingSlots {
                client: &mut client,
                market_address: MARKET,
                account_id: 7,
                gas: Kuru2Gas::default(),
                moment: "shutdown",
                read_block: Some(0x200),
            },
            "KURU2",
        )
        .unwrap_err();

        assert!(
            error.message().contains("receipt has no blockNumber"),
            "{}",
            error.message()
        );
        server.join().unwrap();
    }

    #[test]
    fn reconcile_reader_reads_all_62_slots_and_balances_in_one_multicall() {
        use crate::evm::hex::hex_data;
        use crate::evm::multicall::encode_aggregate_return;

        let mut slot_words: Vec<Vec<u8>> =
            vec![uint_word(0).to_vec(); usize::from(slots::MAX_SLOTS)];
        slot_words[2] = uint_word(9001).to_vec();
        slot_words[61] = uint_word(9002).to_vec();
        // Free = 7.5e6, reserved = 2.5e6 (6 decimals -> total 10.0).
        slot_words.push(uint_word(7_500_000).to_vec());
        slot_words.push(uint_word(2_500_000).to_vec());
        let return_refs: Vec<&[u8]> = slot_words.iter().map(Vec::as_slice).collect();
        let multicall_result = hex_data(encode_aggregate_return(0x123, &return_refs));

        let script = vec![
            ("eth_chainId", json!({"result": "0x8f"})),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000003333333333333333333333333333333333333333"}),
            ),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000004444444444444444444444444444444444444444"}),
            ),
            ("eth_call", json!({"result": multicall_result})),
        ];

        let (url, server) = mock_rpc(script);
        let reader = Kuru2ReconcileReader::new(url, MARKET, 7, 143, 6).unwrap();

        let observation = reader.read_state().unwrap();
        assert_eq!(observation.block_number, 0x123);
        assert_eq!(
            observation.occupied,
            vec![
                OccupiedSlot {
                    slot: 2,
                    order_id: 9001,
                },
                OccupiedSlot {
                    slot: 61,
                    order_id: 9002,
                },
            ]
        );
        let base_balance = observation.base_balance;
        assert!((base_balance - 10.0).abs() < 1e-12, "got {base_balance}");
        let params = server.join().unwrap();
        // 3 startup calls + 1 Multicall3 eth_call.
        assert_eq!(params.len(), 4);
        assert_eq!(params[3][0]["to"], MULTICALL3_ADDRESS);
        assert_eq!(params[3][1], "latest");
    }

    #[test]
    fn reconcile_reader_rejects_wrong_chain_id() {
        let (url, server) = mock_rpc(vec![("eth_chainId", json!({"result": "0x1"}))]);
        let err = Kuru2ReconcileReader::new(url, MARKET, 7, 143, 6)
            .err()
            .unwrap();
        assert!(
            err.message()
                .contains("chain id 1 does not match primary chain id 143"),
            "{}",
            err.message()
        );
        server.join().unwrap();
    }

    #[test]
    fn reconcile_reader_errors_on_truncated_slot_word_and_expired_deadline() {
        use crate::evm::hex::hex_data;
        use crate::evm::multicall::encode_aggregate_return;

        let mut bad_returns: Vec<Vec<u8>> =
            vec![uint_word(0).to_vec(); usize::from(slots::MAX_SLOTS) + 2];
        bad_returns[0] = vec![0x12, 0x34];
        let return_refs: Vec<&[u8]> = bad_returns.iter().map(Vec::as_slice).collect();
        let bad_multicall = hex_data(encode_aggregate_return(0x123, &return_refs));

        let script = vec![
            ("eth_chainId", json!({"result": "0x8f"})),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000003333333333333333333333333333333333333333"}),
            ),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000004444444444444444444444444444444444444444"}),
            ),
            ("eth_call", json!({"result": bad_multicall})),
        ];
        let (url, server) = mock_rpc(script);
        let reader = Kuru2ReconcileReader::new(url, MARKET, 7, 143, 6).unwrap();
        let err = reader.read_state().unwrap_err();
        assert!(
            err.message().contains("getOrderId is missing or too large"),
            "{}",
            err.message()
        );
        server.join().unwrap();

        // Expired pass deadline aborts before sending multicall.
        let (url, server) = mock_rpc(vec![
            ("eth_chainId", json!({"result": "0x8f"})),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000003333333333333333333333333333333333333333"}),
            ),
            (
                "eth_call",
                json!({"result": "0x0000000000000000000000004444444444444444444444444444444444444444"}),
            ),
        ]);
        let reader = Kuru2ReconcileReader::new(url, MARKET, 7, 143, 6).unwrap();
        let err = reader.read_state_with_deadline(Instant::now()).unwrap_err();
        assert!(err.message().contains("timed out"), "{}", err.message());
        server.join().unwrap();
    }
}

#[cfg(test)]
mod order_entry_tests {
    use super::*;

    #[test]
    fn order_entry_defaults_to_relay_and_refuses_anything_else() {
        assert_eq!(
            Kuru2OrderEntry::from_config(None).unwrap(),
            Kuru2OrderEntry::Relay
        );
        assert_eq!(
            Kuru2OrderEntry::from_config(Some("direct")).unwrap(),
            Kuru2OrderEntry::Direct
        );
        assert!(Kuru2OrderEntry::from_config(Some("both")).is_err());
    }
}
