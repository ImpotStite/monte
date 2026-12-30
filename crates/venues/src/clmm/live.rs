//! Shared RPC connection, startup resting-order sweep, and worker spawning
//! for Uniswap v3 and v4 live order entry across supported EVM chains.

use super::abi::{
    ClmmTarget, decode_active_order_ids, encode_active_order_ids, encode_cancel_all,
};
use super::venue::{ClmmExecutionVenue, ClmmGas, ClmmPoolParams};
use crate::evm::fees::FeeCaps;
use crate::evm::hex::address_hex;
use crate::evm::live::{LiveSettings, spawn_live_venue};
use crate::evm::transport::{
    ChainTransport, LogTopics, RpcTransport, RpcTransportConfig,
};
use crate::resting_at_startup::{
    RestingAtStartup, RestingOrders, cancel_resting, cancel_resting_at_startup,
};
use crate::worker::WorkerVenue;
use monte_execution::ExecutionError;
use std::time::Duration;

pub type ClmmLiveVenue = WorkerVenue;
pub type ClmmLiveSettings = LiveSettings;

/// Private keys are supplied explicitly; this type deliberately has no `Debug`.
pub struct ClmmRpcConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub executor_address: String,
    pub fees: FeeCaps,
    pub gas: ClmmGas,
    pub pending_timeout: Duration,
}

fn pool_log_topics(target: &ClmmTarget) -> LogTopics {
    match target {
        ClmmTarget::V3 { .. } => LogTopics(vec![vec![target.pool_swap_topic()]]),
        ClmmTarget::V4 { .. } => LogTopics(vec![
            vec![target.pool_swap_topic()],
            vec![target.pool_key_hash_hex()],
        ]),
    }
}

struct ClmmStartupSweep<'a> {
    transport: &'a mut RpcTransport,
    target: &'a ClmmTarget,
    gas: ClmmGas,
    sweep: bool,
}

impl RestingAtStartup for ClmmStartupSweep<'_> {
    type Order = u64;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let data = encode_active_order_ids(self.target.pool_key_hash());
        let raw = self.transport.eth_call(&data)?;
        decode_active_order_ids(&raw)
            .map(RestingOrders::own_only)
            .map_err(ExecutionError::new)
    }

    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError> {
        if orders.is_empty() {
            return Ok(());
        }
        let gas = self.gas.cancel_all(orders.len());
        let calls = vec![(encode_cancel_all(self.target), gas)];
        if self.sweep {
            self.transport.send_sweep_and_await_receipts(calls)
        } else {
            self.transport.send_and_await_receipts(calls)
        }
    }
}

/// Connect to the configured chain's RPC, cancel any pre-existing resting LP positions on
/// `params.target` through `MonteClmmExecutor`, and return the ready venue.
pub fn connect_clmm_venue(
    venue_name: &'static str,
    config: ClmmRpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    params.validate()?;
    let chain_id = params.chain_id;
    let gas = config.gas;
    let topics = pool_log_topics(&params.target);
    let pool_log_addr = address_hex(&params.target.pool_log_address());
    let mut transport = RpcTransport::connect(
        venue_name,
        chain_id,
        RpcTransportConfig {
            rpc_url: config.rpc_url,
            private_key_hex: config.private_key_hex,
            fees: config.fees,
            pending_timeout: config.pending_timeout,
        },
        config.executor_address,
        |_| Ok(topics),
    )?
    .with_log_address(pool_log_addr)?;

    let mut startup = ClmmStartupSweep {
        transport: &mut transport,
        target: &params.target,
        gas,
        sweep: false,
    };
    let cancelled = cancel_resting_at_startup(&mut startup, venue_name)?;
    if cancelled > 0 {
        eprintln!(
            "{venue_name}: cancelled {cancelled} resting LP position(s) at startup on {}",
            params.instrument
        );
    }

    let target_for_sweep = params.target.clone();
    let venue = ClmmExecutionVenue::new(transport, params)?
        .with_gas(gas)
        .with_fatal_sweep(Box::new(move |venue| {
            venue.transport_mut().sweep_after_fatal(|transport| {
                let mut sweep = ClmmStartupSweep {
                    transport,
                    target: &target_for_sweep,
                    gas,
                    sweep: true,
                };
                cancel_resting(&mut sweep, venue_name, "fatal error")
            })
        }));
    Ok(venue)
}

/// Spawn a `ClmmExecutionVenue` on its own `<venue>-oe` worker thread.
pub fn spawn_clmm_live_venue<T>(
    venue_name: &'static str,
    thread_name: &str,
    venue: ClmmExecutionVenue<T>,
    settings: ClmmLiveSettings,
) -> Result<ClmmLiveVenue, ExecutionError>
where
    T: ChainTransport + Send + 'static,
{
    spawn_live_venue(venue_name, thread_name, venue, settings)
}
