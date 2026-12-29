//! On-disk Avro format for Pendle V2 AMM markets under `{root}/pendle/{chain_id}/`:
//! - `incremental/{market_address}_{pt|yt}/{YYYY}/{MM}/{DD}/{first}_{last}.avro`
//! - `snapshot/{market_address}_{pt|yt}/{YYYY}/{MM}/{DD}/{ts}_{ts}.avro`

use super::events::PendleEvent;
use super::math::PendlePoolState;
use crate::clmm::EventContext;
use anyhow::{Context, Result, ensure};
use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

pub(crate) const INCREMENTAL_SCHEMA: &str = include_str!("../../schemas/pendle_pool_event.avsc");
pub(crate) const SNAPSHOT_SCHEMA: &str = include_str!("../../schemas/pendle_pool_snapshot.avsc");

pub(crate) static INCREMENTAL: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid pendle event schema"));
pub(crate) static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid pendle snapshot schema"));

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    Swap,
    Mint,
    Burn,
    UpdateImpliedRate,
    NewInterestIndex,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    pub timestamp_ns: i64,
    pub block_number: i64,
    pub transaction_index: i64,
    pub log_index: i64,
    pub transaction_hash: String,
    pub event_type: StoredEventType,
    pub caller: Option<String>,
    pub receiver: Option<String>,
    pub net_pt_amount: Option<String>,
    pub net_sy_amount: Option<String>,
    pub net_lp_amount: Option<String>,
    pub net_sy_fee: Option<String>,
    pub net_sy_to_reserve: Option<String>,
    pub last_ln_implied_rate: Option<String>,
    pub py_index: Option<String>,
    #[serde(default)]
    pub is_yt_trade: bool,
    #[serde(default)]
    pub yt_amount: Option<String>,
    pub received_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshot {
    pub snapshot_timestamp_ns: i64,
    pub block_number: i64,
    pub block_hash: String,
    pub total_pt: String,
    pub total_sy: String,
    pub total_lp: String,
    pub scalar_root: String,
    pub ln_fee_rate_root: String,
    pub last_ln_implied_rate: String,
    pub py_index: String,
    pub expiry: i64,
    pub reserve_fee_percent: i32,
    /// When the recorder received the last block in the book; absent in files
    /// written before the field existed, and null when not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

pub(crate) fn to_stored_event(event: &PendleEvent, ctx: &EventContext) -> Result<StoredEvent> {
    let base = StoredEvent {
        timestamp_ns: i64::try_from(ctx.timestamp_ns)?,
        block_number: i64::try_from(ctx.block_number)?,
        transaction_index: i64::try_from(ctx.transaction_index)?,
        log_index: i64::try_from(ctx.log_index)?,
        transaction_hash: ctx.transaction_hash.clone(),
        event_type: StoredEventType::UpdateImpliedRate,
        caller: None,
        receiver: None,
        net_pt_amount: None,
        net_sy_amount: None,
        net_lp_amount: None,
        net_sy_fee: None,
        net_sy_to_reserve: None,
        last_ln_implied_rate: None,
        py_index: None,
        is_yt_trade: false,
        yt_amount: None,
        received_timestamp_ns: None,
    };
    Ok(match event {
        PendleEvent::Swap {
            caller,
            receiver,
            net_pt_out,
            net_sy_out,
            net_sy_fee,
            net_sy_to_reserve,
            last_ln_implied_rate,
            is_yt_trade,
            yt_amount,
        } => StoredEvent {
            event_type: StoredEventType::Swap,
            caller: Some(caller.clone()),
            receiver: Some(receiver.clone()),
            net_pt_amount: Some(net_pt_out.to_string()),
            net_sy_amount: Some(net_sy_out.to_string()),
            net_sy_fee: Some(net_sy_fee.to_string()),
            net_sy_to_reserve: Some(net_sy_to_reserve.to_string()),
            last_ln_implied_rate: last_ln_implied_rate.map(|r| r.to_string()),
            is_yt_trade: *is_yt_trade,
            yt_amount: yt_amount.map(|amount| amount.to_string()),
            ..base
        },
        PendleEvent::Mint {
            receiver,
            net_lp_minted,
            net_sy_used,
            net_pt_used,
            last_ln_implied_rate,
        } => StoredEvent {
            event_type: StoredEventType::Mint,
            caller: Some(receiver.clone()),
            net_pt_amount: Some(net_pt_used.to_string()),
            net_sy_amount: Some(net_sy_used.to_string()),
            net_lp_amount: Some(net_lp_minted.to_string()),
            last_ln_implied_rate: last_ln_implied_rate.map(|r| r.to_string()),
            ..base
        },
        PendleEvent::Burn {
            receiver_sy,
            receiver_pt,
            net_lp_burned,
            net_sy_out,
            net_pt_out,
            last_ln_implied_rate,
        } => StoredEvent {
            event_type: StoredEventType::Burn,
            caller: Some(receiver_sy.clone()),
            receiver: Some(receiver_pt.clone()),
            net_pt_amount: Some(net_pt_out.to_string()),
            net_sy_amount: Some(net_sy_out.to_string()),
            net_lp_amount: Some(net_lp_burned.to_string()),
            last_ln_implied_rate: last_ln_implied_rate.map(|r| r.to_string()),
            ..base
        },
        PendleEvent::UpdateImpliedRate { ln_implied_rate } => StoredEvent {
            event_type: StoredEventType::UpdateImpliedRate,
            last_ln_implied_rate: Some(ln_implied_rate.to_string()),
            ..base
        },
        PendleEvent::NewInterestIndex { py_index } => StoredEvent {
            event_type: StoredEventType::NewInterestIndex,
            py_index: Some(py_index.to_string()),
            ..base
        },
    })
}

fn req_i128(field: &Option<String>, name: &str) -> Result<i128> {
    field
        .as_deref()
        .with_context(|| format!("missing Pendle event field {name}"))?
        .parse()
        .with_context(|| format!("invalid i128 Pendle event field {name}"))
}

fn req_u128(field: &Option<String>, name: &str) -> Result<u128> {
    field
        .as_deref()
        .with_context(|| format!("missing Pendle event field {name}"))?
        .parse()
        .with_context(|| format!("invalid u128 Pendle event field {name}"))
}

fn opt_u128(field: &Option<String>, name: &str) -> Result<Option<u128>> {
    field
        .as_deref()
        .map(|v| {
            v.parse::<u128>()
                .with_context(|| format!("invalid u128 Pendle event field {name}"))
        })
        .transpose()
}

pub(crate) fn from_stored_event(row: &StoredEvent) -> Result<(PendleEvent, EventContext)> {
    let ctx = EventContext {
        timestamp_ns: u64::try_from(row.timestamp_ns).context("negative Pendle timestampNs")?,
        block_number: u64::try_from(row.block_number).context("negative Pendle blockNumber")?,
        transaction_index: u64::try_from(row.transaction_index)
            .context("negative Pendle transactionIndex")?,
        log_index: u64::try_from(row.log_index).context("negative Pendle logIndex")?,
        transaction_hash: row.transaction_hash.clone(),
    };
    let event = match row.event_type {
        StoredEventType::Swap => PendleEvent::Swap {
            caller: row.caller.clone().unwrap_or_default(),
            receiver: row.receiver.clone().unwrap_or_default(),
            net_pt_out: req_i128(&row.net_pt_amount, "netPtAmount")?,
            net_sy_out: req_i128(&row.net_sy_amount, "netSyAmount")?,
            net_sy_fee: req_u128(&row.net_sy_fee, "netSyFee")?,
            net_sy_to_reserve: req_u128(&row.net_sy_to_reserve, "netSyToReserve")?,
            last_ln_implied_rate: opt_u128(&row.last_ln_implied_rate, "lastLnImpliedRate")?,
            is_yt_trade: row.is_yt_trade,
            yt_amount: opt_u128(&row.yt_amount, "ytAmount")?,
        },
        StoredEventType::Mint => PendleEvent::Mint {
            receiver: row.caller.clone().unwrap_or_default(),
            net_lp_minted: req_u128(&row.net_lp_amount, "netLpAmount")?,
            net_sy_used: req_u128(&row.net_sy_amount, "netSyAmount")?,
            net_pt_used: req_u128(&row.net_pt_amount, "netPtAmount")?,
            last_ln_implied_rate: opt_u128(&row.last_ln_implied_rate, "lastLnImpliedRate")?,
        },
        StoredEventType::Burn => PendleEvent::Burn {
            receiver_sy: row.caller.clone().unwrap_or_default(),
            receiver_pt: row.receiver.clone().unwrap_or_default(),
            net_lp_burned: req_u128(&row.net_lp_amount, "netLpAmount")?,
            net_sy_out: req_u128(&row.net_sy_amount, "netSyAmount")?,
            net_pt_out: req_u128(&row.net_pt_amount, "netPtAmount")?,
            last_ln_implied_rate: opt_u128(&row.last_ln_implied_rate, "lastLnImpliedRate")?,
        },
        StoredEventType::UpdateImpliedRate => PendleEvent::UpdateImpliedRate {
            ln_implied_rate: req_u128(&row.last_ln_implied_rate, "lastLnImpliedRate")?,
        },
        StoredEventType::NewInterestIndex => PendleEvent::NewInterestIndex {
            py_index: req_u128(&row.py_index, "pyIndex")?,
        },
    };
    Ok((event, ctx))
}

pub(crate) fn to_stored_snapshot(
    pool: &PendlePoolState,
    snapshot_timestamp_ns: i64,
    block_number: u64,
    block_hash: &str,
) -> Result<StoredSnapshot> {
    Ok(StoredSnapshot {
        snapshot_timestamp_ns,
        block_number: i64::try_from(block_number)?,
        block_hash: block_hash.to_owned(),
        total_pt: pool.total_pt.to_string(),
        total_sy: pool.total_sy.to_string(),
        total_lp: pool.total_lp.to_string(),
        scalar_root: pool.scalar_root.to_string(),
        ln_fee_rate_root: pool.ln_fee_rate_root.to_string(),
        last_ln_implied_rate: pool.last_ln_implied_rate.to_string(),
        py_index: pool.py_index.to_string(),
        expiry: i64::try_from(pool.expiry)?,
        reserve_fee_percent: i32::from(pool.reserve_fee_percent),
        received_timestamp_ns: None,
    })
}

pub(crate) fn from_stored_snapshot(snapshot: &StoredSnapshot) -> Result<PendlePoolState> {
    ensure!(
        (0..=100).contains(&snapshot.reserve_fee_percent),
        "invalid stored Pendle reserveFeePercent {}",
        snapshot.reserve_fee_percent
    );
    Ok(PendlePoolState {
        total_pt: snapshot
            .total_pt
            .parse()
            .context("invalid stored Pendle totalPt")?,
        total_sy: snapshot
            .total_sy
            .parse()
            .context("invalid stored Pendle totalSy")?,
        total_lp: snapshot
            .total_lp
            .parse()
            .context("invalid stored Pendle totalLp")?,
        scalar_root: snapshot
            .scalar_root
            .parse()
            .context("invalid stored Pendle scalarRoot")?,
        expiry: u64::try_from(snapshot.expiry).context("negative stored Pendle expiry")?,
        ln_fee_rate_root: snapshot
            .ln_fee_rate_root
            .parse()
            .context("invalid stored Pendle lnFeeRateRoot")?,
        reserve_fee_percent: snapshot.reserve_fee_percent as u8,
        last_ln_implied_rate: snapshot
            .last_ln_implied_rate
            .parse()
            .context("invalid stored Pendle lastLnImpliedRate")?,
        py_index: snapshot
            .py_index
            .parse()
            .context("invalid stored Pendle pyIndex")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_and_snapshot_round_trip_through_avro() {
        let ctx = EventContext {
            timestamp_ns: 1_797_346_873_000_000_000,
            block_number: 131_042_226,
            transaction_index: 4,
            log_index: 97,
            transaction_hash: "0xabc".to_owned(),
        };
        let event = PendleEvent::Swap {
            caller: "0x8888".to_owned(),
            receiver: "0x9999".to_owned(),
            net_pt_out: -2_130_155_000_000_000_000_000,
            net_sy_out: 1_675_976_500_000_000_000_000,
            net_sy_fee: 354_800_000_000_000_000,
            net_sy_to_reserve: 283_900_000_000_000_000,
            last_ln_implied_rate: Some(48_498_295_276_769_233),
            is_yt_trade: true,
            yt_amount: Some(2_000_000_000_000_000_000_000),
        };
        let row = to_stored_event(&event, &ctx).unwrap();
        let val = apache_avro::to_value(&row)
            .unwrap()
            .resolve(&INCREMENTAL)
            .unwrap();
        let decoded: StoredEvent = apache_avro::from_value(&val).unwrap();
        assert_eq!(decoded, row);
        assert_eq!(from_stored_event(&decoded).unwrap(), (event, ctx));

        let state = PendlePoolState {
            total_pt: 6_439_981_011_968_969_223_184_988,
            total_sy: 5_350_338_913_335_879_107_022_296,
            total_lp: 5_867_731_671_742_178_651_248_252,
            scalar_root: 75_742_575_689_254_618_507,
            expiry: 1_801_094_400,
            ln_fee_rate_root: 1_440_392_983_174_847,
            reserve_fee_percent: 80,
            last_ln_implied_rate: 48_007_314_779_127_117,
            py_index: 1_263_510_328_141_625_962,
        };
        let snap =
            to_stored_snapshot(&state, 1_797_346_860_000_000_000, 131_042_226, "0xdead").unwrap();
        let snap_val = apache_avro::to_value(&snap)
            .unwrap()
            .resolve(&SNAPSHOT)
            .unwrap();
        let snap_back: StoredSnapshot = apache_avro::from_value(&snap_val).unwrap();
        assert_eq!(snap_back, snap);
        assert_eq!(from_stored_snapshot(&snap_back).unwrap(), state);
    }
}
