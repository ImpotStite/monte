//! On-disk format for Uniswap v4 pools.
//!
//! Two typed Avro datasets under `{root}/univ4/{chain_id}/`:
//! - `incremental/{pool_id}/{YYYY}/{MM}/{DD}/{first}_{last}.avro`: one row per
//!   pool manager event for the pool, in chain order, as logged.
//! - `snapshot/{pool_id}/{YYYY}/{MM}/{DD}/{ts}_{ts}.avro`: the pool's whole
//!   state after a block, every minute, to seed replay.
//!
//! Amounts and liquidity are raw integers as decimal strings, so nothing is
//! rounded; the book is drawn from them at replay.
use super::EventContext;
use super::events::PoolEvent;
use crate::clmm::pool::PoolState;
use anyhow::{Context, Result};
use apache_avro::Schema;
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub(crate) const INCREMENTAL_SCHEMA: &str = include_str!("../../schemas/univ4_pool_event.avsc");
pub(crate) const SNAPSHOT_SCHEMA: &str = include_str!("../../schemas/univ4_pool_snapshot.avsc");

pub(crate) static INCREMENTAL: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid incremental schema"));
pub(crate) static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid snapshot schema"));

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    Swap,
    ModifyLiquidity,
    ProtocolFeeUpdated,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    pub timestamp_ns: i64,
    pub block_number: i64,
    pub transaction_index: i64,
    pub log_index: i64,
    pub transaction_hash: String,
    pub event_type: StoredEventType,
    pub sender: Option<String>,
    pub amount0: Option<String>,
    pub amount1: Option<String>,
    pub sqrt_price_x96: Option<String>,
    pub liquidity: Option<String>,
    pub tick: Option<i32>,
    pub fee: Option<i32>,
    pub tick_lower: Option<i32>,
    pub tick_upper: Option<i32>,
    pub liquidity_delta: Option<String>,
    pub salt: Option<String>,
    pub protocol_fee: Option<i32>,
    /// When the recorder received the row's block; null when it was not
    /// received live. The engine sets it.
    pub received_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredTick {
    pub tick: i32,
    pub liquidity_net: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshot {
    pub snapshot_timestamp_ns: i64,
    pub block_number: i64,
    pub block_hash: String,
    pub sqrt_price_x96: String,
    pub tick: i32,
    pub liquidity: String,
    pub protocol_fee: i32,
    pub ticks: Vec<StoredTick>,
    /// When the recorder received the last block in the book; absent in files
    /// written before the field existed, and null when not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

/// A decoded event and where it was logged, as a row.
pub(crate) fn to_stored_event(event: &PoolEvent, ctx: &EventContext) -> StoredEvent {
    let base = |event_type| StoredEvent {
        timestamp_ns: ctx.timestamp_ns as i64,
        block_number: ctx.block_number as i64,
        transaction_index: ctx.transaction_index as i64,
        log_index: ctx.log_index as i64,
        transaction_hash: ctx.transaction_hash.clone(),
        event_type,
        sender: None,
        amount0: None,
        amount1: None,
        sqrt_price_x96: None,
        liquidity: None,
        tick: None,
        fee: None,
        tick_lower: None,
        tick_upper: None,
        liquidity_delta: None,
        salt: None,
        protocol_fee: None,
        received_timestamp_ns: None,
    };
    match event {
        PoolEvent::Swap {
            sender,
            amount0,
            amount1,
            sqrt_price_x96,
            liquidity,
            tick,
            fee,
        } => StoredEvent {
            sender: Some(sender.clone()),
            amount0: Some(amount0.to_string()),
            amount1: Some(amount1.to_string()),
            sqrt_price_x96: Some(sqrt_price_x96.to_string()),
            liquidity: Some(liquidity.to_string()),
            tick: Some(*tick),
            fee: Some(*fee as i32),
            ..base(StoredEventType::Swap)
        },
        PoolEvent::ModifyLiquidity {
            sender,
            tick_lower,
            tick_upper,
            liquidity_delta,
            salt,
        } => StoredEvent {
            sender: Some(sender.clone()),
            tick_lower: Some(*tick_lower),
            tick_upper: Some(*tick_upper),
            liquidity_delta: Some(liquidity_delta.to_string()),
            salt: Some(salt.clone()),
            ..base(StoredEventType::ModifyLiquidity)
        },
        PoolEvent::ProtocolFeeUpdated { protocol_fee } => StoredEvent {
            protocol_fee: Some(*protocol_fee as i32),
            ..base(StoredEventType::ProtocolFeeUpdated)
        },
    }
}

/// A row's event and where it was logged.
pub(crate) fn from_stored_event(row: &StoredEvent) -> Result<(PoolEvent, EventContext)> {
    fn field<'a, T>(value: &'a Option<T>, name: &str) -> Result<&'a T> {
        value
            .as_ref()
            .with_context(|| format!("stored UNIV4 event has no {name}"))
    }
    fn parse<T: std::str::FromStr>(value: &Option<String>, name: &str) -> Result<T> {
        field(value, name)?
            .parse()
            .map_err(|_| anyhow::anyhow!("stored UNIV4 {name} is not a number"))
    }
    let event = match row.event_type {
        StoredEventType::Swap => PoolEvent::Swap {
            sender: field(&row.sender, "sender")?.clone(),
            amount0: parse(&row.amount0, "amount0")?,
            amount1: parse(&row.amount1, "amount1")?,
            sqrt_price_x96: parse::<BigUint>(&row.sqrt_price_x96, "sqrtPriceX96")?,
            liquidity: parse(&row.liquidity, "liquidity")?,
            tick: *field(&row.tick, "tick")?,
            fee: u32::try_from(*field(&row.fee, "fee")?).context("negative stored fee")?,
        },
        StoredEventType::ModifyLiquidity => PoolEvent::ModifyLiquidity {
            sender: field(&row.sender, "sender")?.clone(),
            tick_lower: *field(&row.tick_lower, "tickLower")?,
            tick_upper: *field(&row.tick_upper, "tickUpper")?,
            liquidity_delta: parse(&row.liquidity_delta, "liquidityDelta")?,
            salt: field(&row.salt, "salt")?.clone(),
        },
        StoredEventType::ProtocolFeeUpdated => PoolEvent::ProtocolFeeUpdated {
            protocol_fee: u32::try_from(*field(&row.protocol_fee, "protocolFee")?)
                .context("negative stored protocol fee")?,
        },
    };
    let ctx = EventContext {
        timestamp_ns: u64::try_from(row.timestamp_ns).context("negative stored timestamp")?,
        block_number: u64::try_from(row.block_number).context("negative stored block")?,
        transaction_index: u64::try_from(row.transaction_index)
            .context("negative stored transaction index")?,
        log_index: u64::try_from(row.log_index).context("negative stored log index")?,
        transaction_hash: row.transaction_hash.clone(),
    };
    Ok((event, ctx))
}

/// The pool's state as a snapshot row, after block `block_number`.
pub(crate) fn to_stored_snapshot(
    pool: &PoolState,
    snapshot_timestamp_ns: i64,
    block_number: u64,
    block_hash: &str,
) -> Result<StoredSnapshot> {
    Ok(StoredSnapshot {
        snapshot_timestamp_ns,
        block_number: i64::try_from(block_number)?,
        block_hash: block_hash.to_owned(),
        sqrt_price_x96: pool.sqrt_price_x96.to_string(),
        tick: pool.tick,
        liquidity: pool.liquidity.to_string(),
        protocol_fee: i32::try_from(pool.protocol_fee)?,
        ticks: pool
            .net
            .iter()
            .map(|(tick, net)| StoredTick {
                tick: *tick,
                liquidity_net: net.to_string(),
            })
            .collect(),
        received_timestamp_ns: None,
    })
}

/// The pool's state a snapshot row holds.
pub(crate) fn from_stored_snapshot(snapshot: &StoredSnapshot) -> Result<PoolState> {
    let mut net = BTreeMap::new();
    for tick in &snapshot.ticks {
        let value: i128 = tick
            .liquidity_net
            .parse()
            .context("invalid stored liquidityNet")?;
        if value != 0 {
            net.insert(tick.tick, value);
        }
    }
    Ok(PoolState {
        sqrt_price_x96: snapshot
            .sqrt_price_x96
            .parse()
            .context("invalid stored sqrtPriceX96")?,
        tick: snapshot.tick,
        liquidity: snapshot
            .liquidity
            .parse()
            .context("invalid stored liquidity")?,
        protocol_fee: u32::try_from(snapshot.protocol_fee).context("negative protocol fee")?,
        dynamic_fee_pips: None,
        unstaked_fee_pips: None,
        net,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> EventContext {
        EventContext {
            timestamp_ns: 1_700_000_000_000_000_000,
            block_number: 126_321_690,
            transaction_index: 3,
            log_index: 87,
            transaction_hash: "0x0efe".to_owned(),
        }
    }

    fn round_trip(event: PoolEvent) {
        let row = to_stored_event(&event, &ctx());
        let value = apache_avro::to_value(&row).unwrap();
        let value = value.resolve(&INCREMENTAL).unwrap();
        let back: StoredEvent = apache_avro::from_value(&value).unwrap();
        assert_eq!(back, row);
        assert_eq!(from_stored_event(&back).unwrap(), (event, ctx()));
    }

    #[test]
    fn every_event_round_trips_through_its_row() {
        round_trip(PoolEvent::Swap {
            sender: "0x99d7ac6a6250ebd314ec1900e7fa497c4f2d6558".to_owned(),
            amount0: 3_278_223_309_347_028_100,
            amount1: -30_817,
            sqrt_price_x96: "7679673132090535276954".parse().unwrap(),
            liquidity: 6_554_416_632_640_121_367,
            tick: -323_002,
            fee: 500,
        });
        round_trip(PoolEvent::ModifyLiquidity {
            sender: "0x5b7ec4a94ff9bedb700fb82ab09d5846972f4016".to_owned(),
            tick_lower: -323_020,
            tick_upper: -322_920,
            liquidity_delta: -2_200_970_704_437_756_445,
            salt: "0x09f930".to_owned(),
        });
        round_trip(PoolEvent::ProtocolFeeUpdated {
            protocol_fee: 0x020010,
        });
    }

    #[test]
    fn a_snapshot_round_trips_the_pools_state() {
        let pool = PoolState {
            sqrt_price_x96: "7679673132090535276954".parse().unwrap(),
            tick: -323_002,
            liquidity: 6_554_416_632_640_121_367,
            protocol_fee: 0,
            dynamic_fee_pips: None,
            unstaked_fee_pips: None,
            net: BTreeMap::from([(-323_020, 5), (-322_920, -5), (-887_270, i128::MAX)]),
        };
        let row = to_stored_snapshot(&pool, 9, 126_321_690, "0xabc").unwrap();
        let value = apache_avro::to_value(&row).unwrap();
        let value = value.resolve(&SNAPSHOT).unwrap();
        let back: StoredSnapshot = apache_avro::from_value(&value).unwrap();
        assert_eq!(back, row);
        assert_eq!(from_stored_snapshot(&back).unwrap(), pool);
    }
}
