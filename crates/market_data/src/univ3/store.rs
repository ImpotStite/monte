//! On-disk format for Uniswap v3 pools.
//!
//! Two typed Avro datasets under `{root}/univ3/{chain_id}/`:
//! - `incremental/{pool_address}/{YYYY}/{MM}/{DD}/{first}_{last}.avro`: one
//!   row per pool event, in chain order, as logged.
//! - `snapshot/{pool_address}/{YYYY}/{MM}/{DD}/{ts}_{ts}.avro`: the pool's
//!   whole state after a block, every minute, to seed replay.
//!
//! Amounts and liquidity are raw integers as decimal strings.
use super::events::PoolEvent;
use crate::clmm::EventContext;
use crate::clmm::pool::PoolState;
use anyhow::{Context, Result};
use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub(crate) const INCREMENTAL_SCHEMA: &str = include_str!("../../schemas/univ3_pool_event.avsc");
pub(crate) const SNAPSHOT_SCHEMA: &str = include_str!("../../schemas/univ3_pool_snapshot.avsc");

pub(crate) static INCREMENTAL: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid incremental schema"));
pub(crate) static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid snapshot schema"));

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    Swap,
    Mint,
    Burn,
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
    pub recipient: Option<String>,
    pub owner: Option<String>,
    pub amount0: Option<String>,
    pub amount1: Option<String>,
    pub sqrt_price_x96: Option<String>,
    pub liquidity: Option<String>,
    pub tick: Option<i32>,
    pub tick_lower: Option<i32>,
    pub tick_upper: Option<i32>,
    pub amount: Option<String>,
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
        recipient: None,
        owner: None,
        amount0: None,
        amount1: None,
        sqrt_price_x96: None,
        liquidity: None,
        tick: None,
        tick_lower: None,
        tick_upper: None,
        amount: None,
        received_timestamp_ns: None,
    };
    match event {
        PoolEvent::Swap {
            sender,
            recipient,
            amount0,
            amount1,
            sqrt_price_x96,
            liquidity,
            tick,
        } => StoredEvent {
            sender: Some(sender.clone()),
            recipient: Some(recipient.clone()),
            amount0: Some(amount0.to_string()),
            amount1: Some(amount1.to_string()),
            sqrt_price_x96: Some(sqrt_price_x96.to_string()),
            liquidity: Some(liquidity.to_string()),
            tick: Some(*tick),
            ..base(StoredEventType::Swap)
        },
        PoolEvent::Mint {
            sender,
            owner,
            tick_lower,
            tick_upper,
            amount,
            amount0,
            amount1,
        } => StoredEvent {
            sender: Some(sender.clone()),
            owner: Some(owner.clone()),
            tick_lower: Some(*tick_lower),
            tick_upper: Some(*tick_upper),
            amount: Some(amount.to_string()),
            amount0: Some(amount0.to_string()),
            amount1: Some(amount1.to_string()),
            ..base(StoredEventType::Mint)
        },
        PoolEvent::Burn {
            owner,
            tick_lower,
            tick_upper,
            amount,
            amount0,
            amount1,
        } => StoredEvent {
            owner: Some(owner.clone()),
            tick_lower: Some(*tick_lower),
            tick_upper: Some(*tick_upper),
            amount: Some(amount.to_string()),
            amount0: Some(amount0.to_string()),
            amount1: Some(amount1.to_string()),
            ..base(StoredEventType::Burn)
        },
    }
}

/// A row's event and where it was logged.
pub(crate) fn from_stored_event(row: &StoredEvent) -> Result<(PoolEvent, EventContext)> {
    fn field<'a, T>(value: &'a Option<T>, name: &str) -> Result<&'a T> {
        value
            .as_ref()
            .with_context(|| format!("stored UNIV3 event has no {name}"))
    }
    fn parse<T: std::str::FromStr>(value: &Option<String>, name: &str) -> Result<T> {
        field(value, name)?
            .parse()
            .map_err(|_| anyhow::anyhow!("stored UNIV3 {name} is not a number"))
    }
    let event = match row.event_type {
        StoredEventType::Swap => PoolEvent::Swap {
            sender: field(&row.sender, "sender")?.clone(),
            recipient: field(&row.recipient, "recipient")?.clone(),
            amount0: parse(&row.amount0, "amount0")?,
            amount1: parse(&row.amount1, "amount1")?,
            sqrt_price_x96: parse(&row.sqrt_price_x96, "sqrtPriceX96")?,
            liquidity: parse(&row.liquidity, "liquidity")?,
            tick: *field(&row.tick, "tick")?,
        },
        StoredEventType::Mint => PoolEvent::Mint {
            sender: field(&row.sender, "sender")?.clone(),
            owner: field(&row.owner, "owner")?.clone(),
            tick_lower: *field(&row.tick_lower, "tickLower")?,
            tick_upper: *field(&row.tick_upper, "tickUpper")?,
            amount: parse(&row.amount, "amount")?,
            amount0: parse(&row.amount0, "amount0")?,
            amount1: parse(&row.amount1, "amount1")?,
        },
        StoredEventType::Burn => PoolEvent::Burn {
            owner: field(&row.owner, "owner")?.clone(),
            tick_lower: *field(&row.tick_lower, "tickLower")?,
            tick_upper: *field(&row.tick_upper, "tickUpper")?,
            amount: parse(&row.amount, "amount")?,
            amount0: parse(&row.amount0, "amount0")?,
            amount1: parse(&row.amount1, "amount1")?,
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

/// The pool's state a snapshot row holds. A v3 pool's protocol fee never
/// changes what a swapper pays, so its state keeps none.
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
        protocol_fee: 0,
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
            block_number: 126_600_889,
            transaction_index: 3,
            log_index: 0xd9,
            transaction_hash: "0x07".to_owned(),
        }
    }

    fn round_trip(event: PoolEvent) {
        let row = to_stored_event(&event, &ctx());
        let value = apache_avro::to_value(&row)
            .unwrap()
            .resolve(&INCREMENTAL)
            .unwrap();
        let back: StoredEvent = apache_avro::from_value(&value).unwrap();
        assert_eq!(back, row);
        assert_eq!(from_stored_event(&back).unwrap(), (event, ctx()));
    }

    #[test]
    fn every_event_round_trips_through_its_row() {
        round_trip(PoolEvent::Swap {
            sender: "0xfe31".to_owned(),
            recipient: "0xbfcd".to_owned(),
            amount0: -99_151_896_513_789_902_136,
            amount1: 874_856,
            sqrt_price_x96: "7430967612713045534969".parse().unwrap(),
            liquidity: 3_749_703_481_471_636_580,
            tick: -323_660,
        });
        round_trip(PoolEvent::Mint {
            sender: "0x7197".to_owned(),
            owner: "0x7197".to_owned(),
            tick_lower: -324_540,
            tick_upper: -323_640,
            amount: 294_142_476_488_481_141,
            amount0: "3119966962152246918370".parse().unwrap(),
            amount1: "1187626744".parse().unwrap(),
        });
        round_trip(PoolEvent::Burn {
            owner: "0x7197".to_owned(),
            tick_lower: -323_880,
            tick_upper: -322_980,
            amount: 293_243_458_078_815_569,
            amount0: "104496130970111207825455".parse().unwrap(),
            amount1: "300995162".parse().unwrap(),
        });
    }

    #[test]
    fn a_snapshot_round_trips_the_pools_state() {
        let pool = PoolState {
            sqrt_price_x96: "7430967612713045534969".parse().unwrap(),
            tick: -323_660,
            liquidity: 3_749_703_481_471_636_580,
            protocol_fee: 0,
            dynamic_fee_pips: None,
            unstaked_fee_pips: None,
            net: BTreeMap::from([(-324_540, 5), (-323_640, -5)]),
        };
        let row = to_stored_snapshot(&pool, 9, 126_600_889, "0xabc").unwrap();
        let value = apache_avro::to_value(&row)
            .unwrap()
            .resolve(&SNAPSHOT)
            .unwrap();
        let back: StoredSnapshot = apache_avro::from_value(&value).unwrap();
        assert_eq!(back, row);
        assert_eq!(from_stored_snapshot(&back).unwrap(), pool);
    }
}
