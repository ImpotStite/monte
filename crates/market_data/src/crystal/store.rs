//! On-disk format for the order-by-order Crystal feed.
//!
//! Two typed Avro datasets under `{root}/crystal/`:
//! - `incremental/{market_address}/{YYYY}/{MM}/{DD}/{first}_{last}.avro` — one
//!   row per order event (OrdersUpdated entry or Fill), in chain order.
//! - `snapshot/{market_address}/{YYYY}/{MM}/{DD}/{ts}_{ts}.avro` — a full
//!   per-order resting book at a pinned block, used to seed replay.
//!
//! Sizes are stored as raw venue units (decimal strings), so decoding is exact;
//! the replay layer converts to base units using the market's decimals.
use anyhow::{Context, Result};
use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::LazyLock,
};

pub(crate) const INCREMENTAL_SCHEMA: &str = include_str!("../../schemas/crystal_market_event.avsc");
pub(crate) const SNAPSHOT_SCHEMA: &str =
    include_str!("../../schemas/crystal_orderbook_snapshot.avsc");

pub(crate) static INCREMENTAL: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid incremental schema"));
pub(crate) static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid snapshot schema"));

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredSide {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    OrderPlaced,
    OrderCanceled,
    OrderDecreased,
    Fill,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    pub timestamp_ns: i64,
    pub block_number: i64,
    pub transaction_index: Option<i64>,
    pub log_index: i64,
    pub transaction_hash: Option<String>,
    pub event_type: StoredEventType,
    pub side: StoredSide,
    pub price_raw: String,
    pub order_id: String,
    pub size_raw: Option<String>,
    pub fill_raw: Option<String>,
    pub remaining_raw: Option<String>,
    /// Absent in files written before the field existed, hence the default.
    #[serde(default)]
    pub received_raw: Option<String>,
    #[serde(default)]
    pub maker: String,
    /// When the recorder received the row's block; absent in files written
    /// before the field existed, and null when it was not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshotOrder {
    pub side: StoredSide,
    pub price_raw: String,
    pub order_id: String,
    pub size_raw: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshot {
    pub snapshot_timestamp_ns: i64,
    pub block_number: i64,
    pub block_hash: String,
    pub orders: Vec<StoredSnapshotOrder>,
    /// When the recorder received the last block in the book; absent in files
    /// written before the field existed, and null when not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

use super::normalize::CrystalBlockContext;
use super::order_events::CrystalOrderEvent;
use monte_core::Side;

fn to_stored_side(side: Side) -> StoredSide {
    match side {
        Side::Buy => StoredSide::Buy,
        Side::Sell => StoredSide::Sell,
    }
}

fn from_stored_side(side: StoredSide) -> Side {
    match side {
        StoredSide::Buy => Side::Buy,
        StoredSide::Sell => Side::Sell,
    }
}

/// Encode a decoded order event plus its block context for storage. Order ids
/// are the raw on-chain pointer; the replay normalizer rebuilds the feed key
/// `"{price_raw}:{order_id}"` from the event.
pub(crate) fn to_stored_event(
    event: &CrystalOrderEvent,
    ctx: &CrystalBlockContext,
    maker: &str,
) -> StoredEvent {
    let base = |event_type, side, price_raw: u128, order_id: u128| StoredEvent {
        timestamp_ns: ctx.timestamp_ns as i64,
        block_number: ctx.block_number as i64,
        transaction_index: ctx.transaction_index.map(|index| index as i64),
        log_index: ctx.log_index as i64,
        transaction_hash: ctx.transaction_hash.clone(),
        event_type,
        side: to_stored_side(side),
        price_raw: price_raw.to_string(),
        order_id: order_id.to_string(),
        size_raw: None,
        fill_raw: None,
        remaining_raw: None,
        received_raw: None,
        maker: String::new(),
        received_timestamp_ns: None,
    };
    match *event {
        CrystalOrderEvent::Place {
            side,
            price_raw,
            order_id,
            size_raw,
        } => StoredEvent {
            size_raw: Some(size_raw.to_string()),
            ..base(StoredEventType::OrderPlaced, side, price_raw, order_id)
        },
        CrystalOrderEvent::Cancel {
            side,
            price_raw,
            order_id,
            size_raw,
        } => StoredEvent {
            size_raw: Some(size_raw.to_string()),
            ..base(StoredEventType::OrderCanceled, side, price_raw, order_id)
        },
        CrystalOrderEvent::Decrease {
            side,
            price_raw,
            order_id,
            removed_raw,
        } => StoredEvent {
            size_raw: Some(removed_raw.to_string()),
            ..base(StoredEventType::OrderDecreased, side, price_raw, order_id)
        },
        CrystalOrderEvent::Fill {
            maker_side,
            price_raw,
            order_id,
            fill_raw,
            remaining_raw,
            received_raw,
        } => StoredEvent {
            fill_raw: Some(fill_raw.to_string()),
            remaining_raw: Some(remaining_raw.to_string()),
            received_raw: received_raw.map(|raw| raw.to_string()),
            maker: maker.to_owned(),
            ..base(StoredEventType::Fill, maker_side, price_raw, order_id)
        },
    }
}

/// Reconstruct a decoded event, its block context, and the maker address from a
/// stored row.
pub(crate) fn from_stored_event(
    row: &StoredEvent,
) -> Result<(CrystalOrderEvent, CrystalBlockContext, String)> {
    let price_raw: u128 = row.price_raw.parse().context("invalid stored price")?;
    let order_id: u128 = row.order_id.parse().context("invalid stored order id")?;
    let side = from_stored_side(row.side);
    let size = |value: &Option<String>, field: &str| -> Result<u128> {
        value
            .as_ref()
            .with_context(|| format!("missing stored {field}"))?
            .parse()
            .with_context(|| format!("invalid stored {field}"))
    };
    let event = match row.event_type {
        StoredEventType::OrderPlaced => CrystalOrderEvent::Place {
            side,
            price_raw,
            order_id,
            size_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::OrderCanceled => CrystalOrderEvent::Cancel {
            side,
            price_raw,
            order_id,
            size_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::OrderDecreased => CrystalOrderEvent::Decrease {
            side,
            price_raw,
            order_id,
            removed_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::Fill => CrystalOrderEvent::Fill {
            maker_side: side,
            price_raw,
            order_id,
            fill_raw: size(&row.fill_raw, "fill")?,
            remaining_raw: size(&row.remaining_raw, "remaining")?,
            // Optional, not missing: rows written before the field existed
            // carry no received amount, and so no fee.
            received_raw: row
                .received_raw
                .as_ref()
                .map(|raw| raw.parse())
                .transpose()
                .context("invalid stored received")?,
        },
    };
    let ctx = CrystalBlockContext {
        timestamp_ns: row.timestamp_ns as u64,
        block_number: row.block_number as u64,
        transaction_index: row.transaction_index.map(|index| index as u64),
        log_index: row.log_index as u64,
        transaction_hash: row.transaction_hash.clone(),
    };
    Ok((event, ctx, row.maker.clone()))
}

fn partition_root(root: &Path, dataset: &str, market_address: &str) -> PathBuf {
    root.join("crystal").join(dataset).join(market_address)
}

pub(crate) fn incremental_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "incremental", market_address)
}

pub(crate) fn snapshot_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "snapshot", market_address)
}

#[cfg(test)]
pub(crate) fn read_incremental_file(path: &Path) -> Result<Vec<StoredEvent>> {
    crate::avro_decode::read_all(path).context("invalid CrystalMarketEvent")
}

pub(crate) fn read_snapshot_file(path: &Path) -> Result<Vec<StoredSnapshot>> {
    crate::avro_decode::read_all(path).context("invalid CrystalOrderBookSnapshot")
}

/// Write `rows` as one `dataset` file for tests, the way recording publishes it.
#[cfg(test)]
pub(crate) fn write_test_file<T: Serialize>(
    root: &Path,
    dataset: &str,
    market_address: &str,
    rows: &[T],
    window_ns: (i64, i64),
) -> PathBuf {
    let schema: &Schema = match dataset {
        "incremental" => &INCREMENTAL,
        _ => &SNAPSHOT,
    };
    let rows: Vec<_> = rows
        .iter()
        .map(|row| apache_avro::to_value(row).unwrap())
        .collect();
    let file = crate::onchain::files::WindowFile {
        market_dir: partition_root(root, dataset, market_address),
        start_ns: window_ns.0,
        end_ns: window_ns.1,
        schema,
        rows: &rows,
        metadata: &[],
    };
    crate::onchain::files::publish(&file, apache_avro::Codec::Null, None).unwrap()
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
