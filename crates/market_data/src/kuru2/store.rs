//! On-disk format for the KURU2 feed.
//!
//! Two typed Avro datasets under `{root}/kuru2/`:
//! - `incremental/{market}/{YYYY}/{MM}/{DD}/{start}_{end}.avro`: one row per
//!   decoded record, in chain order, sentinels included.
//! - `snapshot/{market}/...`: the full per-order book and passive bands after
//!   a pinned block, every minute.
//!
//! Values are raw contract units, so a row round-trips to the record exactly.
use super::events::{DecodedRecord, Kuru2Event};
#[cfg(test)]
use super::events::{LogContext, TradeFees};
#[cfg(test)]
use anyhow::bail;
use anyhow::{Context, Result};
use apache_avro::Schema;
use monte_core::Side;
use monte_venues::kuru2::packed::BookRecordKind;
#[cfg(test)]
use monte_venues::kuru2::packed::{BookRecord, Outcome, PassiveBand, TradeRecord};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::LazyLock,
};

pub(crate) const ROOT_DIR: &str = "kuru2";
const INCREMENTAL_SCHEMA: &str = include_str!("../../schemas/kuru2_market_event.avsc");
const SNAPSHOT_SCHEMA: &str = include_str!("../../schemas/kuru2_orderbook_snapshot.avsc");

pub(crate) static INCREMENTAL: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid KURU2 incremental schema")
});
pub(crate) static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid KURU2 snapshot schema"));

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredSide {
    Buy,
    Sell,
}

impl From<Side> for StoredSide {
    fn from(side: Side) -> Self {
        match side {
            Side::Buy => Self::Buy,
            Side::Sell => Self::Sell,
        }
    }
}

impl From<StoredSide> for Side {
    fn from(side: StoredSide) -> Self {
        match side {
            StoredSide::Buy => Self::Buy,
            StoredSide::Sell => Self::Sell,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    BookLive,
    BookDelete,
    OperationSentinel,
    Trade,
    PassiveBandUpdated,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    pub timestamp_ns: i64,
    pub block_number: i64,
    pub transaction_index: i64,
    pub log_index: i64,
    pub record_index: i32,
    pub transaction_hash: String,
    pub event_type: StoredEventType,
    pub account_id: Option<i64>,
    pub executor: Option<String>,
    pub client_order_id: Option<String>,
    pub user_id: i64,
    pub slot_idx: i32,
    pub side: Option<StoredSide>,
    pub price_raw: i64,
    pub size_raw: String,
    pub order_id: String,
    pub outcome: i32,
    pub operation_index: i32,
    pub min_size_after_block: i64,
    pub maker_fee_pps: i32,
    pub remaining_size_raw: Option<String>,
    pub trade_id: Option<String>,
    pub passive: bool,
    pub match_end: bool,
    pub replacement_slot: i32,
    pub effective_taker_fee_pps: Option<i32>,
    pub builder: Option<String>,
    pub builder_fee_pps: Option<i32>,
    pub quote_at_low: Option<String>,
    pub total_shares: Option<String>,
    /// When the recorder received the row's block; absent in files written
    /// before the field existed, and null when it was not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshotOrder {
    pub side: StoredSide,
    pub price_raw: i64,
    pub order_id: String,
    pub user_id: i64,
    pub slot_idx: i32,
    pub size_raw: String,
    pub min_size_after_block: i64,
    pub maker_fee_pps: i32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredBand {
    pub low_price: i64,
    pub base_at_high: String,
    pub quote_at_low: String,
    pub total_shares: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshot {
    pub snapshot_timestamp_ns: i64,
    pub block_number: i64,
    pub block_hash: String,
    pub orders: Vec<StoredSnapshotOrder>,
    pub passive_bands: Vec<StoredBand>,
    /// When the recorder received the last block in the book; absent in files
    /// written before the field existed, and null when not received live.
    #[serde(default)]
    pub received_timestamp_ns: Option<i64>,
}

fn side(is_buy: bool) -> Option<StoredSide> {
    Some(if is_buy {
        StoredSide::Buy
    } else {
        StoredSide::Sell
    })
}

/// The row for one decoded record.
pub(crate) fn to_stored_event(record: &DecodedRecord) -> StoredEvent {
    let ctx = &record.ctx;
    let mut row = StoredEvent {
        timestamp_ns: ctx.timestamp_ns,
        block_number: ctx.block_number as i64,
        transaction_index: ctx.transaction_index as i64,
        log_index: ctx.log_index as i64,
        record_index: record.record_index as i32,
        transaction_hash: ctx.transaction_hash.clone(),
        event_type: StoredEventType::PassiveBandUpdated,
        account_id: ctx.account_id.map(|id| id as i64),
        executor: ctx.executor.clone(),
        client_order_id: ctx.client_order_id.clone(),
        user_id: 0,
        slot_idx: 0,
        side: None,
        price_raw: 0,
        size_raw: "0".to_owned(),
        order_id: "0".to_owned(),
        outcome: 0,
        operation_index: 0,
        min_size_after_block: 0,
        maker_fee_pps: 0,
        remaining_size_raw: None,
        trade_id: None,
        passive: false,
        match_end: false,
        replacement_slot: 0,
        effective_taker_fee_pps: None,
        builder: None,
        builder_fee_pps: None,
        quote_at_low: None,
        total_shares: None,
        received_timestamp_ns: None,
    };
    match &record.event {
        Kuru2Event::Book(book) => {
            row.event_type = match book.kind {
                BookRecordKind::Live => StoredEventType::BookLive,
                BookRecordKind::Delete => StoredEventType::BookDelete,
                BookRecordKind::Sentinel => StoredEventType::OperationSentinel,
            };
            row.user_id = book.user_id as i64;
            row.slot_idx = i32::from(book.slot_idx);
            row.side = side(book.is_buy);
            row.price_raw = i64::from(book.price);
            row.size_raw = book.size.to_string();
            row.order_id = book.order_id.to_string();
            row.outcome = i32::from(book.outcome.code());
            row.operation_index = i32::from(book.operation_index);
            row.min_size_after_block = i64::from(book.min_size_after_block);
            row.maker_fee_pps = book.maker_fee_pps as i32;
        }
        Kuru2Event::Trade(trade, fees) => {
            row.event_type = StoredEventType::Trade;
            row.user_id = trade.user_id as i64;
            row.slot_idx = i32::from(trade.slot_idx);
            row.side = side(trade.maker_is_buy);
            row.price_raw = i64::from(trade.price);
            row.size_raw = trade.fill_size.to_string();
            row.order_id = trade.order_id.to_string();
            row.outcome = i32::from(trade.outcome.code());
            row.operation_index = i32::from(trade.operation_index);
            row.maker_fee_pps = trade.maker_fee_pps as i32;
            row.remaining_size_raw = Some(trade.updated_size.to_string());
            row.trade_id = Some(trade.trade_id.to_string());
            row.passive = trade.passive;
            row.match_end = trade.match_end;
            row.replacement_slot = i32::from(trade.replacement_slot);
            row.effective_taker_fee_pps = Some(fees.effective_taker_fee_pps as i32);
            row.builder = Some(fees.builder.clone());
            row.builder_fee_pps = Some(fees.builder_fee_pps as i32);
        }
        Kuru2Event::PassiveBand(band) => {
            row.price_raw = i64::from(band.low_price);
            row.size_raw = band.base_at_high.to_string();
            row.order_id = band.low_price.to_string();
            row.quote_at_low = Some(band.quote_at_low.to_string());
            row.total_shares = Some(band.total_shares.to_string());
        }
    }
    row
}

#[cfg(test)]
fn parse<T: std::str::FromStr>(value: &str, field: &str) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value
        .parse()
        .with_context(|| format!("invalid stored KURU2 {field} {value}"))
}

#[cfg(test)]
fn required<'a>(value: &'a Option<String>, field: &str) -> Result<&'a str> {
    value
        .as_deref()
        .with_context(|| format!("stored KURU2 row is missing {field}"))
}

/// The decoded record a row was written from.
#[cfg(test)]
pub(crate) fn from_stored_event(row: &StoredEvent) -> Result<DecodedRecord> {
    let is_buy = || -> Result<bool> {
        match row.side {
            Some(StoredSide::Buy) => Ok(true),
            Some(StoredSide::Sell) => Ok(false),
            None => bail!("stored KURU2 record is missing its side"),
        }
    };
    let ctx = LogContext {
        timestamp_ns: row.timestamp_ns,
        block_number: u64::try_from(row.block_number)?,
        transaction_index: u64::try_from(row.transaction_index)?,
        log_index: u64::try_from(row.log_index)?,
        transaction_hash: row.transaction_hash.clone(),
        account_id: row.account_id.map(u64::try_from).transpose()?,
        executor: row.executor.clone(),
        client_order_id: row.client_order_id.clone(),
    };
    let event = match row.event_type {
        StoredEventType::BookLive
        | StoredEventType::BookDelete
        | StoredEventType::OperationSentinel => Kuru2Event::Book(BookRecord {
            user_id: u64::try_from(row.user_id)?,
            slot_idx: u8::try_from(row.slot_idx)?,
            is_buy: is_buy()?,
            kind: match row.event_type {
                StoredEventType::BookLive => BookRecordKind::Live,
                StoredEventType::BookDelete => BookRecordKind::Delete,
                _ => BookRecordKind::Sentinel,
            },
            outcome: Outcome::from_code(u8::try_from(row.outcome)?),
            price: u32::try_from(row.price_raw)?,
            size: parse(&row.size_raw, "sizeRaw")?,
            order_id: parse(&row.order_id, "orderId")?,
            operation_index: u8::try_from(row.operation_index)?,
            min_size_after_block: u32::try_from(row.min_size_after_block)?,
            maker_fee_pps: u32::try_from(row.maker_fee_pps)?,
        }),
        StoredEventType::Trade => Kuru2Event::Trade(
            TradeRecord {
                user_id: u64::try_from(row.user_id)?,
                slot_idx: u8::try_from(row.slot_idx)?,
                maker_is_buy: is_buy()?,
                passive: row.passive,
                match_end: row.match_end,
                outcome: Outcome::from_code(u8::try_from(row.outcome)?),
                price: u32::try_from(row.price_raw)?,
                fill_size: parse(&row.size_raw, "sizeRaw")?,
                order_id: parse(&row.order_id, "orderId")?,
                operation_index: u8::try_from(row.operation_index)?,
                updated_size: parse(
                    required(&row.remaining_size_raw, "remainingSizeRaw")?,
                    "remainingSizeRaw",
                )?,
                maker_fee_pps: u32::try_from(row.maker_fee_pps)?,
                replacement_slot: u8::try_from(row.replacement_slot)?,
                trade_id: parse(required(&row.trade_id, "tradeId")?, "tradeId")?,
            },
            TradeFees {
                effective_taker_fee_pps: u32::try_from(row.effective_taker_fee_pps.unwrap_or(0))?,
                builder: row.builder.clone().unwrap_or_default(),
                builder_fee_pps: u32::try_from(row.builder_fee_pps.unwrap_or(0))?,
            },
        ),
        StoredEventType::PassiveBandUpdated => Kuru2Event::PassiveBand(PassiveBand {
            low_price: u32::try_from(row.price_raw)?,
            base_at_high: parse(&row.size_raw, "sizeRaw")?,
            quote_at_low: parse(required(&row.quote_at_low, "quoteAtLow")?, "quoteAtLow")?,
            total_shares: parse(required(&row.total_shares, "totalShares")?, "totalShares")?,
        }),
    };
    Ok(DecodedRecord {
        ctx,
        record_index: u32::try_from(row.record_index)?,
        event,
    })
}

fn partition_root(root: &Path, dataset: &str, market_address: &str) -> PathBuf {
    root.join(ROOT_DIR).join(dataset).join(market_address)
}

pub(crate) fn incremental_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "incremental", market_address)
}

pub(crate) fn snapshot_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "snapshot", market_address)
}

fn read_rows<T: for<'de> Deserialize<'de>>(path: &Path, label: &str) -> Result<Vec<T>> {
    crate::avro_decode::read_all(path).with_context(|| format!("invalid {label}"))
}

/// `market_address`'s newest archived snapshot at or before `target_ns`.
pub(crate) fn newest_snapshot_at_or_before(
    root: &Path,
    market_address: &str,
    target_ns: i64,
) -> Result<Option<StoredSnapshot>> {
    crate::onchain::files::newest_snapshot_at_or_before(
        &snapshot_partition_root(root, market_address),
        target_ns,
        read_snapshot_file,
        |snapshot| snapshot.snapshot_timestamp_ns,
    )
}

#[cfg(test)]
pub(crate) fn read_incremental_file(path: &Path) -> Result<Vec<StoredEvent>> {
    read_rows(path, "Kuru2MarketEvent")
}

pub(crate) fn read_snapshot_file(path: &Path) -> Result<Vec<StoredSnapshot>> {
    read_rows(path, "Kuru2OrderBookSnapshot")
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
