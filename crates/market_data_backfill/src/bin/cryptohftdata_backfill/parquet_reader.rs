//! Streaming Parquet readers for CryptoHFTData `orderbook` and `trades` files.
//!
//! Columns are resolved by name so reordering or extra columns do not shift
//! reads. Orderbook rows belonging to the same message are grouped back
//! together by `(event_type, received_time, update_id)` while preserving file
//! order, keeping memory usage O(single message).

use anyhow::{Context, Result, anyhow, bail, ensure};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::reader::RowIter;
use parquet::record::{Field, Row};
use std::fs::File;
use std::path::Path;

/// Maximum price levels allowed in a single grouped orderbook message.
/// Real CryptoHFTData Aster snapshots carry 1,000 total levels across both
/// sides and incremental updates carry far fewer, so 100,000 leaves 100x
/// headroom while bounding per-message memory on malformed inputs.
pub(crate) const MAX_LEVELS_PER_MESSAGE: usize = 100_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotMessage {
    pub received_time_ns: i64,
    pub event_time_ms: i64,
    pub transaction_time_ms: Option<i64>,
    pub symbol: String,
    pub last_update_id: i64,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UpdateMessage {
    pub received_time_ns: i64,
    pub event_time_ms: i64,
    pub transaction_time_ms: i64,
    pub symbol: String,
    pub first_update_id: i64,
    pub final_update_id: i64,
    pub prev_final_update_id: i64,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OrderbookMessage {
    Snapshot(SnapshotMessage),
    Update(UpdateMessage),
}

impl OrderbookMessage {
    pub(crate) fn received_time_ns(&self) -> i64 {
        match self {
            Self::Snapshot(s) => s.received_time_ns,
            Self::Update(u) => u.received_time_ns,
        }
    }

    pub(crate) fn is_snapshot(&self) -> bool {
        matches!(self, Self::Snapshot(_))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TradeRow {
    pub received_time_ns: i64,
    pub event_time_ms: i64,
    pub trade_time_ms: i64,
    pub symbol: String,
    pub trade_id: i64,
    pub price: String,
    pub quantity: String,
    pub is_buyer_maker: bool,
    pub order_type: String,
}

/// Verify that `path` is a complete, readable Parquet file (valid magic bytes
/// and footer). Rejects truncated or cut-off downloads before they can enter
/// the cache or backfill pipeline.
pub(crate) fn validate_parquet_file(path: &Path) -> Result<()> {
    let file = File::open(path)
        .with_context(|| format!("failed to open Parquet file {}", path.display()))?;
    let reader = SerializedFileReader::new(file)
        .with_context(|| format!("corrupt or truncated Parquet file {}", path.display()))?;
    let _ = reader.metadata().file_metadata().schema_descr();
    Ok(())
}

fn column_indices<const N: usize>(
    reader: &SerializedFileReader<File>,
    names: [&str; N],
) -> Result<[usize; N]> {
    let fields = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let mut out = [0; N];
    for (slot, name) in out.iter_mut().zip(names) {
        *slot = fields
            .iter()
            .position(|f| f.name() == name)
            .ok_or_else(|| anyhow!("missing Parquet column {name:?}"))?;
    }
    Ok(out)
}

struct Columns(Vec<(String, Field)>);

impl Columns {
    fn new(row: Row) -> Self {
        Self(row.into_columns())
    }

    fn take(&mut self, index: usize) -> Result<(&str, Field)> {
        let (name, field) = self
            .0
            .get_mut(index)
            .ok_or_else(|| anyhow!("Parquet row is missing column {index}"))?;
        Ok((name.as_str(), std::mem::replace(field, Field::Null)))
    }

    fn i64(&mut self, index: usize) -> Result<i64> {
        match self.take(index)? {
            (_, Field::Long(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "INT64", &other)),
        }
    }

    fn opt_i64(&mut self, index: usize) -> Result<Option<i64>> {
        match self.take(index)? {
            (_, Field::Null) => Ok(None),
            (_, Field::Long(v)) => Ok(Some(v)),
            (name, other) => Err(unexpected(name, "optional INT64", &other)),
        }
    }

    fn bool(&mut self, index: usize) -> Result<bool> {
        match self.take(index)? {
            (_, Field::Bool(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "BOOLEAN", &other)),
        }
    }

    fn string(&mut self, index: usize) -> Result<String> {
        match self.take(index)? {
            (_, Field::Str(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "STRING", &other)),
        }
    }
}

fn unexpected(name: &str, expected: &str, got: &Field) -> anyhow::Error {
    match got {
        Field::Null => anyhow!("null in non-nullable Parquet column {name:?}"),
        other => anyhow!("expected {expected} in Parquet column {name:?}, got {other:?}"),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MessageKey {
    Snapshot {
        received_time_ns: i64,
        last_update_id: i64,
    },
    Update {
        received_time_ns: i64,
        final_update_id: i64,
    },
}

fn is_bid_side(side: &str) -> Result<bool> {
    if side.eq_ignore_ascii_case("bid")
        || side.eq_ignore_ascii_case("bids")
        || side.eq_ignore_ascii_case("buy")
    {
        Ok(true)
    } else if side.eq_ignore_ascii_case("ask")
        || side.eq_ignore_ascii_case("asks")
        || side.eq_ignore_ascii_case("sell")
    {
        Ok(false)
    } else {
        bail!("unexpected orderbook side {side:?}");
    }
}

/// Streaming reader that groups CryptoHFTData orderbook Parquet rows back into
/// logical snapshot and depth-update messages.
pub(crate) struct OrderbookMessageReader {
    rows: RowIter<'static>,
    cols: [usize; 12],
    expected_symbol: String,
    max_levels_per_message: usize,
    current_key: Option<MessageKey>,
    current_msg: Option<OrderbookMessage>,
    done: bool,
}

impl OrderbookMessageReader {
    pub(crate) fn open(path: &Path, expected_symbol: &str) -> Result<Self> {
        Self::open_with_limit(path, expected_symbol, MAX_LEVELS_PER_MESSAGE)
    }

    pub(crate) fn open_with_limit(
        path: &Path,
        expected_symbol: &str,
        max_levels_per_message: usize,
    ) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("failed to open orderbook Parquet {}", path.display()))?;
        let reader = SerializedFileReader::new(file)
            .with_context(|| format!("failed to parse orderbook Parquet {}", path.display()))?;
        let cols = column_indices(
            &reader,
            [
                "received_time",
                "event_time",
                "transaction_time",
                "symbol",
                "event_type",
                "first_update_id",
                "final_update_id",
                "prev_final_update_id",
                "last_update_id",
                "side",
                "price",
                "quantity",
            ],
        )?;
        let rows = reader.into_iter();
        Ok(Self {
            rows,
            cols,
            expected_symbol: expected_symbol.to_owned(),
            max_levels_per_message,
            current_key: None,
            current_msg: None,
            done: false,
        })
    }

    pub(crate) fn next_message(&mut self) -> Result<Option<OrderbookMessage>> {
        if self.done {
            return Ok(self.current_msg.take());
        }
        let [
            c_recv,
            c_event,
            c_tx,
            c_sym,
            c_etype,
            c_first,
            c_final,
            c_prev,
            c_last,
            c_side,
            c_price,
            c_qty,
        ] = self.cols;

        loop {
            let Some(row_res) = self.rows.next() else {
                self.done = true;
                self.current_key = None;
                return Ok(self.current_msg.take());
            };
            let row = row_res.context("failed to read orderbook Parquet row")?;
            let mut cols = Columns::new(row);
            let received_time_ns = cols.i64(c_recv)?;
            let event_time_ms = cols.i64(c_event)?;
            let transaction_time_ms = cols.opt_i64(c_tx)?;
            let symbol = cols.string(c_sym)?;
            ensure!(
                symbol == self.expected_symbol,
                "unexpected symbol {symbol:?} in orderbook Parquet (expected {:?})",
                self.expected_symbol
            );
            let event_type = cols.string(c_etype)?;
            let first_update_id = cols.opt_i64(c_first)?;
            let final_update_id = cols.opt_i64(c_final)?;
            let prev_final_update_id = cols.opt_i64(c_prev)?;
            let last_update_id = cols.opt_i64(c_last)?;
            let side = cols.string(c_side)?;
            let price = cols.string(c_price)?;
            let quantity = cols.string(c_qty)?;
            let is_bid = is_bid_side(&side)?;

            let key = match event_type.as_str() {
                "snapshot" => {
                    let snap_id = last_update_id
                        .ok_or_else(|| anyhow!("snapshot row missing last_update_id"))?;
                    MessageKey::Snapshot {
                        received_time_ns,
                        last_update_id: snap_id,
                    }
                }
                "update" => {
                    let final_id = final_update_id
                        .ok_or_else(|| anyhow!("update row missing final_update_id"))?;
                    MessageKey::Update {
                        received_time_ns,
                        final_update_id: final_id,
                    }
                }
                other => bail!("unexpected orderbook event_type {other:?}"),
            };

            if self.current_key == Some(key) {
                if let Some(msg) = self.current_msg.as_mut() {
                    let level_count = match msg {
                        OrderbookMessage::Snapshot(s) => s.bids.len() + s.asks.len(),
                        OrderbookMessage::Update(u) => u.bids.len() + u.asks.len(),
                    };
                    ensure!(
                        level_count < self.max_levels_per_message,
                        "orderbook message for {} exceeded maximum level limit ({})",
                        self.expected_symbol,
                        self.max_levels_per_message
                    );
                    match msg {
                        OrderbookMessage::Snapshot(s) => {
                            if is_bid {
                                s.bids.push([price, quantity]);
                            } else {
                                s.asks.push([price, quantity]);
                            }
                        }
                        OrderbookMessage::Update(u) => {
                            if is_bid {
                                u.bids.push([price, quantity]);
                            } else {
                                u.asks.push([price, quantity]);
                            }
                        }
                    }
                }
                continue;
            }

            let new_msg = match key {
                MessageKey::Snapshot { last_update_id, .. } => {
                    let mut bids = Vec::new();
                    let mut asks = Vec::new();
                    if is_bid {
                        bids.push([price, quantity]);
                    } else {
                        asks.push([price, quantity]);
                    }
                    OrderbookMessage::Snapshot(SnapshotMessage {
                        received_time_ns,
                        event_time_ms,
                        transaction_time_ms,
                        symbol,
                        last_update_id,
                        bids,
                        asks,
                    })
                }
                MessageKey::Update {
                    final_update_id, ..
                } => {
                    let first_id = first_update_id
                        .ok_or_else(|| anyhow!("update row missing first_update_id"))?;
                    let prev_id = prev_final_update_id
                        .ok_or_else(|| anyhow!("update row missing prev_final_update_id"))?;
                    let mut bids = Vec::new();
                    let mut asks = Vec::new();
                    if is_bid {
                        bids.push([price, quantity]);
                    } else {
                        asks.push([price, quantity]);
                    }
                    OrderbookMessage::Update(UpdateMessage {
                        received_time_ns,
                        event_time_ms,
                        transaction_time_ms: transaction_time_ms.unwrap_or(event_time_ms),
                        symbol,
                        first_update_id: first_id,
                        final_update_id,
                        prev_final_update_id: prev_id,
                        bids,
                        asks,
                    })
                }
            };

            let completed = self.current_msg.replace(new_msg);
            self.current_key = Some(key);
            if let Some(msg) = completed {
                return Ok(Some(msg));
            }
        }
    }
}

/// Streaming reader for CryptoHFTData `trades` Parquet files.
pub(crate) struct TradeRowReader {
    rows: RowIter<'static>,
    cols: [usize; 9],
    expected_symbol: String,
}

impl TradeRowReader {
    pub(crate) fn open(path: &Path, expected_symbol: &str) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("failed to open trades Parquet {}", path.display()))?;
        let reader = SerializedFileReader::new(file)
            .with_context(|| format!("failed to parse trades Parquet {}", path.display()))?;
        let cols = column_indices(
            &reader,
            [
                "received_time",
                "event_time",
                "trade_time",
                "symbol",
                "trade_id",
                "price",
                "quantity",
                "is_buyer_maker",
                "order_type",
            ],
        )?;
        let rows = reader.into_iter();
        Ok(Self {
            rows,
            cols,
            expected_symbol: expected_symbol.to_owned(),
        })
    }

    pub(crate) fn next_trade(&mut self) -> Result<Option<TradeRow>> {
        let Some(row_res) = self.rows.next() else {
            return Ok(None);
        };
        let row = row_res.context("failed to read trades Parquet row")?;
        let [
            c_recv,
            c_event,
            c_trade_time,
            c_sym,
            c_id,
            c_price,
            c_qty,
            c_maker,
            c_otype,
        ] = self.cols;
        let mut cols = Columns::new(row);
        let received_time_ns = cols.i64(c_recv)?;
        let event_time_ms = cols.i64(c_event)?;
        let trade_time_ms = cols.i64(c_trade_time)?;
        let symbol = cols.string(c_sym)?;
        let trade_id = cols.i64(c_id)?;
        let price = cols.string(c_price)?;
        let quantity = cols.string(c_qty)?;
        let is_buyer_maker = cols.bool(c_maker)?;
        let order_type = cols.string(c_otype)?;
        ensure!(!symbol.is_empty(), "empty symbol in trades Parquet");
        ensure!(
            symbol == self.expected_symbol,
            "unexpected symbol {symbol:?} in trades Parquet (expected {:?})",
            self.expected_symbol
        );
        Ok(Some(TradeRow {
            received_time_ns,
            event_time_ms,
            trade_time_ms,
            symbol,
            trade_id,
            price,
            quantity,
            is_buyer_maker,
            order_type,
        }))
    }
}
