//! Streaming parsers for Tardis.dev `.csv.gz` datasets:
//! - `incremental_book_L2`
//! - `trades`
//! - `book_ticker`
//!
//! All three CSVs store `timestamp` and `local_timestamp` in Unix epoch
//! microseconds, which are converted to nanoseconds (`* 1000`).

use super::events::{TardisEvent, TardisPayload, TardisSide};
use crate::level_events::{Level, LevelChange};
use anyhow::{Context, Result, bail};
use flate2::read::MultiGzDecoder;
use monte_core::Side;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

const NS_PER_US: i64 = 1_000;

/// One grouped message from `incremental_book_L2`: consecutive CSV rows sharing
/// the same `(local_timestamp, is_snapshot)` belong to one exchange message.
#[derive(Debug)]
pub(crate) struct L2Batch {
    pub(crate) timestamp_ns: i64,
    pub(crate) received_timestamp_ns: i64,
    pub(crate) is_snapshot: bool,
    pub(crate) bids: Vec<Level>,
    pub(crate) asks: Vec<Level>,
    pub(crate) changes: Vec<LevelChange>,
}

struct RawL2Row {
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    is_snapshot: bool,
    side: Side,
    price: f64,
    amount: f64,
}

/// Streaming reader over a Tardis `incremental_book_L2` `.csv.gz` file.
pub(crate) struct L2BatchReader {
    reader: BufReader<MultiGzDecoder<File>>,
    line_buf: String,
    pending: Option<RawL2Row>,
    eof: bool,
}

impl L2BatchReader {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("failed to open Tardis L2 CSV {}", path.display()))?;
        let mut reader = BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(file));
        let mut header = String::new();
        let n = reader
            .read_line(&mut header)
            .with_context(|| format!("failed to read header of {}", path.display()))?;
        if n > 0
            && !header.trim_end().starts_with(
                "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount",
            )
        {
            bail!(
                "unexpected Tardis incremental_book_L2 header in {}: {:?}",
                path.display(),
                header.trim_end()
            );
        }
        Ok(Self {
            reader,
            line_buf: String::with_capacity(256),
            pending: None,
            eof: n == 0,
        })
    }

    fn read_row(&mut self) -> Result<Option<RawL2Row>> {
        if let Some(row) = self.pending.take() {
            return Ok(Some(row));
        }
        if self.eof {
            return Ok(None);
        }
        loop {
            self.line_buf.clear();
            let n = self.reader.read_line(&mut self.line_buf)?;
            if n == 0 {
                self.eof = true;
                return Ok(None);
            }
            let line = self.line_buf.trim_end_matches(&['\r', '\n'][..]);
            if line.is_empty() {
                continue;
            }
            if let Some(row) = parse_l2_row(line)? {
                return Ok(Some(row));
            }
        }
    }

    /// Read the next grouped snapshot or delta batch.
    pub(crate) fn next_batch(&mut self) -> Result<Option<L2Batch>> {
        let Some(first) = self.read_row()? else {
            return Ok(None);
        };
        let mut batch = L2Batch {
            timestamp_ns: first.timestamp_ns,
            received_timestamp_ns: first.received_timestamp_ns,
            is_snapshot: first.is_snapshot,
            bids: Vec::new(),
            asks: Vec::new(),
            changes: Vec::new(),
        };
        push_l2_row(&mut batch, first);

        while let Some(next) = self.read_row()? {
            if next.received_timestamp_ns == batch.received_timestamp_ns
                && next.is_snapshot == batch.is_snapshot
            {
                // Preserve the latest exchange timestamp within the batch.
                if next.timestamp_ns > batch.timestamp_ns {
                    batch.timestamp_ns = next.timestamp_ns;
                }
                push_l2_row(&mut batch, next);
            } else {
                self.pending = Some(next);
                break;
            }
        }
        Ok(Some(batch))
    }
}

fn push_l2_row(batch: &mut L2Batch, row: RawL2Row) {
    if batch.is_snapshot {
        if row.amount > 0.0 {
            let level = Level {
                price: row.price,
                size: row.amount,
            };
            match row.side {
                Side::Buy => batch.bids.push(level),
                Side::Sell => batch.asks.push(level),
            }
        }
    } else {
        batch.changes.push(LevelChange {
            side: row.side,
            price: row.price,
            size: row.amount,
        });
    }
}

fn parse_l2_row(line: &str) -> Result<Option<RawL2Row>> {
    // exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount
    let mut cols = line.split(',');
    let _exchange = cols.next();
    let _symbol = cols.next();
    let Some(ts_str) = cols.next() else {
        return Ok(None);
    };
    let Some(local_ts_str) = cols.next() else {
        return Ok(None);
    };
    let Some(snap_str) = cols.next() else {
        return Ok(None);
    };
    let Some(side_str) = cols.next() else {
        return Ok(None);
    };
    let Some(price_str) = cols.next() else {
        return Ok(None);
    };
    let Some(amount_str) = cols.next() else {
        return Ok(None);
    };

    let received_timestamp_ns = parse_us_to_ns(local_ts_str)?;
    let timestamp_ns = if ts_str.is_empty() {
        received_timestamp_ns
    } else {
        parse_us_to_ns(ts_str)?
    };
    let is_snapshot = snap_str == "true";
    let Some(side) = TardisSide::from_csv(side_str).to_side() else {
        return Ok(None);
    };
    let price: f64 = price_str
        .parse()
        .with_context(|| format!("invalid L2 price {price_str:?}"))?;
    let amount: f64 = amount_str
        .parse()
        .with_context(|| format!("invalid L2 amount {amount_str:?}"))?;
    if !price.is_finite() || price <= 0.0 || !amount.is_finite() || amount < 0.0 {
        return Ok(None);
    }
    Ok(Some(RawL2Row {
        timestamp_ns,
        received_timestamp_ns,
        is_snapshot,
        side,
        price,
        amount,
    }))
}

/// Streaming reader over a Tardis `trades` `.csv.gz` file.
pub(crate) struct TradeReader {
    reader: BufReader<MultiGzDecoder<File>>,
    line_buf: String,
    exchange: String,
    symbol: String,
    eof: bool,
}

impl TradeReader {
    pub(crate) fn open(path: &Path, exchange: String, symbol: String) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("failed to open Tardis trades CSV {}", path.display()))?;
        let mut reader = BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(file));
        let mut header = String::new();
        let n = reader
            .read_line(&mut header)
            .with_context(|| format!("failed to read header of {}", path.display()))?;
        if n > 0
            && !header
                .trim_end()
                .starts_with("exchange,symbol,timestamp,local_timestamp,id,side,price,amount")
        {
            bail!(
                "unexpected Tardis trades header in {}: {:?}",
                path.display(),
                header.trim_end()
            );
        }
        Ok(Self {
            reader,
            line_buf: String::with_capacity(256),
            exchange,
            symbol,
            eof: n == 0,
        })
    }

    pub(crate) fn next_event(&mut self) -> Result<Option<TardisEvent>> {
        if self.eof {
            return Ok(None);
        }
        loop {
            self.line_buf.clear();
            let n = self.reader.read_line(&mut self.line_buf)?;
            if n == 0 {
                self.eof = true;
                return Ok(None);
            }
            let line = self.line_buf.trim_end_matches(&['\r', '\n'][..]);
            if line.is_empty() {
                continue;
            }
            // exchange,symbol,timestamp,local_timestamp,id,side,price,amount
            let mut cols = line.split(',');
            let _ex = cols.next();
            let _sym = cols.next();
            let (
                Some(ts_str),
                Some(local_ts_str),
                Some(id_str),
                Some(side_str),
                Some(price_str),
                Some(amount_str),
            ) = (
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
            )
            else {
                continue;
            };
            let received_timestamp_ns = parse_us_to_ns(local_ts_str)?;
            let timestamp_ns = if ts_str.is_empty() {
                received_timestamp_ns
            } else {
                parse_us_to_ns(ts_str)?
            };
            let price: f64 = price_str
                .parse()
                .with_context(|| format!("invalid trade price {price_str:?}"))?;
            let size: f64 = amount_str
                .parse()
                .with_context(|| format!("invalid trade amount {amount_str:?}"))?;
            if !price.is_finite() || price <= 0.0 || !size.is_finite() || size <= 0.0 {
                continue;
            }
            let trade_id = (!id_str.is_empty()).then(|| id_str.to_owned());
            return Ok(Some(TardisEvent {
                timestamp_ns,
                received_timestamp_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Trade {
                    trade_id,
                    side: TardisSide::from_csv(side_str),
                    price,
                    size,
                },
            }));
        }
    }
}

/// Streaming reader over a Tardis `book_ticker` `.csv.gz` file.
pub(crate) struct BookTickerReader {
    reader: BufReader<MultiGzDecoder<File>>,
    line_buf: String,
    exchange: String,
    symbol: String,
    eof: bool,
}

impl BookTickerReader {
    pub(crate) fn open(path: &Path, exchange: String, symbol: String) -> Result<Self> {
        let file = File::open(path)
            .with_context(|| format!("failed to open Tardis book_ticker CSV {}", path.display()))?;
        let mut reader = BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(file));
        let mut header = String::new();
        let n = reader
            .read_line(&mut header)
            .with_context(|| format!("failed to read header of {}", path.display()))?;
        if n > 0 && !header.trim_end().starts_with("exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount") {
            bail!(
                "unexpected Tardis book_ticker header in {}: {:?}",
                path.display(),
                header.trim_end()
            );
        }
        Ok(Self {
            reader,
            line_buf: String::with_capacity(256),
            exchange,
            symbol,
            eof: n == 0,
        })
    }

    pub(crate) fn next_event(&mut self) -> Result<Option<TardisEvent>> {
        if self.eof {
            return Ok(None);
        }
        loop {
            self.line_buf.clear();
            let n = self.reader.read_line(&mut self.line_buf)?;
            if n == 0 {
                self.eof = true;
                return Ok(None);
            }
            let line = self.line_buf.trim_end_matches(&['\r', '\n'][..]);
            if line.is_empty() {
                continue;
            }
            // exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount
            let mut cols = line.split(',');
            let _ex = cols.next();
            let _sym = cols.next();
            let (
                Some(ts_str),
                Some(local_ts_str),
                Some(ask_amt),
                Some(ask_px),
                Some(bid_px),
                Some(bid_amt),
            ) = (
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
                cols.next(),
            )
            else {
                continue;
            };
            let received_timestamp_ns = parse_us_to_ns(local_ts_str)?;
            let timestamp_ns = if ts_str.is_empty() {
                received_timestamp_ns
            } else {
                parse_us_to_ns(ts_str)?
            };
            let ask_price = parse_opt_positive(ask_px);
            let ask_size = parse_opt_nonneg(ask_amt);
            let bid_price = parse_opt_positive(bid_px);
            let bid_size = parse_opt_nonneg(bid_amt);
            if bid_price.is_none() && ask_price.is_none() {
                continue;
            }
            return Ok(Some(TardisEvent {
                timestamp_ns,
                received_timestamp_ns,
                exchange: self.exchange.clone(),
                symbol: self.symbol.clone(),
                payload: TardisPayload::Bbo {
                    bid_price,
                    bid_size,
                    ask_price,
                    ask_size,
                },
            }));
        }
    }
}

fn parse_us_to_ns(raw: &str) -> Result<i64> {
    let us: i64 = raw
        .trim()
        .parse()
        .with_context(|| format!("invalid microsecond timestamp {raw:?}"))?;
    us.checked_mul(NS_PER_US)
        .ok_or_else(|| anyhow::anyhow!("timestamp overflow converting {us}us to ns"))
}

fn parse_opt_positive(raw: &str) -> Option<f64> {
    if raw.is_empty() {
        return None;
    }
    raw.parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v > 0.0)
}

fn parse_opt_nonneg(raw: &str) -> Option<f64> {
    if raw.is_empty() {
        return None;
    }
    raw.parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v >= 0.0)
}
