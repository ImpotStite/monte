//! Streaming Parquet readers for Bullet `v1/l2` and `v1/trades` daily archive files.
//!
//! Processes one row group at a time and skips row groups outside the requested
//! `ts_event` window, keeping peak RAM well under 500 MB even on a full 28M-row BTC day.

use anyhow::{Context, Result, bail, ensure};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use parquet::record::{Field, Row};
use std::fs::File;
use std::path::Path;

/// Scale factor for Bullet's `Decimal(38, 9)` prices and sizes.
pub(crate) const DECIMAL_SCALE: f64 = 1e9;
/// Safety caps against crafted/corrupt compressed Parquet files.
pub(crate) const MAX_LEVELS_PER_GROUP: usize = 200_000;
pub(crate) const MAX_EPOCH_LEN: usize = 256;
pub(crate) const MAX_TRADE_ID_LEN: usize = 128;
pub(crate) const MAX_TRADES_PER_DAY: usize = 5_000_000;

#[derive(Clone, Debug)]
pub(crate) struct L2Group {
    pub ts_us: i64,
    pub epoch: String,
    pub sequence: u64,
    pub is_snapshot: bool,
    pub levels: Vec<(bool, i128, i128)>,
}

#[derive(Clone, Debug)]
pub(crate) struct BulletTradeRow {
    pub ts_us: i64,
    pub trade_id: String,
    pub is_sell_aggressor: bool,
    pub price: f64,
    pub size: f64,
}

fn decimal_to_i128(field: &Field, col: &str) -> Result<i128> {
    match field {
        Field::Decimal(dec) => {
            let bytes = dec.data();
            ensure!(
                !bytes.is_empty() && bytes.len() <= 16,
                "unexpected decimal width {} in {col}",
                bytes.len()
            );
            let sign_ext = if (bytes[0] & 0x80) != 0 {
                0xffu8
            } else {
                0x00u8
            };
            let mut buf = [sign_ext; 16];
            buf[16 - bytes.len()..].copy_from_slice(bytes);
            Ok(i128::from_be_bytes(buf))
        }
        Field::Double(v) => Ok((*v * DECIMAL_SCALE).round() as i128),
        Field::Float(v) => Ok((f64::from(*v) * DECIMAL_SCALE).round() as i128),
        Field::Long(v) => Ok(i128::from(*v)),
        other => bail!("unexpected type {other:?} for decimal column {col}"),
    }
}

fn ts_us_from_field(field: &Field, col: &str) -> Result<i64> {
    match field {
        Field::TimestampMicros(v) => Ok(*v),
        Field::Long(v) => Ok(*v),
        other => bail!("unexpected timestamp type {other:?} in {col}"),
    }
}

fn u64_from_field(field: &Field, col: &str) -> Result<u64> {
    match field {
        Field::ULong(v) => Ok(*v),
        Field::Long(v) if *v >= 0 => Ok(*v as u64),
        Field::UInt(v) => Ok(u64::from(*v)),
        Field::Int(v) if *v >= 0 => Ok(*v as u64),
        other => bail!("unexpected integer type {other:?} in {col}"),
    }
}

fn str_from_field<'a>(field: &'a Field, col: &str) -> Result<&'a str> {
    match field {
        Field::Str(s) => Ok(s.as_str()),
        other => bail!("unexpected string type {other:?} in {col}"),
    }
}

fn bool_from_field(field: &Field, col: &str) -> Result<bool> {
    match field {
        Field::Bool(b) => Ok(*b),
        other => bail!("unexpected bool type {other:?} in {col}"),
    }
}

fn row_group_overlaps(
    reader: &SerializedFileReader<File>,
    rg_idx: usize,
    ts_col_idx: usize,
    min_us: i64,
    max_us: i64,
) -> bool {
    let meta = reader.metadata().row_group(rg_idx);
    if let Some(Statistics::Int64(stats)) = meta.column(ts_col_idx).statistics() {
        if let (Some(&lo), Some(&hi)) = (stats.min_opt(), stats.max_opt()) {
            return hi >= min_us && lo < max_us;
        }
    }
    true
}

fn field_by_name<'a>(row: &'a Row, name: &str) -> Result<&'a Field> {
    row.get_column_iter()
        .find(|(k, _)| k.as_str() == name)
        .map(|(_, v)| v)
        .with_context(|| format!("missing column {name}"))
}

/// Stream `v1/l2` grouped messages overlapping `[min_us, max_us)` one row group
/// at a time, invoking `on_group` for each complete `(ts_us, epoch, sequence, is_snapshot)` group.
/// Return false to stop after a complete group.
pub(crate) fn stream_l2_groups(
    path: &Path,
    min_us: i64,
    max_us: i64,
    mut on_group: impl FnMut(L2Group) -> Result<bool>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed opening {}", path.display()))?;
    let reader = SerializedFileReader::new(file)
        .with_context(|| format!("invalid Parquet file {}", path.display()))?;
    let schema = reader.metadata().file_metadata().schema_descr();
    let ts_col_idx = (0..schema.num_columns())
        .find(|&i| schema.column(i).name() == "ts_event")
        .context("v1/l2 Parquet missing ts_event column")?;

    let mut current: Option<L2Group> = None;

    for rg_idx in 0..reader.num_row_groups() {
        if !row_group_overlaps(&reader, rg_idx, ts_col_idx, min_us, max_us) {
            continue;
        }
        let rg = reader.get_row_group(rg_idx)?;
        let iter = rg.get_row_iter(None)?;
        for row_res in iter {
            let row = row_res?;
            let ts_us = ts_us_from_field(field_by_name(&row, "ts_event")?, "ts_event")?;
            if ts_us < min_us || ts_us >= max_us {
                continue;
            }
            let epoch = str_from_field(field_by_name(&row, "epoch")?, "epoch")?;
            ensure!(
                epoch.len() <= MAX_EPOCH_LEN,
                "Bullet v1/l2 epoch length {} exceeds cap {MAX_EPOCH_LEN}",
                epoch.len()
            );
            let sequence = u64_from_field(field_by_name(&row, "sequence")?, "sequence")?;
            let et = str_from_field(field_by_name(&row, "event_type")?, "event_type")?;
            let is_snapshot = match et {
                "snapshot" => true,
                "delta" => false,
                other => bail!("unknown Bullet v1/l2 event_type {other:?}"),
            };
            let side = str_from_field(field_by_name(&row, "side")?, "side")?;
            let is_bid = match side {
                "bid" => true,
                "ask" => false,
                other => bail!("unknown Bullet v1/l2 side {other:?}"),
            };
            let price_scaled = decimal_to_i128(field_by_name(&row, "price")?, "price")?;
            let size_scaled = decimal_to_i128(field_by_name(&row, "size")?, "size")?;
            ensure!(price_scaled > 0, "non-positive price in v1/l2");
            ensure!(size_scaled >= 0, "negative size in v1/l2");

            let same = current.as_ref().is_some_and(|g| {
                g.ts_us == ts_us
                    && g.sequence == sequence
                    && g.is_snapshot == is_snapshot
                    && g.epoch == epoch
            });
            if same {
                let g = current.as_mut().expect("non-empty");
                ensure!(
                    g.levels.len() < MAX_LEVELS_PER_GROUP,
                    "Bullet v1/l2 group exceeds cap of {MAX_LEVELS_PER_GROUP} levels"
                );
                g.levels.push((is_bid, price_scaled, size_scaled));
            } else {
                if let Some(prev) = current.replace(L2Group {
                    ts_us,
                    epoch: epoch.to_owned(),
                    sequence,
                    is_snapshot,
                    levels: vec![(is_bid, price_scaled, size_scaled)],
                }) {
                    if !on_group(prev)? {
                        return Ok(());
                    }
                }
            }
        }
    }
    if let Some(last) = current {
        on_group(last)?;
    }
    Ok(())
}

pub(crate) fn first_l2_group(path: &Path, min_us: i64) -> Result<Option<L2Group>> {
    let mut first = None;
    stream_l2_groups(path, min_us, i64::MAX, |group| {
        first = Some(group);
        Ok(false)
    })?;
    Ok(first)
}

/// Read `v1/trades` rows in `[min_us, max_us)`, verifying every row's `symbol` matches `expected_symbol`.
pub(crate) fn read_trades_parquet(
    path: &Path,
    expected_symbol: &str,
    min_us: i64,
    max_us: i64,
) -> Result<Vec<BulletTradeRow>> {
    let file = File::open(path).with_context(|| format!("failed opening {}", path.display()))?;
    let reader = SerializedFileReader::new(file)
        .with_context(|| format!("invalid Parquet file {}", path.display()))?;
    let schema = reader.metadata().file_metadata().schema_descr();
    let ts_col_idx = (0..schema.num_columns())
        .find(|&i| schema.column(i).name() == "ts_event")
        .context("v1/trades Parquet missing ts_event column")?;

    let mut rows = Vec::new();
    for rg_idx in 0..reader.num_row_groups() {
        if !row_group_overlaps(&reader, rg_idx, ts_col_idx, min_us, max_us) {
            continue;
        }
        let rg = reader.get_row_group(rg_idx)?;
        let iter = rg.get_row_iter(None)?;
        for row_res in iter {
            let row = row_res?;
            let sym = str_from_field(field_by_name(&row, "symbol")?, "symbol")?;
            ensure!(
                sym == expected_symbol,
                "Bullet v1/trades row symbol {sym:?} does not match requested {expected_symbol:?}"
            );
            let ts_us = ts_us_from_field(field_by_name(&row, "ts_event")?, "ts_event")?;
            if ts_us < min_us || ts_us >= max_us {
                continue;
            }
            let trade_id = match field_by_name(&row, "trade_id")? {
                Field::Str(s) => s.clone(),
                Field::ULong(v) => v.to_string(),
                Field::Long(v) => v.to_string(),
                other => bail!("unexpected trade_id type {other:?}"),
            };
            ensure!(
                trade_id.len() <= MAX_TRADE_ID_LEN,
                "Bullet v1/trades trade_id length {} exceeds cap {MAX_TRADE_ID_LEN}",
                trade_id.len()
            );
            ensure!(
                rows.len() < MAX_TRADES_PER_DAY,
                "Bullet v1/trades row count exceeds per-day cap {MAX_TRADES_PER_DAY}"
            );
            let is_sell_aggressor =
                bool_from_field(field_by_name(&row, "is_buyer_maker")?, "is_buyer_maker")?;
            let price =
                decimal_to_i128(field_by_name(&row, "price")?, "price")? as f64 / DECIMAL_SCALE;
            let size =
                decimal_to_i128(field_by_name(&row, "size")?, "size")? as f64 / DECIMAL_SCALE;
            ensure!(
                price.is_finite() && price > 0.0 && size.is_finite() && size > 0.0,
                "invalid Bullet trade price={price} size={size}"
            );
            rows.push(BulletTradeRow {
                ts_us,
                trade_id,
                is_sell_aggressor,
                price,
                size,
            });
        }
    }
    rows.sort_by_key(|r| r.ts_us);
    Ok(rows)
}
