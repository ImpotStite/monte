//! Readers for Phoenix `history/v1/` `trades` and `l2_book` Parquet files, on
//! the `parquet` crate's row API.
//!
//! Columns are found by name, so a column the export adds or reorders does not
//! shift the ones read here. A null in a column read here is an error, except
//! a null `bids` or `asks` list, which is an empty side.

use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::Bytes;
use parquet::data_type::Decimal;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::{Field, Row};
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhoenixTradeRow {
    pub asset_id: u32,
    pub slot: u64,
    pub slot_index: u32,
    pub instruction_index: u32,
    pub event_index: u32,
    pub timestamp_s: i64,
    pub symbol: String,
    pub is_buy: bool,
    pub liquidity_source: String,
    pub is_liquidation: bool,
    pub trade_sequence_number: u64,
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhoenixL2BookRow {
    pub asset_id: u32,
    pub symbol: String,
    pub slot: u64,
    pub timestamp_s: i64,
    pub sequence_number: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// The unscaled value of a Parquet decimal: big-endian two's complement, at
/// most 16 bytes, sign-extended to `i128`.
fn decimal_unscaled(decimal: &Decimal) -> Result<i128> {
    let data = decimal.data();
    ensure!(
        !data.is_empty() && data.len() <= 16,
        "unsupported Parquet decimal width of {} bytes",
        data.len()
    );
    let fill = if data[0] & 0x80 != 0 { 0xff } else { 0x00 };
    let mut be = [fill; 16];
    be[16 - data.len()..].copy_from_slice(data);
    Ok(i128::from_be_bytes(be))
}

/// The exact decimal text of `unscaled * 10^-scale`.
fn decimal_text(unscaled: i128, scale: u32) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    let scale = scale as usize;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (int_part, frac_part) = digits.split_at(digits.len() - scale);
    format!("{sign}{int_part}.{frac_part}")
}

/// Correctly rounded conversion of a Parquet decimal to `f64`: one IEEE-754
/// division when both the unscaled value (after stripping trailing zeros) and
/// the power of ten are exact in `f64`, otherwise a parse of the exact
/// decimal text.
fn decimal_to_f64(decimal: &Decimal) -> Result<f64> {
    const MAX_EXACT_F64_INT: u128 = 1_u128 << 53;
    let scale = u32::try_from(decimal.scale()).map_err(|_| {
        anyhow!(
            "unsupported negative Parquet decimal scale {}",
            decimal.scale()
        )
    })?;
    let unscaled = decimal_unscaled(decimal)?;
    let mut raw = unscaled;
    let mut stripped = scale;
    while stripped > 0 && raw != 0 && raw % 10 == 0 {
        raw /= 10;
        stripped -= 1;
    }
    let value = if stripped <= 22 && raw.unsigned_abs() <= MAX_EXACT_F64_INT {
        if stripped == 0 {
            raw as f64
        } else {
            (raw as f64) / 10_f64.powi(stripped as i32)
        }
    } else {
        let text = decimal_text(unscaled, scale);
        text.parse::<f64>()
            .with_context(|| format!("failed to parse Parquet decimal {text:?} as f64"))?
    };
    ensure!(
        value.is_finite(),
        "Parquet decimal {} is not finite in f64",
        decimal_text(unscaled, scale)
    );
    Ok(value)
}

/// Each named top-level column's position in the file's rows.
fn column_indices<const N: usize>(
    reader: &SerializedFileReader<Bytes>,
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

/// A row's columns, taken out by position so values move without cloning.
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

    fn u32(&mut self, index: usize) -> Result<u32> {
        match self.take(index)? {
            (_, Field::UInt(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "UINT_32", &other)),
        }
    }

    fn u64(&mut self, index: usize) -> Result<u64> {
        match self.take(index)? {
            (_, Field::ULong(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "UINT_64", &other)),
        }
    }

    fn i64(&mut self, index: usize) -> Result<i64> {
        match self.take(index)? {
            (_, Field::Long(v)) => Ok(v),
            (name, other) => Err(unexpected(name, "INT_64", &other)),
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

    fn decimal(&mut self, index: usize) -> Result<f64> {
        match self.take(index)? {
            (name, Field::Decimal(d)) => {
                decimal_to_f64(&d).with_context(|| format!("in Parquet column {name:?}"))
            }
            (name, other) => Err(unexpected(name, "DECIMAL", &other)),
        }
    }

    fn levels(&mut self, index: usize) -> Result<Vec<Level>> {
        match self.take(index)? {
            (_, Field::Null) => Ok(Vec::new()),
            (name, Field::ListInternal(list)) => list
                .elements()
                .iter()
                .map(|element| match element {
                    Field::Group(level) => decode_level(level),
                    other => Err(unexpected(name, "level struct", other)),
                })
                .collect::<Result<_>>()
                .with_context(|| format!("in Parquet column {name:?}")),
            (name, other) => Err(unexpected(name, "LIST", &other)),
        }
    }
}

fn unexpected(name: &str, expected: &str, got: &Field) -> anyhow::Error {
    match got {
        Field::Null => anyhow!("null in non-nullable Parquet column {name:?}"),
        other => anyhow!("expected {expected} in Parquet column {name:?}, got {other:?}"),
    }
}

fn decode_level(level: &Row) -> Result<Level> {
    let mut price = None;
    let mut size = None;
    for (name, field) in level.get_column_iter() {
        let target = match name.as_str() {
            "price" => &mut price,
            "size" => &mut size,
            _ => continue,
        };
        *target = Some(match field {
            Field::Decimal(d) => {
                decimal_to_f64(d).with_context(|| format!("in level field {name:?}"))?
            }
            other => return Err(unexpected(name, "DECIMAL", other)),
        });
    }
    Ok(Level {
        price: price.ok_or_else(|| anyhow!("missing level field \"price\""))?,
        size: size.ok_or_else(|| anyhow!("missing level field \"size\""))?,
    })
}

fn open(bytes: Vec<u8>, label: &str) -> Result<SerializedFileReader<Bytes>> {
    SerializedFileReader::new(Bytes::from(bytes))
        .with_context(|| format!("failed to open Phoenix {label} Parquet"))
}

/// Decode `trades` Parquet bytes, returning `(filtered_rows, total_rows_in_file)`.
pub(crate) fn read_trades_parquet(
    bytes: Vec<u8>,
    asset_filter: &HashSet<u32>,
) -> Result<(Vec<PhoenixTradeRow>, u64)> {
    let reader = open(bytes, "trades")?;
    let [
        asset_id,
        slot,
        slot_index,
        instruction_index,
        event_index,
        timestamp_s,
        symbol,
        side,
        liquidity_source,
        is_liquidation,
        trade_sequence_number,
        price,
        size,
    ] = column_indices(
        &reader,
        [
            "asset_id",
            "slot",
            "slot_index",
            "instruction_index",
            "event_index",
            "timestamp_s",
            "symbol",
            "side",
            "liquidity_source",
            "is_liquidation",
            "trade_sequence_number",
            "price",
            "size",
        ],
    )?;

    let mut out = Vec::new();
    let mut total_rows = 0_u64;
    let rows = reader
        .get_row_iter(None)
        .context("failed to read Phoenix trades Parquet rows")?;
    for row in rows {
        let row = row.context("failed to read Phoenix trades Parquet row")?;
        total_rows += 1;
        let mut cols = Columns::new(row);
        let row_asset_id = cols.u32(asset_id)?;
        if !asset_filter.is_empty() && !asset_filter.contains(&row_asset_id) {
            continue;
        }
        let row_slot = cols.u64(slot)?;
        let is_buy = match cols.string(side)?.to_ascii_lowercase().as_str() {
            "buy" | "bid" => true,
            "sell" | "ask" => false,
            other => bail!("unexpected Phoenix trade side {other:?} at slot {row_slot}"),
        };
        out.push(PhoenixTradeRow {
            asset_id: row_asset_id,
            slot: row_slot,
            slot_index: cols.u32(slot_index)?,
            instruction_index: cols.u32(instruction_index)?,
            event_index: cols.u32(event_index)?,
            timestamp_s: cols.i64(timestamp_s)?,
            symbol: cols.string(symbol)?,
            is_buy,
            liquidity_source: cols.string(liquidity_source)?,
            is_liquidation: cols.bool(is_liquidation)?,
            trade_sequence_number: cols.u64(trade_sequence_number)?,
            price: cols.decimal(price)?,
            size: cols.decimal(size)?,
        });
    }
    Ok((out, total_rows))
}

pub(crate) fn read_l2_book_parquet(bytes: Vec<u8>) -> Result<Vec<PhoenixL2BookRow>> {
    let reader = open(bytes, "l2_book")?;
    let [
        asset_id,
        symbol,
        slot,
        timestamp_s,
        sequence_number,
        bids,
        asks,
    ] = column_indices(
        &reader,
        [
            "asset_id",
            "symbol",
            "slot",
            "timestamp_s",
            "sequence_number",
            "bids",
            "asks",
        ],
    )?;

    let mut out = Vec::new();
    let rows = reader
        .get_row_iter(None)
        .context("failed to read Phoenix l2_book Parquet rows")?;
    for row in rows {
        let row = row.context("failed to read Phoenix l2_book Parquet row")?;
        let mut cols = Columns::new(row);
        out.push(PhoenixL2BookRow {
            asset_id: cols.u32(asset_id)?,
            symbol: cols.string(symbol)?,
            slot: cols.u64(slot)?,
            timestamp_s: cols.i64(timestamp_s)?,
            sequence_number: cols.u64(sequence_number)?,
            bids: cols.levels(bids)?,
            asks: cols.levels(asks)?,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::data_type::ByteArray;

    fn flba(unscaled: i128, width: usize, precision: i32, scale: i32) -> Decimal {
        let be = unscaled.to_be_bytes();
        Decimal::from_bytes(ByteArray::from(be[16 - width..].to_vec()), precision, scale)
    }

    /// Every case converts bit-for-bit like a parse of its exact decimal text.
    #[test]
    fn decimal_to_f64_matches_exact_decimal_parse() {
        let cases: &[(i128, usize, i32, i32, &str)] = &[
            (150_000_000_000_000_000, 16, 38, 15, "150.000000000000000"),
            (149_960_000_000_000_000, 16, 38, 15, "149.960000000000000"),
            (-149_960_000_000_000_000, 16, 38, 15, "-149.960000000000000"),
            (1_500_000_000, 16, 38, 9, "1.500000000"),
            (-1, 16, 38, 9, "-0.000000001"),
            (0, 16, 38, 15, "0.000000000000000"),
            // Past 2^53 after stripping zeros: the exact-text fallback.
            (
                123_456_789_012_345_678_901_234_567,
                16,
                38,
                15,
                "123456789012.345678901234567",
            ),
            (
                -123_456_789_012_345_678_901_234_567,
                16,
                38,
                15,
                "-123456789012.345678901234567",
            ),
            (
                99_999_999_999_999_999_999_999_999_999_999_999_999,
                16,
                38,
                15,
                "99999999999999999999999.999999999999999",
            ),
            // Decimal(20, 6) is 9 bytes wide: the sign must extend from byte 0.
            (-225_000_000, 9, 20, 6, "-225.000000"),
            (
                99_999_999_999_999_999_999,
                9,
                20,
                6,
                "99999999999999.999999",
            ),
            (
                -99_999_999_999_999_999_999,
                9,
                20,
                6,
                "-99999999999999.999999",
            ),
        ];
        for &(unscaled, width, precision, scale, text) in cases {
            let decimal = flba(unscaled, width, precision, scale);
            assert_eq!(decimal_unscaled(&decimal).unwrap(), unscaled, "{text}");
            assert_eq!(decimal_text(unscaled, scale as u32), text);
            let expected: f64 = text.parse().unwrap();
            assert_eq!(
                decimal_to_f64(&decimal).unwrap().to_bits(),
                expected.to_bits(),
                "{text}"
            );
        }
    }

    #[test]
    fn int_backed_decimals_sign_extend() {
        let d = Decimal::from_i32(-12_345, 9, 2);
        assert_eq!(decimal_to_f64(&d).unwrap(), -123.45);
        let d = Decimal::from_i64(-9_007_199_254_740_993, 18, 3);
        assert_eq!(
            decimal_to_f64(&d).unwrap().to_bits(),
            "-9007199254740.993".parse::<f64>().unwrap().to_bits()
        );
    }

    #[test]
    fn decimal_text_pads_fraction() {
        assert_eq!(decimal_text(5, 3), "0.005");
        assert_eq!(decimal_text(-5, 3), "-0.005");
        assert_eq!(decimal_text(12_345, 2), "123.45");
        assert_eq!(decimal_text(7, 0), "7");
    }
}
