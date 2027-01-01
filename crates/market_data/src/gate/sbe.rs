//! Simple Binary Encoding (SBE) decoder for Gate v4 public WebSocket streams
//! (`wss://api.gateio.ws/ws/v4/ws/spot/sbe` and
//! `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe`).
//!
//! Gate sends JSON text frames for control messages (`subscribe`,
//! `unsubscribe`, `pong`, `error`) and little-endian SBE binary frames for
//! market-data pushes:
//! - `templateId = 2`: `publicTrade` (`spot.trades` or `futures.trades`; the
//!   fixed root block layout differs between spot and futures).
//! - `templateId = 3`: `obu` (`spot.obu` or `futures.obu`; shared layout).
//!
//! Field offsets follow Gate's official SBE schemas (`gate_spot_ws_sbe` v1/v2
//! and `gate_fex_ws_sbe` v1), honoring each frame's `blockLength` and group
//! `blockLength` so schema extensions with trailing fields remain readable.

use crate::gate::parse::{pair_from_obu_stream, timestamp_us_to_ns};
use crate::level_events::Level;
use crate::recorder_common::timestamp_ms_to_ns;
use crate::sequenced_obu::{ObuUpdate, ParsedMessage, ParsedTrade};
use anyhow::{Result, anyhow, bail};
use monte_core::Side;

const HEADER_LEN: usize = 8;
const TEMPLATE_PUBLIC_TRADE: u16 = 2;
const TEMPLATE_OBU: u16 = 3;

const EVENT_UPDATE: i8 = 2;
const EVENT_ALL: i8 = 3;

const OBU_MIN_BLOCK_LEN: usize = 36;
const OBU_LEVEL_MIN_BLOCK_LEN: usize = 16;

const SPOT_TRADE_MIN_BLOCK_LEN: usize = 60;
const FUTURES_TRADE_MIN_BLOCK_LEN: usize = 11;
const FUTURES_TRADE_ENTRY_MIN_BLOCK_LEN: usize = 32;

/// Threshold separating Unix milliseconds (~1.8e12) from Unix microseconds (~1.8e15).
const MICROSECOND_THRESHOLD: i64 = 100_000_000_000_000;
/// Threshold separating Unix seconds (~1.8e9) from Unix milliseconds (~1.8e12).
const MILLISECOND_THRESHOLD: i64 = 100_000_000_000;

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn take(&mut self, len: usize, context: &str) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| anyhow!("Gate SBE offset overflow reading {context}"))?;
        if end > self.bytes.len() {
            bail!(
                "truncated Gate SBE frame reading {context}: need {len} bytes at offset {}, frame len {}",
                self.pos,
                self.bytes.len()
            );
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn skip(&mut self, len: usize, context: &str) -> Result<()> {
        let _ = self.take(len, context)?;
        Ok(())
    }

    fn read_u8(&mut self, context: &str) -> Result<u8> {
        Ok(self.take(1, context)?[0])
    }

    fn read_i8(&mut self, context: &str) -> Result<i8> {
        Ok(self.take(1, context)?[0] as i8)
    }

    fn read_u16(&mut self, context: &str) -> Result<u16> {
        let bytes: [u8; 2] = self.take(2, context)?.try_into().unwrap();
        Ok(u16::from_le_bytes(bytes))
    }

    fn read_i64(&mut self, context: &str) -> Result<i64> {
        let bytes: [u8; 8] = self.take(8, context)?.try_into().unwrap();
        Ok(i64::from_le_bytes(bytes))
    }

    fn read_u64(&mut self, context: &str) -> Result<u64> {
        let bytes: [u8; 8] = self.take(8, context)?.try_into().unwrap();
        Ok(u64::from_le_bytes(bytes))
    }

    fn read_var_string8(&mut self, context: &str) -> Result<&'a str> {
        let len = usize::from(self.read_u8(context)?);
        let raw = self.take(len, context)?;
        std::str::from_utf8(raw)
            .map_err(|err| anyhow!("invalid UTF-8 in Gate SBE {context}: {err}"))
    }
}

/// Scale `mantissa * 10^exponent` to `f64`. Dividing by an exact power of 10
/// for `-22..0` avoids the extra rounding step of multiplying by `10_f64.powi(exp)`.
pub(crate) fn scale_decimal(mantissa: i64, exponent: i8, field: &str) -> Result<f64> {
    let value = if exponent == 0 {
        mantissa as f64
    } else if (-22..0).contains(&exponent) {
        (mantissa as f64) / 10_f64.powi(i32::from(-exponent))
    } else {
        (mantissa as f64) * 10_f64.powi(i32::from(exponent))
    };
    if !value.is_finite() {
        bail!("non-finite Gate SBE {field}: mantissa={mantissa}, exponent={exponent}");
    }
    Ok(value)
}

/// Convert a positive Gate SBE timestamp (microseconds, milliseconds, or seconds)
/// into Unix epoch nanoseconds.
fn timestamp_to_ns(raw: i64, field: &str) -> Result<i64> {
    if raw <= 0 {
        bail!("non-positive Gate SBE {field} timestamp {raw}");
    }
    if raw >= MICROSECOND_THRESHOLD {
        timestamp_us_to_ns(raw)
    } else if raw >= MILLISECOND_THRESHOLD {
        timestamp_ms_to_ns("Gate", raw)
    } else {
        raw.checked_mul(1_000_000_000)
            .ok_or_else(|| anyhow!("Gate SBE {field} timestamp overflow: {raw}"))
    }
}

fn optional_event_timestamp_ns(time_us: i64) -> Result<Option<i64>> {
    if time_us != 0 {
        Ok(Some(timestamp_to_ns(time_us, "publish time")?))
    } else {
        Ok(None)
    }
}

fn check_group_bounds(
    cursor: &Cursor<'_>,
    num_in_group: usize,
    entry_block_len: usize,
    context: &str,
) -> Result<()> {
    let required = num_in_group
        .checked_mul(entry_block_len)
        .ok_or_else(|| anyhow!("Gate SBE {context} group size overflow"))?;
    if required > cursor.remaining() {
        bail!(
            "truncated Gate SBE {context} group: need {required} bytes ({num_in_group} x {entry_block_len}), remaining {}",
            cursor.remaining()
        );
    }
    Ok(())
}

fn parse_obu_levels(
    cursor: &mut Cursor<'_>,
    px_exp: i8,
    sz_exp: i8,
    field: &str,
) -> Result<Vec<Level>> {
    let entry_block_len = usize::from(cursor.read_u16("group blockLength")?);
    let num_in_group = usize::from(cursor.read_u16("group numInGroup")?);
    if num_in_group > 0 && entry_block_len < OBU_LEVEL_MIN_BLOCK_LEN {
        bail!(
            "Gate SBE OBU {field} entry blockLength {entry_block_len} < {OBU_LEVEL_MIN_BLOCK_LEN}"
        );
    }
    check_group_bounds(cursor, num_in_group, entry_block_len, field)?;
    let extra = entry_block_len.saturating_sub(OBU_LEVEL_MIN_BLOCK_LEN);
    let mut levels = Vec::with_capacity(num_in_group);
    for _ in 0..num_in_group {
        let px_mantissa = cursor.read_i64("level pxMantissa")?;
        let sz_mantissa = cursor.read_i64("level szMantissa")?;
        if extra > 0 {
            cursor.skip(extra, "level trailing fields")?;
        }
        let price = scale_decimal(px_mantissa, px_exp, field)?;
        let size = scale_decimal(sz_mantissa, sz_exp, field)?;
        if !price.is_finite() || price <= 0.0 {
            bail!("Gate SBE {field} price must be positive, got {price}");
        }
        if !size.is_finite() || size < 0.0 {
            bail!("Gate SBE {field} size must be non-negative, got {size}");
        }
        levels.push(Level { price, size });
    }
    Ok(levels)
}

fn parse_obu(cursor: &mut Cursor<'_>, block_length: usize) -> Result<ParsedMessage> {
    if block_length < OBU_MIN_BLOCK_LEN {
        bail!("Gate SBE OBU blockLength {block_length} < {OBU_MIN_BLOCK_LEN}");
    }
    let time_us = cursor.read_i64("obu.time")?;
    let event = cursor.read_i8("obu.e")?;
    let engine_ts = cursor.read_i64("obu.t")?;
    let full_raw = cursor.read_u8("obu.full")?;
    let first_id = cursor.read_i64("obu.firstID")?;
    let last_id = cursor.read_i64("obu.lastID")?;
    let px_exp = cursor.read_i8("obu.pxExponent")?;
    let sz_exp = cursor.read_i8("obu.szExponent")?;
    if block_length > OBU_MIN_BLOCK_LEN {
        cursor.skip(block_length - OBU_MIN_BLOCK_LEN, "obu trailing root fields")?;
    }

    if event != EVENT_UPDATE && event != EVENT_ALL {
        return Ok(ParsedMessage::Control);
    }
    let full = match full_raw {
        0 => false,
        1 => true,
        other => bail!("invalid Gate SBE OBU full flag {other}"),
    };

    let bids = parse_obu_levels(cursor, px_exp, sz_exp, "bid")?;
    let asks = parse_obu_levels(cursor, px_exp, sz_exp, "ask")?;
    let channel = cursor.read_var_string8("obu.channel")?;
    let stream = cursor.read_var_string8("obu.s")?;

    if !matches!(channel, "spot.obu" | "futures.obu") {
        return Ok(ParsedMessage::Control);
    }

    let event_timestamp_ns = optional_event_timestamp_ns(time_us)?;
    let timestamp_ns = if engine_ts != 0 {
        timestamp_to_ns(engine_ts, "obu.t")?
    } else {
        event_timestamp_ns
            .ok_or_else(|| anyhow!("Gate SBE OBU message missing timestamp fields"))?
    };
    let pair = pair_from_obu_stream(stream)?.to_string();
    let depth = stream
        .rsplit_once('.')
        .and_then(|(_, d)| d.parse::<u16>().ok())
        .unwrap_or(50);
    let first_seq = if full || first_id <= 0 {
        last_id
    } else {
        first_id
    };

    Ok(ParsedMessage::Obu(ObuUpdate {
        pair,
        depth,
        incremental: true,
        full,
        first_update_id: Some(first_id),
        first_seq,
        last_seq: last_id,
        timestamp_ns,
        event_timestamp_ns,
        bids,
        asks,
    }))
}

fn parse_spot_trade(cursor: &mut Cursor<'_>, block_length: usize) -> Result<ParsedMessage> {
    if block_length < SPOT_TRADE_MIN_BLOCK_LEN {
        bail!("Gate SBE spot publicTrade blockLength {block_length} < {SPOT_TRADE_MIN_BLOCK_LEN}");
    }
    let time_us = cursor.read_i64("spotTrade.time")?;
    let event = cursor.read_i8("spotTrade.e")?;
    let px_exp = cursor.read_i8("spotTrade.pxExponent")?;
    let sz_exp = cursor.read_i8("spotTrade.szExponent")?;
    let id = cursor.read_u64("spotTrade.id")?;
    let _id_market = cursor.read_u64("spotTrade.idMarket")?;
    let create_time = cursor.read_i64("spotTrade.createTime")?;
    let create_time_us = cursor.read_i64("spotTrade.createTimeUs")?;
    let side_raw = cursor.read_i8("spotTrade.side")?;
    let price_mantissa = cursor.read_i64("spotTrade.priceMantissa")?;
    let amount_mantissa = cursor.read_i64("spotTrade.amountMantissa")?;
    if block_length > SPOT_TRADE_MIN_BLOCK_LEN {
        cursor.skip(
            block_length - SPOT_TRADE_MIN_BLOCK_LEN,
            "spotTrade trailing root fields",
        )?;
    }

    if event != EVENT_UPDATE && event != EVENT_ALL {
        return Ok(ParsedMessage::Control);
    }

    let channel = cursor.read_var_string8("spotTrade.channel")?;
    if channel != "spot.trades" {
        return Ok(ParsedMessage::Control);
    }
    let currency_pair = cursor.read_var_string8("spotTrade.currencyPair")?;

    let side = match side_raw {
        0 => Side::Sell,
        1 => Side::Buy,
        other => bail!("unexpected Gate SBE spot trade side {other}"),
    };
    let price = scale_decimal(price_mantissa, px_exp, "trade price")?;
    let size = scale_decimal(amount_mantissa, sz_exp, "trade amount")?;
    let event_timestamp_ns = optional_event_timestamp_ns(time_us)?;
    let timestamp_ns = if create_time_us != 0 {
        timestamp_to_ns(create_time_us, "spotTrade.createTimeUs")?
    } else if create_time != 0 {
        timestamp_to_ns(create_time, "spotTrade.createTime")?
    } else {
        event_timestamp_ns.ok_or_else(|| anyhow!("Gate SBE spot trade missing timestamp fields"))?
    };

    Ok(ParsedMessage::Trades(vec![ParsedTrade {
        pair: currency_pair.to_string(),
        timestamp_ns,
        event_timestamp_ns,
        side,
        price,
        size,
        trade_id: id.to_string(),
        source_sequence: None,
        extra: (),
    }]))
}

fn parse_futures_trades(cursor: &mut Cursor<'_>, block_length: usize) -> Result<ParsedMessage> {
    if block_length < FUTURES_TRADE_MIN_BLOCK_LEN {
        bail!(
            "Gate SBE futures publicTrade blockLength {block_length} < {FUTURES_TRADE_MIN_BLOCK_LEN}"
        );
    }
    let time_us = cursor.read_i64("futuresTrade.time")?;
    let event = cursor.read_i8("futuresTrade.e")?;
    let px_exp = cursor.read_i8("futuresTrade.pxExponent")?;
    let sz_exp = cursor.read_i8("futuresTrade.szExponent")?;
    if block_length > FUTURES_TRADE_MIN_BLOCK_LEN {
        cursor.skip(
            block_length - FUTURES_TRADE_MIN_BLOCK_LEN,
            "futuresTrade trailing root fields",
        )?;
    }

    if event != EVENT_UPDATE && event != EVENT_ALL {
        return Ok(ParsedMessage::Control);
    }

    let entry_block_len = usize::from(cursor.read_u16("futuresTrade.trades.blockLength")?);
    let num_in_group = usize::from(cursor.read_u16("futuresTrade.trades.numInGroup")?);
    if num_in_group > 0 && entry_block_len < FUTURES_TRADE_ENTRY_MIN_BLOCK_LEN {
        bail!(
            "Gate SBE futures trade entry blockLength {entry_block_len} < {FUTURES_TRADE_ENTRY_MIN_BLOCK_LEN}"
        );
    }
    check_group_bounds(cursor, num_in_group, entry_block_len, "futuresTrade")?;
    let extra = entry_block_len.saturating_sub(FUTURES_TRADE_ENTRY_MIN_BLOCK_LEN);
    let mut raw_trades = Vec::with_capacity(num_in_group);
    for _ in 0..num_in_group {
        let t = cursor.read_i64("futuresTrade.t")?;
        let id = cursor.read_u64("futuresTrade.id")?;
        let size_mantissa = cursor.read_i64("futuresTrade.size")?;
        let price_mantissa = cursor.read_i64("futuresTrade.price")?;
        if extra > 0 {
            cursor.skip(extra, "futuresTrade entry trailing fields")?;
        }
        raw_trades.push((t, id, size_mantissa, price_mantissa));
    }

    let channel = cursor.read_var_string8("futuresTrade.channel")?;
    if channel != "futures.trades" {
        return Ok(ParsedMessage::Control);
    }
    let contract = cursor.read_var_string8("futuresTrade.contract")?;

    let event_timestamp_ns = optional_event_timestamp_ns(time_us)?;
    let mut parsed = Vec::with_capacity(raw_trades.len());
    for (t, id, size_mantissa, price_mantissa) in raw_trades {
        let signed_size = scale_decimal(size_mantissa, sz_exp, "trade size")?;
        let side = if signed_size >= 0.0 {
            Side::Buy
        } else {
            Side::Sell
        };
        let size = signed_size.abs();
        let price = scale_decimal(price_mantissa, px_exp, "trade price")?;
        let timestamp_ns = if t != 0 {
            timestamp_to_ns(t, "futuresTrade.t")?
        } else {
            event_timestamp_ns
                .ok_or_else(|| anyhow!("Gate SBE futures trade missing timestamp fields"))?
        };
        parsed.push(ParsedTrade {
            pair: contract.to_string(),
            timestamp_ns,
            event_timestamp_ns,
            side,
            price,
            size,
            trade_id: id.to_string(),
            source_sequence: None,
            extra: (),
        });
    }
    Ok(ParsedMessage::Trades(parsed))
}

/// Decode one Gate SBE binary WebSocket frame for the given category (`"spot"` or `"perp"`).
pub(crate) fn parse_binary(category: &str, bytes: &[u8]) -> Result<ParsedMessage> {
    let mut cursor = Cursor::new(bytes);
    if cursor.remaining() < HEADER_LEN {
        bail!(
            "truncated Gate SBE message header: got {} bytes, need {HEADER_LEN}",
            bytes.len()
        );
    }
    let block_length = usize::from(cursor.read_u16("header.blockLength")?);
    let template_id = cursor.read_u16("header.templateId")?;
    let _schema_id = cursor.read_u16("header.schemaId")?;
    let _version = cursor.read_u16("header.version")?;

    match template_id {
        TEMPLATE_OBU => parse_obu(&mut cursor, block_length),
        TEMPLATE_PUBLIC_TRADE => match category {
            "spot" => parse_spot_trade(&mut cursor, block_length),
            _ => parse_futures_trades(&mut cursor, block_length),
        },
        _ => Ok(ParsedMessage::Control),
    }
}

#[cfg(test)]
pub(crate) mod test_encode {
    //! Minimal SBE encoders for unit and end-to-end recorder tests.

    fn push_var_string8(buf: &mut Vec<u8>, value: &str) {
        assert!(value.len() <= u8::MAX as usize);
        buf.push(value.len() as u8);
        buf.extend_from_slice(value.as_bytes());
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_obu(
        schema_id: u16,
        version: u16,
        time_us: i64,
        event: i8,
        t: i64,
        full: bool,
        first_id: i64,
        last_id: i64,
        px_exp: i8,
        sz_exp: i8,
        bids: &[(i64, i64)],
        asks: &[(i64, i64)],
        channel: &str,
        stream: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&36u16.to_le_bytes()); // blockLength
        buf.extend_from_slice(&3u16.to_le_bytes()); // templateId = obu
        buf.extend_from_slice(&schema_id.to_le_bytes());
        buf.extend_from_slice(&version.to_le_bytes());

        buf.extend_from_slice(&time_us.to_le_bytes());
        buf.push(event as u8);
        buf.extend_from_slice(&t.to_le_bytes());
        buf.push(u8::from(full));
        buf.extend_from_slice(&first_id.to_le_bytes());
        buf.extend_from_slice(&last_id.to_le_bytes());
        buf.push(px_exp as u8);
        buf.push(sz_exp as u8);

        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(bids.len() as u16).to_le_bytes());
        for &(px, sz) in bids {
            buf.extend_from_slice(&px.to_le_bytes());
            buf.extend_from_slice(&sz.to_le_bytes());
        }

        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(asks.len() as u16).to_le_bytes());
        for &(px, sz) in asks {
            buf.extend_from_slice(&px.to_le_bytes());
            buf.extend_from_slice(&sz.to_le_bytes());
        }

        push_var_string8(&mut buf, channel);
        push_var_string8(&mut buf, stream);
        buf
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_spot_trade(
        schema_id: u16,
        version: u16,
        time_us: i64,
        event: i8,
        px_exp: i8,
        sz_exp: i8,
        id: u64,
        create_time: i64,
        create_time_us: i64,
        side: i8,
        price_mantissa: i64,
        amount_mantissa: i64,
        trade_mode: Option<u8>,
        channel: &str,
        pair: &str,
    ) -> Vec<u8> {
        let block_len: u16 = if trade_mode.is_some() { 61 } else { 60 };
        let mut buf = Vec::new();
        buf.extend_from_slice(&block_len.to_le_bytes());
        buf.extend_from_slice(&2u16.to_le_bytes()); // templateId = publicTrade
        buf.extend_from_slice(&schema_id.to_le_bytes());
        buf.extend_from_slice(&version.to_le_bytes());

        buf.extend_from_slice(&time_us.to_le_bytes());
        buf.push(event as u8);
        buf.push(px_exp as u8);
        buf.push(sz_exp as u8);
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&id.to_le_bytes()); // idMarket
        buf.extend_from_slice(&create_time.to_le_bytes());
        buf.extend_from_slice(&create_time_us.to_le_bytes());
        buf.push(side as u8);
        buf.extend_from_slice(&price_mantissa.to_le_bytes());
        buf.extend_from_slice(&amount_mantissa.to_le_bytes());
        if let Some(mode) = trade_mode {
            buf.push(mode);
        }

        push_var_string8(&mut buf, channel);
        push_var_string8(&mut buf, pair);
        push_var_string8(&mut buf, &format!("{id}-{id}"));
        if trade_mode.is_some() {
            push_var_string8(&mut buf, "BTC");
            push_var_string8(&mut buf, "USDT");
        }
        buf
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_futures_trades(
        schema_id: u16,
        version: u16,
        time_us: i64,
        event: i8,
        px_exp: i8,
        sz_exp: i8,
        trades: &[(i64, u64, i64, i64)],
        channel: &str,
        contract: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&11u16.to_le_bytes()); // blockLength
        buf.extend_from_slice(&2u16.to_le_bytes()); // templateId = publicTrade
        buf.extend_from_slice(&schema_id.to_le_bytes());
        buf.extend_from_slice(&version.to_le_bytes());

        buf.extend_from_slice(&time_us.to_le_bytes());
        buf.push(event as u8);
        buf.push(px_exp as u8);
        buf.push(sz_exp as u8);

        buf.extend_from_slice(&32u16.to_le_bytes());
        buf.extend_from_slice(&(trades.len() as u16).to_le_bytes());
        for &(t, id, size, price) in trades {
            buf.extend_from_slice(&t.to_le_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
            buf.extend_from_slice(&size.to_le_bytes());
            buf.extend_from_slice(&price.to_le_bytes());
        }

        push_var_string8(&mut buf, channel);
        push_var_string8(&mut buf, contract);
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode::*;
    use super::*;

    #[test]
    fn decodes_spot_obu_snapshot_and_incremental() {
        let snap_bytes = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            42_792_684_985,
            -3,
            -8,
            &[(47_819_700, 26_300)],
            &[(47_819_800, 15_187_700)],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        let ParsedMessage::Obu(obu) = parse_binary("spot", &snap_bytes).unwrap() else {
            panic!("expected OBU");
        };
        assert_eq!(obu.pair, "BTC_USDT");
        assert!(obu.full);
        assert_eq!(obu.first_seq, 42_792_684_985);
        assert_eq!(obu.last_seq, 42_792_684_985);
        assert_eq!(obu.timestamp_ns, 1_797_126_654_049_134_000);
        assert_eq!(obu.event_timestamp_ns, Some(1_797_126_654_052_116_000));
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 47819.7,
                size: 0.000263
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 47819.8,
                size: 0.151877
            }]
        );

        // Incremental with zero-size delete and millisecond engine timestamp (schema v2).
        let inc_bytes = encode_obu(
            2,
            2,
            1_797_126_654_074_953,
            EVENT_UPDATE,
            1_797_126_654_074,
            false,
            42_792_684_986,
            42_792_684_989,
            -3,
            -8,
            &[(47_819_700, 0)],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        let ParsedMessage::Obu(inc) = parse_binary("spot", &inc_bytes).unwrap() else {
            panic!("expected OBU");
        };
        assert!(!inc.full);
        assert_eq!(inc.first_seq, 42_792_684_986);
        assert_eq!(inc.last_seq, 42_792_684_989);
        assert_eq!(inc.timestamp_ns, 1_797_126_654_074_000_000);
        assert_eq!(inc.event_timestamp_ns, Some(1_797_126_654_074_953_000));
        assert_eq!(
            inc.bids,
            vec![Level {
                price: 47819.7,
                size: 0.0
            }]
        );
        assert!(inc.asks.is_empty());
    }

    #[test]
    fn decodes_futures_obu_snapshot_with_all_event() {
        let bytes = encode_obu(
            1,
            1,
            1_797_126_655_767_404,
            EVENT_ALL,
            1_797_126_655_760_065,
            true,
            0,
            140_369_844_640,
            -3,
            -2,
            &[(47_791_100, 655_100)],
            &[(47_791_200, 892_700)],
            "futures.obu",
            "ob.BTC_USDT.50",
        );
        let ParsedMessage::Obu(obu) = parse_binary("perp", &bytes).unwrap() else {
            panic!("expected OBU");
        };
        assert_eq!(obu.pair, "BTC_USDT");
        assert!(obu.full);
        assert_eq!(obu.first_seq, 140_369_844_640);
        assert_eq!(obu.last_seq, 140_369_844_640);
        assert_eq!(obu.timestamp_ns, 1_797_126_655_760_065_000);
        assert_eq!(obu.event_timestamp_ns, Some(1_797_126_655_767_404_000));
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 47791.1,
                size: 6551.0
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 47791.2,
                size: 8927.0
            }]
        );
    }

    #[test]
    fn decodes_spot_public_trade_v1_and_v2() {
        let v1 = encode_spot_trade(
            1,
            1,
            1_797_126_676_060_637,
            EVENT_UPDATE,
            -3,
            -8,
            241_121_588,
            1_797_126_676_000_000,
            1_797_126_676_060_333,
            1,
            47_815_200,
            41_700,
            None,
            "spot.trades",
            "BTC_USDT",
        );
        let ParsedMessage::Trades(trades) = parse_binary("spot", &v1).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].pair, "BTC_USDT");
        assert_eq!(trades[0].side, Side::Buy);
        assert_eq!(trades[0].price, 47815.2);
        assert_eq!(trades[0].size, 0.000417);
        assert_eq!(trades[0].trade_id, "241121588");
        assert_eq!(trades[0].timestamp_ns, 1_797_126_676_060_333_000);
        assert_eq!(
            trades[0].event_timestamp_ns,
            Some(1_797_126_676_060_637_000)
        );

        // Schema v2 adds tradeMode (blockLength=61) plus stock/money varStrings.
        let v2 = encode_spot_trade(
            2,
            2,
            1_797_126_676_216_675,
            EVENT_UPDATE,
            -4,
            -5,
            102_439_505,
            1_797_126_676,
            1_797_126_676_216_316,
            0,
            574_000,
            1_578_800,
            Some(1),
            "spot.trades",
            "SOL_USDT",
        );
        let ParsedMessage::Trades(trades) = parse_binary("spot", &v2).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].pair, "SOL_USDT");
        assert_eq!(trades[0].side, Side::Sell);
        assert_eq!(trades[0].price, 57.4);
        assert_eq!(trades[0].size, 15.788);
        assert_eq!(trades[0].trade_id, "102439505");
    }

    #[test]
    fn decodes_futures_public_trades_with_signed_sizes() {
        let bytes = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[
                (1_797_126_705_204_291, 938_279_659, 100, 47_796_000),
                (1_797_126_705_307_520, 938_279_688, -4_600, 47_802_900),
            ],
            "futures.trades",
            "BTC_USDT",
        );
        let ParsedMessage::Trades(trades) = parse_binary("perp", &bytes).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(trades.len(), 2);
        assert_eq!(trades[0].pair, "BTC_USDT");
        assert_eq!(trades[0].side, Side::Buy);
        assert_eq!(trades[0].price, 47796.0);
        assert_eq!(trades[0].size, 1.0);
        assert_eq!(trades[0].trade_id, "938279659");
        assert_eq!(trades[0].timestamp_ns, 1_797_126_705_204_291_000);
        assert_eq!(
            trades[0].event_timestamp_ns,
            Some(1_797_126_705_308_000_000)
        );

        assert_eq!(trades[1].side, Side::Sell);
        assert_eq!(trades[1].price, 47802.9);
        assert_eq!(trades[1].size, 46.0);
        assert_eq!(trades[1].trade_id, "938279688");
        assert_eq!(trades[1].timestamp_ns, 1_797_126_705_307_520_000);
    }

    #[test]
    fn rejects_truncated_frame_and_ignores_unknown_template() {
        assert!(parse_binary("spot", &[0u8; 4]).is_err());

        // Unknown templateId=1 (bbo) returns Control.
        let mut unknown = Vec::new();
        unknown.extend_from_slice(&44u16.to_le_bytes());
        unknown.extend_from_slice(&1u16.to_le_bytes());
        unknown.extend_from_slice(&1u16.to_le_bytes());
        unknown.extend_from_slice(&1u16.to_le_bytes());
        assert_eq!(
            parse_binary("spot", &unknown).unwrap(),
            ParsedMessage::Control
        );
    }

    #[test]
    fn incremental_obu_with_zero_first_id_falls_back_to_last_id() {
        let bytes = encode_obu(
            1,
            1,
            1_797_126_654_074_953,
            EVENT_UPDATE,
            1_797_126_654_074_185,
            false,
            0,
            42_792_684_989,
            -3,
            -8,
            &[(47_819_700, 10_000)],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        let ParsedMessage::Obu(obu) = parse_binary("spot", &bytes).unwrap() else {
            panic!("expected OBU");
        };
        assert!(!obu.full);
        assert_eq!(obu.first_update_id, Some(0));
        assert_eq!(obu.first_seq, 42_792_684_989);
        assert_eq!(obu.last_seq, 42_792_684_989);
    }

    #[test]
    fn validates_scale_decimal_and_obu_price_size_bounds() {
        assert_eq!(scale_decimal(42, 0, "px").unwrap(), 42.0);
        assert_eq!(scale_decimal(5, 2, "px").unwrap(), 500.0);
        assert!((scale_decimal(1, -22, "px").unwrap() - 1e-22).abs() < 1e-35);
        assert!((scale_decimal(1, -25, "px").unwrap() - 1e-25).abs() < 1e-38);
        assert!(scale_decimal(1, i8::MIN, "px").unwrap().is_finite());
        assert!(scale_decimal(1, i8::MAX, "px").unwrap().is_finite());

        // Non-positive OBU price rejected.
        for bad_px in [0, -100] {
            let bytes = encode_obu(
                1,
                1,
                1_797_126_654_052_116,
                EVENT_UPDATE,
                1_797_126_654_049_134,
                true,
                0,
                10,
                -3,
                -8,
                &[(bad_px, 100)],
                &[],
                "spot.obu",
                "ob.BTC_USDT.50",
            );
            assert!(parse_binary("spot", &bytes).is_err());
        }

        // Negative OBU size rejected.
        let neg_sz = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[(47_819_700, -1)],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        assert!(parse_binary("spot", &neg_sz).is_err());

        // Empty futures trades group is valid.
        let empty = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[],
            "futures.trades",
            "BTC_USDT",
        );
        assert_eq!(
            parse_binary("perp", &empty).unwrap(),
            ParsedMessage::Trades(Vec::new())
        );
    }

    #[test]
    fn handles_timestamp_fallbacks_and_rejects_negative_or_all_zero_timestamps() {
        // OBU: engine_ts == 0 falls back to publish time.
        let obu_fallback = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            0,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        let ParsedMessage::Obu(obu) = parse_binary("spot", &obu_fallback).unwrap() else {
            panic!("expected OBU");
        };
        assert_eq!(obu.timestamp_ns, 1_797_126_654_052_116_000);

        // OBU: both timestamps 0 -> error; negative timestamps -> error.
        let obu_zero = encode_obu(
            1,
            1,
            0,
            EVENT_UPDATE,
            0,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        assert!(parse_binary("spot", &obu_zero).is_err());
        let obu_neg_t = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            -1,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        assert!(parse_binary("spot", &obu_neg_t).is_err());
        let obu_neg_time = encode_obu(
            1,
            1,
            -1,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        assert!(parse_binary("spot", &obu_neg_time).is_err());

        // Spot trade: createTimeUs == 0 falls back to createTime (seconds), then to publish time.
        let spot_sec = encode_spot_trade(
            1,
            1,
            1_797_126_676_060_637,
            EVENT_UPDATE,
            -3,
            -8,
            1,
            1_797_126_676,
            0,
            1,
            47_815_200,
            41_700,
            None,
            "spot.trades",
            "BTC_USDT",
        );
        let ParsedMessage::Trades(t) = parse_binary("spot", &spot_sec).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(t[0].timestamp_ns, 1_797_126_676_000_000_000);

        let spot_pub = encode_spot_trade(
            1,
            1,
            1_797_126_676_060_637,
            EVENT_UPDATE,
            -3,
            -8,
            1,
            0,
            0,
            1,
            47_815_200,
            41_700,
            None,
            "spot.trades",
            "BTC_USDT",
        );
        let ParsedMessage::Trades(t) = parse_binary("spot", &spot_pub).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(t[0].timestamp_ns, 1_797_126_676_060_637_000);

        // Futures trade: t == 0 falls back to publish time; t < 0 errors.
        let fut_pub = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[(0, 1, 100, 47_796_000)],
            "futures.trades",
            "BTC_USDT",
        );
        let ParsedMessage::Trades(t) = parse_binary("perp", &fut_pub).unwrap() else {
            panic!("expected trade");
        };
        assert_eq!(t[0].timestamp_ns, 1_797_126_705_308_000_000);

        let fut_neg = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[(-5, 1, 100, 47_796_000)],
            "futures.trades",
            "BTC_USDT",
        );
        assert!(parse_binary("perp", &fut_neg).is_err());
    }

    #[test]
    fn rejects_malformed_blocks_groups_enums_and_utf8() {
        // Undersized root blockLength for OBU (< 36), spot trade (< 60), futures trade (< 11).
        for (cat, tid, bl) in [("spot", 3u16, 35u16), ("spot", 2, 59), ("perp", 2, 10)] {
            let mut buf = Vec::new();
            buf.extend_from_slice(&bl.to_le_bytes());
            buf.extend_from_slice(&tid.to_le_bytes());
            buf.extend_from_slice(&1u16.to_le_bytes());
            buf.extend_from_slice(&1u16.to_le_bytes());
            buf.resize(8 + usize::from(bl), 0);
            assert!(parse_binary(cat, &buf).is_err(), "{cat} tid={tid} bl={bl}");
        }

        // Truncated OBU frame at every prefix below full length.
        let valid_obu = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[(47_819_700, 26_300)],
            &[(47_819_800, 15_187_700)],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        for cut in 0..valid_obu.len() {
            assert!(
                parse_binary("spot", &valid_obu[..cut]).is_err(),
                "cut={cut}"
            );
        }

        // Inflated numInGroup rejected before allocating huge Vec.
        let mut bad_group = valid_obu.clone();
        bad_group[46..48].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(parse_binary("spot", &bad_group).is_err());

        // Undersized OBU group entry blockLength (< 16) with numInGroup > 0.
        let mut small_entry = valid_obu.clone();
        small_entry[44..46].copy_from_slice(&8u16.to_le_bytes());
        assert!(parse_binary("spot", &small_entry).is_err());

        // Invalid OBU full flag (2) and malformed stream name.
        let mut bad_full = valid_obu.clone();
        bad_full[25] = 2;
        assert!(parse_binary("spot", &bad_full).is_err());

        let bad_stream = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "BTC_USDT",
        );
        assert!(parse_binary("spot", &bad_stream).is_err());

        // Invalid UTF-8 in varString8 channel.
        let mut bad_utf8 = valid_obu.clone();
        let ch_pos = valid_obu.len() - "ob.BTC_USDT.50".len() - 1 - "spot.obu".len();
        bad_utf8[ch_pos] = 0xFF;
        assert!(parse_binary("spot", &bad_utf8).is_err());

        // Invalid spot trade side (2).
        let bad_side = encode_spot_trade(
            1,
            1,
            1_797_126_676_060_637,
            EVENT_UPDATE,
            -3,
            -8,
            1,
            1_797_126_676,
            1_797_126_676_060_333,
            2,
            47_815_200,
            41_700,
            None,
            "spot.trades",
            "BTC_USDT",
        );
        assert!(parse_binary("spot", &bad_side).is_err());

        // Undersized futures trade entry blockLength (< 32) with numInGroup > 0.
        let mut fut_small = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[(1_797_126_705_204_291, 1, 100, 47_796_000)],
            "futures.trades",
            "BTC_USDT",
        );
        fut_small[19..21].copy_from_slice(&16u16.to_le_bytes());
        assert!(parse_binary("perp", &fut_small).is_err());
    }

    #[test]
    fn skips_trailing_root_and_group_bytes_and_filters_control_frames() {
        // OBU with 4 extra root bytes and 4 extra bytes per bid entry.
        let mut buf = Vec::new();
        buf.extend_from_slice(&40u16.to_le_bytes()); // 36 + 4 trailing root bytes
        buf.extend_from_slice(&3u16.to_le_bytes());
        buf.extend_from_slice(&2u16.to_le_bytes());
        buf.extend_from_slice(&2u16.to_le_bytes());
        buf.extend_from_slice(&1_797_126_654_052_116i64.to_le_bytes());
        buf.push(EVENT_UPDATE as u8);
        buf.extend_from_slice(&1_797_126_654_049_134i64.to_le_bytes());
        buf.push(1); // full
        buf.extend_from_slice(&0i64.to_le_bytes());
        buf.extend_from_slice(&42i64.to_le_bytes());
        buf.push((-3i8) as u8);
        buf.push((-8i8) as u8);
        buf.extend_from_slice(&[0xAA, 0xBB, 0xCC, 0xDD]); // trailing root bytes
        // bids: entry_block_len = 20 (16 + 4 trailing), num = 1
        buf.extend_from_slice(&20u16.to_le_bytes());
        buf.extend_from_slice(&1u16.to_le_bytes());
        buf.extend_from_slice(&47_819_700i64.to_le_bytes());
        buf.extend_from_slice(&26_300i64.to_le_bytes());
        buf.extend_from_slice(&[1, 2, 3, 4]);
        // asks: empty
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&0u16.to_le_bytes());
        buf.push(8);
        buf.extend_from_slice(b"spot.obu");
        buf.push(14);
        buf.extend_from_slice(b"ob.BTC_USDT.50");

        let ParsedMessage::Obu(obu) = parse_binary("spot", &buf).unwrap() else {
            panic!("expected OBU");
        };
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 47819.7,
                size: 0.000263
            }]
        );

        // Futures trades with 4 extra root bytes and 4 extra bytes per trade entry.
        let mut fbuf = Vec::new();
        fbuf.extend_from_slice(&15u16.to_le_bytes()); // 11 + 4 trailing root bytes
        fbuf.extend_from_slice(&2u16.to_le_bytes());
        fbuf.extend_from_slice(&1u16.to_le_bytes());
        fbuf.extend_from_slice(&2u16.to_le_bytes());
        fbuf.extend_from_slice(&1_797_126_705_308_000i64.to_le_bytes());
        fbuf.push(EVENT_UPDATE as u8);
        fbuf.push((-3i8) as u8);
        fbuf.push((-2i8) as u8);
        fbuf.extend_from_slice(&[9, 9, 9, 9]);
        fbuf.extend_from_slice(&36u16.to_le_bytes()); // 32 + 4 trailing entry bytes
        fbuf.extend_from_slice(&1u16.to_le_bytes());
        fbuf.extend_from_slice(&1_797_126_705_204_291i64.to_le_bytes());
        fbuf.extend_from_slice(&77u64.to_le_bytes());
        fbuf.extend_from_slice(&(-250i64).to_le_bytes());
        fbuf.extend_from_slice(&47_796_000i64.to_le_bytes());
        fbuf.extend_from_slice(&[5, 6, 7, 8]);
        fbuf.push(14);
        fbuf.extend_from_slice(b"futures.trades");
        fbuf.push(8);
        fbuf.extend_from_slice(b"BTC_USDT");

        let ParsedMessage::Trades(trades) = parse_binary("perp", &fbuf).unwrap() else {
            panic!("expected futures trades");
        };
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].side, Side::Sell);
        assert_eq!(trades[0].size, 2.5);
        assert_eq!(trades[0].price, 47796.0);

        // Non-Update/All event and unknown channel return Control.
        let sub_event = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            0,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.obu",
            "ob.BTC_USDT.50",
        );
        assert_eq!(
            parse_binary("spot", &sub_event).unwrap(),
            ParsedMessage::Control
        );

        let other_ch = encode_obu(
            1,
            1,
            1_797_126_654_052_116,
            EVENT_UPDATE,
            1_797_126_654_049_134,
            true,
            0,
            10,
            -3,
            -8,
            &[],
            &[],
            "spot.rpi_obu",
            "ob.BTC_USDT.50",
        );
        assert_eq!(
            parse_binary("spot", &other_ch).unwrap(),
            ParsedMessage::Control
        );

        let other_spot_tr = encode_spot_trade(
            1,
            1,
            1_797_126_676_060_637,
            EVENT_UPDATE,
            -3,
            -8,
            1,
            1_797_126_676,
            1_797_126_676_060_333,
            1,
            47_815_200,
            41_700,
            None,
            "spot.trades_v2",
            "BTC_USDT",
        );
        assert_eq!(
            parse_binary("spot", &other_spot_tr).unwrap(),
            ParsedMessage::Control
        );

        let other_fut_tr = encode_futures_trades(
            1,
            1,
            1_797_126_705_308_000,
            EVENT_UPDATE,
            -3,
            -2,
            &[],
            "futures.other",
            "BTC_USDT",
        );
        assert_eq!(
            parse_binary("perp", &other_fut_tr).unwrap(),
            ParsedMessage::Control
        );
    }
}
