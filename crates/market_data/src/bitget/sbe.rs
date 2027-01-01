//! Binary Simple Binary Encoding (SBE) decoder for Bitget v3 public SBE
//! WebSocket frames (`wss://ws.bitget.com/v3/ws/public/sbe`).
//!
//! Supported templates (little-endian, schemaId=1, version>=5):
//! - `1001`: `books50` (50-level snapshot `depthAction=0` / incremental update `depthAction=1`)
//! - `1002`: `books1` (real-time BBO snapshot)
//! - `1003`: `publicTrade` (real-time trade batch, newest-first on the wire)

use super::config::BookChannel;
use super::parse::{BookUpdate, ParsedMessage, ParsedTrade};
use crate::level_events::Level;
use crate::recorder_common::timestamp_us_to_ns;
use anyhow::{Context, Result, bail};
use monte_core::Side;

const HEADER_LEN: usize = 8;
const TEMPLATE_BOOKS50: u16 = 1001;
const TEMPLATE_BOOKS1: u16 = 1002;
const TEMPLATE_PUBLIC_TRADE: u16 = 1003;

/// Minimum root block lengths for each template's parsed fields.
const BOOKS50_MIN_ROOT_V5: usize = 36;
const BOOKS50_MIN_ROOT_PRE_V5: usize = 27;
const BOOKS1_MIN_ROOT: usize = 59;
const TRADE_MIN_ROOT: usize = 11;
const TRADE_ENTRY_MIN_LEN_V4: usize = 34;
const TRADE_ENTRY_MIN_LEN_PRE_V4: usize = 33;
/// Trades carry `isRPI` since this schema version. Padding keeps the entry
/// length the same, so only the version tells.
const TRADE_RPI_VERSION: u16 = 4;
const LEVEL_ENTRY_MIN_LEN: usize = 16;

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize, label: &str) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| anyhow::anyhow!("Bitget SBE offset overflow reading {label}"))?;
        if end > self.buf.len() {
            bail!(
                "Bitget SBE frame truncated while reading {label}: need {end} bytes, have {}",
                self.buf.len()
            );
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self, label: &str) -> Result<u8> {
        Ok(self.take(1, label)?[0])
    }

    fn read_i8(&mut self, label: &str) -> Result<i8> {
        Ok(self.take(1, label)?[0] as i8)
    }

    fn read_u16(&mut self, label: &str) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2, label)?.try_into().unwrap()))
    }

    fn read_i64(&mut self, label: &str) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take(8, label)?.try_into().unwrap()))
    }

    fn read_u64(&mut self, label: &str) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8, label)?.try_into().unwrap()))
    }

    fn seek(&mut self, pos: usize, label: &str) -> Result<()> {
        if pos > self.buf.len() {
            bail!(
                "Bitget SBE frame truncated seeking past {label}: need {pos} bytes, have {}",
                self.buf.len()
            );
        }
        self.pos = pos;
        Ok(())
    }

    fn read_var_string8(&mut self, label: &str) -> Result<String> {
        let len = usize::from(self.read_u8(label)?);
        let bytes = self.take(len, label)?;
        let text = std::str::from_utf8(bytes)
            .with_context(|| format!("Bitget SBE {label} is not valid UTF-8"))?;
        Ok(text.to_string())
    }
}

/// Convert an SBE fixed-point `(mantissa, exponent)` pair (`mantissa * 10^exponent`)
/// to `f64`, dividing by `10^(-exponent)` for negative exponents to avoid
/// binary-fraction rounding drift (e.g. `478853 / 10.0 == 47885.3`).
fn scale_decimal(mantissa: i64, exponent: i8) -> Result<f64> {
    let m = mantissa as f64;
    let value = if exponent == 0 {
        m
    } else if exponent < 0 {
        let denom = 10_f64.powi(-i32::from(exponent));
        m / denom
    } else {
        let factor = 10_f64.powi(i32::from(exponent));
        m * factor
    };
    if !value.is_finite() {
        bail!("non-finite Bitget SBE decimal mantissa={mantissa} exponent={exponent}");
    }
    Ok(value)
}

fn u64_us_to_ns(us: u64, field: &str) -> Result<i64> {
    let us_i64 = i64::try_from(us)
        .with_context(|| format!("Bitget SBE {field} timestamp overflow: {us}"))?;
    if us_i64 <= 0 {
        bail!("non-positive Bitget SBE {field} timestamp {us_i64}");
    }
    timestamp_us_to_ns("Bitget SBE", us_i64)
}

fn u64_to_seq(raw: u64, field: &str) -> Result<i64> {
    i64::try_from(raw).with_context(|| format!("Bitget SBE {field} overflow: {raw}"))
}

fn decode_level_group(
    cur: &mut Cursor<'_>,
    price_exp: i8,
    size_exp: i8,
    label: &str,
) -> Result<Vec<Level>> {
    let entry_bl = usize::from(cur.read_u16(label)?);
    let num = usize::from(cur.read_u16(label)?);
    if entry_bl < LEVEL_ENTRY_MIN_LEN {
        bail!("Bitget SBE {label} entryBlockLength {entry_bl} < {LEVEL_ENTRY_MIN_LEN}");
    }
    let mut levels = Vec::with_capacity(num);
    for _ in 0..num {
        let start = cur.pos;
        let price_raw = cur.read_i64(label)?;
        let size_raw = cur.read_i64(label)?;
        cur.seek(start + entry_bl, label)?;
        if price_raw <= 0 || size_raw < 0 {
            continue;
        }
        let price = scale_decimal(price_raw, price_exp)?;
        let size = scale_decimal(size_raw, size_exp)?;
        levels.push(Level { price, size });
    }
    Ok(levels)
}

/// Decode one Bitget v3 public SBE binary frame into a [`ParsedMessage`].
pub(crate) fn parse_sbe_message(data: &[u8]) -> Result<ParsedMessage> {
    let mut cur = Cursor::new(data);
    let block_length = usize::from(cur.read_u16("header.blockLength")?);
    let template_id = cur.read_u16("header.templateId")?;
    let _schema_id = cur.read_u16("header.schemaId")?;
    let version = cur.read_u16("header.version")?;
    let root_end = HEADER_LEN + block_length;

    match template_id {
        TEMPLATE_BOOKS50 => decode_books50(&mut cur, block_length, root_end, version),
        TEMPLATE_BOOKS1 => decode_books1(&mut cur, block_length, root_end),
        TEMPLATE_PUBLIC_TRADE => decode_public_trade(&mut cur, block_length, root_end, version),
        other => bail!("unsupported Bitget SBE templateId {other}"),
    }
}

fn decode_books50(
    cur: &mut Cursor<'_>,
    block_length: usize,
    root_end: usize,
    version: u16,
) -> Result<ParsedMessage> {
    let min_root = if version >= 5 {
        BOOKS50_MIN_ROOT_V5
    } else {
        BOOKS50_MIN_ROOT_PRE_V5
    };
    if block_length < min_root {
        bail!("Bitget SBE books50 blockLength {block_length} < {min_root} (version={version})");
    }
    let ts_us = cur.read_u64("books50.ts")?;
    let seq = u64_to_seq(cur.read_u64("books50.seq")?, "books50.seq")?;
    let price_exp = cur.read_i8("books50.priceExponent")?;
    let size_exp = cur.read_i8("books50.sizeExponent")?;
    let sts_us = cur.read_u64("books50.sts")?;
    let _category = cur.read_u8("books50.category")?;
    let (pseq, snapshot) = if version >= 5 {
        let pseq_raw = cur.read_u64("books50.pseq")?;
        let depth_action = cur.read_u8("books50.depthAction")?;
        let snapshot = match depth_action {
            0 => true,
            1 => false,
            other => bail!("unsupported Bitget SBE books50 depthAction {other}"),
        };
        let pseq = if snapshot {
            // A snapshot can use u64::MAX for an absent predecessor.
            i64::try_from(pseq_raw).ok()
        } else {
            Some(u64_to_seq(pseq_raw, "books50.pseq")?)
        };
        (pseq, snapshot)
    } else {
        (None, true)
    };
    cur.seek(root_end, "books50.root")?;

    let asks = decode_level_group(cur, price_exp, size_exp, "books50.asks")?;
    let bids = decode_level_group(cur, price_exp, size_exp, "books50.bids")?;
    let venue_symbol = cur.read_var_string8("books50.symbol")?;

    let timestamp_ns = u64_us_to_ns(ts_us, "books50.ts")?;
    let event_timestamp_ns = if sts_us > 0 {
        Some(u64_us_to_ns(sts_us, "books50.sts")?)
    } else {
        None
    };

    Ok(ParsedMessage::Books(vec![BookUpdate {
        venue_symbol,
        channel: BookChannel::Books50,
        snapshot,
        seq,
        pseq,
        timestamp_ns,
        event_timestamp_ns,
        bids,
        asks,
    }]))
}

fn decode_books1(
    cur: &mut Cursor<'_>,
    block_length: usize,
    root_end: usize,
) -> Result<ParsedMessage> {
    if block_length < BOOKS1_MIN_ROOT {
        bail!("Bitget SBE books1 blockLength {block_length} < {BOOKS1_MIN_ROOT}");
    }
    let ts_us = cur.read_u64("books1.ts")?;
    let bid_price_raw = cur.read_i64("books1.bidPrice")?;
    let bid_size_raw = cur.read_i64("books1.bidSize")?;
    let ask_price_raw = cur.read_i64("books1.askPrice")?;
    let ask_size_raw = cur.read_i64("books1.askSize")?;
    let price_exp = cur.read_i8("books1.priceExponent")?;
    let size_exp = cur.read_i8("books1.sizeExponent")?;
    let seq = u64_to_seq(cur.read_u64("books1.seq")?, "books1.seq")?;
    let sts_us = cur.read_u64("books1.sts")?;
    let _category = cur.read_u8("books1.category")?;
    cur.seek(root_end, "books1.root")?;

    let venue_symbol = cur.read_var_string8("books1.symbol")?;
    let timestamp_ns = u64_us_to_ns(ts_us, "books1.ts")?;
    let event_timestamp_ns = if sts_us > 0 {
        Some(u64_us_to_ns(sts_us, "books1.sts")?)
    } else {
        None
    };

    let mut bids = Vec::with_capacity(1);
    if bid_price_raw > 0 && bid_size_raw > 0 {
        bids.push(Level {
            price: scale_decimal(bid_price_raw, price_exp)?,
            size: scale_decimal(bid_size_raw, size_exp)?,
        });
    }
    let mut asks = Vec::with_capacity(1);
    if ask_price_raw > 0 && ask_size_raw > 0 {
        asks.push(Level {
            price: scale_decimal(ask_price_raw, price_exp)?,
            size: scale_decimal(ask_size_raw, size_exp)?,
        });
    }

    Ok(ParsedMessage::Books(vec![BookUpdate {
        venue_symbol,
        channel: BookChannel::Books1,
        snapshot: true,
        seq,
        pseq: None,
        timestamp_ns,
        event_timestamp_ns,
        bids,
        asks,
    }]))
}

fn decode_public_trade(
    cur: &mut Cursor<'_>,
    block_length: usize,
    root_end: usize,
    version: u16,
) -> Result<ParsedMessage> {
    if block_length < TRADE_MIN_ROOT {
        bail!("Bitget SBE publicTrade blockLength {block_length} < {TRADE_MIN_ROOT}");
    }
    let price_exp = cur.read_i8("publicTrade.priceExponent")?;
    let size_exp = cur.read_i8("publicTrade.sizeExponent")?;
    let sts_us = cur.read_u64("publicTrade.sts")?;
    let _category = cur.read_u8("publicTrade.category")?;
    cur.seek(root_end, "publicTrade.root")?;

    let entry_bl = usize::from(cur.read_u16("publicTrade.entryBlockLength")?);
    let num = usize::from(cur.read_u16("publicTrade.numInGroup")?);
    let has_rpi = version >= TRADE_RPI_VERSION;
    let min_entry = if has_rpi {
        TRADE_ENTRY_MIN_LEN_V4
    } else {
        TRADE_ENTRY_MIN_LEN_PRE_V4
    };
    if entry_bl < min_entry {
        bail!("Bitget SBE publicTrade entryBlockLength {entry_bl} < {min_entry}");
    }

    let mut raw_trades = Vec::with_capacity(num);
    for _ in 0..num {
        let start = cur.pos;
        let ts_us = cur.read_u64("publicTrade.ts")?;
        let trade_id = cur.read_u64("publicTrade.tradeId")?;
        let price = scale_decimal(cur.read_i64("publicTrade.price")?, price_exp)?;
        let size = scale_decimal(cur.read_i64("publicTrade.size")?, size_exp)?;
        let side = match cur.read_u8("publicTrade.side")? {
            0 => Side::Buy,
            1 => Side::Sell,
            other => bail!("unsupported Bitget SBE publicTrade side {other}"),
        };
        let rpi = if has_rpi {
            Some(cur.read_u8("publicTrade.isRPI")? == 1)
        } else {
            None
        };
        cur.seek(start + entry_bl, "publicTrade.entry")?;
        let timestamp_ns = u64_us_to_ns(ts_us, "publicTrade.ts")?;
        raw_trades.push((timestamp_ns, trade_id, price, size, side, rpi));
    }

    let venue_symbol = cur.read_var_string8("publicTrade.symbol")?;
    let event_timestamp_ns = if sts_us > 0 {
        Some(u64_us_to_ns(sts_us, "publicTrade.sts")?)
    } else {
        None
    };

    let trades = raw_trades
        .into_iter()
        .map(
            |(timestamp_ns, trade_id, price, size, side, rpi)| ParsedTrade {
                venue_symbol: venue_symbol.clone(),
                timestamp_ns,
                event_timestamp_ns,
                side,
                price,
                size,
                trade_id: trade_id.to_string(),
                rpi,
            },
        )
        .collect();

    Ok(ParsedMessage::Trades(trades))
}

#[cfg(test)]
pub(crate) mod test_encode {
    use super::*;

    pub(crate) fn encode_books50(
        ts_us: u64,
        sts_us: u64,
        seq: u64,
        pseq: u64,
        snapshot: bool,
        price_exp: i8,
        size_exp: i8,
        asks: &[(i64, i64)],
        bids: &[(i64, i64)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&40_u16.to_le_bytes());
        buf.extend_from_slice(&TEMPLATE_BOOKS50.to_le_bytes());
        buf.extend_from_slice(&1_u16.to_le_bytes());
        buf.extend_from_slice(&5_u16.to_le_bytes());
        buf.extend_from_slice(&ts_us.to_le_bytes());
        buf.extend_from_slice(&seq.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        buf.extend_from_slice(&sts_us.to_le_bytes());
        buf.push(0); // category
        buf.extend_from_slice(&pseq.to_le_bytes());
        buf.push(if snapshot { 0 } else { 1 });
        buf.extend_from_slice(&[0_u8; 4]); // padding to 40 bytes
        for levels in [asks, bids] {
            buf.extend_from_slice(&16_u16.to_le_bytes());
            buf.extend_from_slice(&(levels.len() as u16).to_le_bytes());
            for &(p, s) in levels {
                buf.extend_from_slice(&p.to_le_bytes());
                buf.extend_from_slice(&s.to_le_bytes());
            }
        }
        buf.push(symbol.len() as u8);
        buf.extend_from_slice(symbol.as_bytes());
        buf
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_books1(
        ts_us: u64,
        sts_us: u64,
        seq: u64,
        bid_p: i64,
        bid_s: i64,
        ask_p: i64,
        ask_s: i64,
        price_exp: i8,
        size_exp: i8,
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&64_u16.to_le_bytes());
        buf.extend_from_slice(&TEMPLATE_BOOKS1.to_le_bytes());
        buf.extend_from_slice(&1_u16.to_le_bytes());
        buf.extend_from_slice(&5_u16.to_le_bytes());
        buf.extend_from_slice(&ts_us.to_le_bytes());
        buf.extend_from_slice(&bid_p.to_le_bytes());
        buf.extend_from_slice(&bid_s.to_le_bytes());
        buf.extend_from_slice(&ask_p.to_le_bytes());
        buf.extend_from_slice(&ask_s.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        buf.extend_from_slice(&seq.to_le_bytes());
        buf.extend_from_slice(&sts_us.to_le_bytes());
        buf.push(0); // category
        buf.extend_from_slice(&[0_u8; 5]); // padding to 64 bytes
        buf.push(symbol.len() as u8);
        buf.extend_from_slice(symbol.as_bytes());
        buf
    }

    pub(crate) fn encode_public_trade(
        sts_us: u64,
        price_exp: i8,
        size_exp: i8,
        trades: &[(u64, u64, i64, i64, u8, bool)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&16_u16.to_le_bytes());
        buf.extend_from_slice(&TEMPLATE_PUBLIC_TRADE.to_le_bytes());
        buf.extend_from_slice(&1_u16.to_le_bytes());
        buf.extend_from_slice(&5_u16.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        buf.extend_from_slice(&sts_us.to_le_bytes());
        buf.push(0); // category
        buf.extend_from_slice(&[0_u8; 5]); // padding to 16 bytes
        buf.extend_from_slice(&40_u16.to_le_bytes());
        buf.extend_from_slice(&(trades.len() as u16).to_le_bytes());
        for &(ts_us, tid, p, s, side, rpi) in trades {
            buf.extend_from_slice(&ts_us.to_le_bytes());
            buf.extend_from_slice(&tid.to_le_bytes());
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&s.to_le_bytes());
            buf.push(side);
            buf.push(rpi.into());
            buf.extend_from_slice(&[0_u8; 6]); // padding to 40 bytes
        }
        buf.push(symbol.len() as u8);
        buf.extend_from_slice(symbol.as_bytes());
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode::*;
    use super::*;

    #[test]
    fn decodes_books50_snapshot_and_update() {
        let frame = encode_books50(
            1_700_000_000_000_000,
            1_700_000_000_001_000,
            42,
            41,
            false,
            -2,
            -4,
            &[(6_566_738, 10_000), (6_566_838, 0)],
            &[(6_566_438, 30_000)],
            "BTCUSDT",
        );
        let ParsedMessage::Books(books) = parse_sbe_message(&frame).unwrap() else {
            panic!("expected Books");
        };
        assert_eq!(books.len(), 1);
        let b = &books[0];
        assert_eq!(b.venue_symbol, "BTCUSDT");
        assert_eq!(b.channel, BookChannel::Books50);
        assert!(!b.snapshot);
        assert_eq!(b.seq, 42);
        assert_eq!(b.pseq, Some(41));
        assert_eq!(b.timestamp_ns, 1_700_000_000_000_000_000);
        assert_eq!(b.event_timestamp_ns, Some(1_700_000_000_001_000_000));
        assert_eq!(
            b.asks,
            vec![
                Level {
                    price: 65667.38,
                    size: 1.0
                },
                Level {
                    price: 65668.38,
                    size: 0.0
                }
            ]
        );
        assert_eq!(
            b.bids,
            vec![Level {
                price: 65664.38,
                size: 3.0
            }]
        );
    }

    #[test]
    fn decodes_books1_bbo() {
        let frame = encode_books1(
            1_797_128_007_211_000,
            1_797_128_007_211_582,
            1_404_808_871_400,
            478_853,
            183,
            478_854,
            21_501,
            -1,
            -4,
            "BTCUSDT",
        );
        let ParsedMessage::Books(books) = parse_sbe_message(&frame).unwrap() else {
            panic!("expected Books");
        };
        let b = &books[0];
        assert_eq!(b.venue_symbol, "BTCUSDT");
        assert_eq!(b.channel, BookChannel::Books1);
        assert!(b.snapshot);
        assert_eq!(b.seq, 1_404_808_871_400);
        assert_eq!(b.pseq, None);
        assert_eq!(b.timestamp_ns, 1_797_128_007_211_000_000);
        assert_eq!(b.event_timestamp_ns, Some(1_797_128_007_211_582_000));
        assert_eq!(
            b.bids,
            vec![Level {
                price: 47885.3,
                size: 0.0183
            }]
        );
        assert_eq!(
            b.asks,
            vec![Level {
                price: 47885.4,
                size: 2.1501
            }]
        );
    }

    #[test]
    fn decodes_public_trade_and_preserves_newest_first_batch() {
        let frame = encode_public_trade(
            1_797_128_008_615_296,
            -1,
            -4,
            &[
                (
                    1_797_128_008_614_000,
                    1_515_830_223_045_410_824,
                    478_837,
                    2,
                    1,
                    true,
                ),
                (
                    1_797_128_008_614_000,
                    1_515_830_223_045_410_820,
                    478_853,
                    31,
                    0,
                    false,
                ),
            ],
            "BTCUSDT",
        );
        let decode = |frame: &[u8]| match parse_sbe_message(frame).unwrap() {
            ParsedMessage::Trades(trades) => trades,
            other => panic!("expected Trades, got {other:?}"),
        };
        let trades = decode(&frame);
        assert_eq!([trades[0].rpi, trades[1].rpi], [Some(true), Some(false)]);
        // Before version 4 the same byte is padding.
        let mut older = frame.clone();
        older[6..8].copy_from_slice(&3_u16.to_le_bytes());
        assert!(decode(&older).iter().all(|trade| trade.rpi.is_none()));
        assert_eq!(trades.len(), 2);
        assert_eq!(trades[0].trade_id, "1515830223045410824");
        assert_eq!(trades[0].side, Side::Sell);
        assert_eq!(trades[0].price, 47883.7);
        assert_eq!(trades[0].size, 0.0002);
        assert_eq!(trades[1].trade_id, "1515830223045410820");
        assert_eq!(trades[1].side, Side::Buy);
        assert_eq!(trades[1].price, 47885.3);
        assert_eq!(trades[1].size, 0.0031);
        assert_eq!(
            trades[1].event_timestamp_ns,
            Some(1_797_128_008_615_296_000)
        );
    }

    #[test]
    fn books50_snapshot_ignores_pseq_u64_max_and_skips_non_positive_prices() {
        let frame = encode_books50(
            1_700_000_000_000_000,
            0, // sts=0 -> event_timestamp_ns = None
            50,
            u64::MAX,
            true,
            -2,
            -4,
            &[(6_566_738, 10_000), (0, 5_000), (-100, 5_000)],
            &[(6_566_438, 30_000), (6_566_338, -1)],
            "BTCUSDT",
        );
        let ParsedMessage::Books(books) = parse_sbe_message(&frame).unwrap() else {
            panic!("expected Books");
        };
        let b = &books[0];
        assert!(b.snapshot);
        assert_eq!(b.pseq, None);
        assert_eq!(b.event_timestamp_ns, None);
        assert_eq!(b.asks.len(), 1);
        assert_eq!(b.bids.len(), 1);
    }

    #[test]
    fn books1_handles_empty_side_and_zero_sts() {
        let frame = encode_books1(
            1_797_128_007_211_000,
            0,
            100,
            0,
            0,
            478_854,
            21_501,
            -1,
            -4,
            "BTCUSDT",
        );
        let ParsedMessage::Books(books) = parse_sbe_message(&frame).unwrap() else {
            panic!("expected Books");
        };
        assert!(books[0].bids.is_empty());
        assert_eq!(books[0].asks.len(), 1);
        assert_eq!(books[0].event_timestamp_ns, None);
    }

    #[test]
    fn rejects_truncated_or_malformed_sbe_frames() {
        // Truncated header
        assert!(parse_sbe_message(&[0_u8; 4]).is_err());

        // Unsupported templateId
        let mut bad_tid = [0_u8; 8];
        bad_tid[2..4].copy_from_slice(&9999_u16.to_le_bytes());
        assert!(parse_sbe_message(&bad_tid).is_err());

        // Undersized blockLength for books50 v5
        let mut bad_bl = [0_u8; 16];
        bad_bl[0..2].copy_from_slice(&10_u16.to_le_bytes());
        bad_bl[2..4].copy_from_slice(&TEMPLATE_BOOKS50.to_le_bytes());
        bad_bl[6..8].copy_from_slice(&5_u16.to_le_bytes());
        assert!(parse_sbe_message(&bad_bl).is_err());

        // Invalid depthAction on books50
        let mut bad_action = encode_books50(
            1_700_000_000_000_000,
            1_700_000_000_001_000,
            42,
            41,
            false,
            -2,
            -4,
            &[],
            &[],
            "BTCUSDT",
        );
        bad_action[8 + 35] = 9;
        assert!(parse_sbe_message(&bad_action).is_err());

        // Invalid side on publicTrade
        let bad_side = encode_public_trade(
            1_797_128_008_615_296,
            -1,
            -4,
            &[(1_797_128_008_614_000, 1, 478_853, 31, 2, false)],
            "BTCUSDT",
        );
        assert!(parse_sbe_message(&bad_side).is_err());

        // Truncated trade frame
        let valid_trade = encode_public_trade(
            1_797_128_008_615_296,
            -1,
            -4,
            &[(1_797_128_008_614_000, 1, 478_853, 31, 0, false)],
            "BTCUSDT",
        );
        assert!(parse_sbe_message(&valid_trade[..valid_trade.len() - 3]).is_err());

        // From version 4 on, a trade entry must have room for `isRPI`
        let mut short_entry = valid_trade.clone();
        short_entry[24..26].copy_from_slice(&33_u16.to_le_bytes());
        assert!(parse_sbe_message(&short_entry).is_err());
    }
}
