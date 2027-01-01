//! Zero-dependency binary decoder for Binance Spot SBE Market Data Streams
//! (`stream_1_0.xml`, `schemaId = 1`, little-endian).
//!
//! Supported templates:
//! - `10000` (`TradesStreamEvent`) — `<symbol>@trade`
//! - `10001` (`BestBidAskStreamEvent`) — `<symbol>@bestBidAsk`
//! - `10002` (`DepthSnapshotStreamEvent`) — `<symbol>@depth20`
//! - `10003` (`DepthDiffStreamEvent`) — `<symbol>@depth`

use crate::level_events::Level;
use anyhow::{Result, bail, ensure};

pub(super) const SBE_SCHEMA_ID: u16 = 1;
pub(super) const TEMPLATE_TRADES: u16 = 10000;
pub(super) const TEMPLATE_BEST_BID_ASK: u16 = 10001;
pub(super) const TEMPLATE_DEPTH_SNAPSHOT: u16 = 10002;
pub(super) const TEMPLATE_DEPTH_DIFF: u16 = 10003;

const HEADER_LEN: usize = 8;

#[derive(Debug, PartialEq)]
pub(super) struct SbeTrade {
    pub(super) id: i64,
    pub(super) price: f64,
    pub(super) qty: f64,
    pub(super) is_buyer_maker: bool,
}

#[derive(Debug, PartialEq)]
pub(super) enum SbeStreamEvent {
    Trades {
        symbol: String,
        event_time_ns: i64,
        transact_time_ns: i64,
        trades: Vec<SbeTrade>,
    },
    BestBidAsk {
        symbol: String,
        event_time_ns: i64,
        book_update_id: i64,
        bid_price: f64,
        bid_qty: f64,
        ask_price: f64,
        ask_qty: f64,
    },
    DepthSnapshot {
        symbol: String,
        event_time_ns: i64,
        book_update_id: i64,
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    DepthDiff {
        symbol: String,
        event_time_ns: i64,
        first_book_update_id: i64,
        last_book_update_id: i64,
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
}

/// Decode one Binance Spot SBE binary WebSocket frame.
pub(super) fn decode_frame(bytes: &[u8]) -> Result<SbeStreamEvent> {
    let mut cursor = Cursor::new(bytes);
    ensure!(
        bytes.len() >= HEADER_LEN,
        "Binance SBE frame too short for messageHeader ({} bytes)",
        bytes.len()
    );
    let block_length = cursor.read_u16()? as usize;
    let template_id = cursor.read_u16()?;
    let schema_id = cursor.read_u16()?;
    let _version = cursor.read_u16()?;
    ensure!(
        schema_id == SBE_SCHEMA_ID,
        "unexpected Binance SBE schemaId {schema_id}; expected {SBE_SCHEMA_ID}"
    );
    let body_start = cursor.pos;
    ensure!(
        body_start.saturating_add(block_length) <= bytes.len(),
        "Binance SBE frame truncated in root block (need {block_length} bytes)"
    );

    match template_id {
        TEMPLATE_TRADES => decode_trades(&mut cursor, body_start, block_length),
        TEMPLATE_BEST_BID_ASK => decode_best_bid_ask(&mut cursor, body_start, block_length),
        TEMPLATE_DEPTH_SNAPSHOT => decode_depth_snapshot(&mut cursor, body_start, block_length),
        TEMPLATE_DEPTH_DIFF => decode_depth_diff(&mut cursor, body_start, block_length),
        other => bail!("unsupported Binance SBE templateId {other}"),
    }
}

fn decode_trades(
    cursor: &mut Cursor<'_>,
    body_start: usize,
    block_length: usize,
) -> Result<SbeStreamEvent> {
    ensure!(
        block_length >= 18,
        "Binance SBE TradesStreamEvent blockLength {block_length} < 18"
    );
    let event_time_ns = us_to_ns(cursor.read_i64()?)?;
    let transact_time_ns = us_to_ns(cursor.read_i64()?)?;
    let price_exp = cursor.read_i8()?;
    let qty_exp = cursor.read_i8()?;
    cursor.pos = body_start + block_length;

    // groupSizeEncoding: blockLength (u16), numInGroup (u32)
    let group_block_len = cursor.read_u16()? as usize;
    let num_in_group = cursor.read_u32()? as usize;
    ensure!(
        group_block_len >= 25,
        "Binance SBE TradesStreamEvent group blockLength {group_block_len} < 25"
    );
    ensure!(
        cursor.remaining() >= num_in_group.saturating_mul(group_block_len),
        "Binance SBE TradesStreamEvent truncated in trades group"
    );
    let mut trades = Vec::with_capacity(num_in_group);
    for _ in 0..num_in_group {
        let entry_start = cursor.pos;
        let id = cursor.read_i64()?;
        let price = scale_decimal(cursor.read_i64()?, price_exp);
        let qty = scale_decimal(cursor.read_i64()?, qty_exp);
        let is_buyer_maker = match cursor.read_u8()? {
            0 => false,
            1 => true,
            other => bail!("invalid Binance SBE boolEnum value {other}"),
        };
        cursor.pos = entry_start + group_block_len;
        trades.push(SbeTrade {
            id,
            price,
            qty,
            is_buyer_maker,
        });
    }
    let symbol = cursor.read_var_string8()?;
    Ok(SbeStreamEvent::Trades {
        symbol,
        event_time_ns,
        transact_time_ns,
        trades,
    })
}

fn decode_best_bid_ask(
    cursor: &mut Cursor<'_>,
    body_start: usize,
    block_length: usize,
) -> Result<SbeStreamEvent> {
    ensure!(
        block_length >= 50,
        "Binance SBE BestBidAskStreamEvent blockLength {block_length} < 50"
    );
    let event_time_ns = us_to_ns(cursor.read_i64()?)?;
    let book_update_id = cursor.read_i64()?;
    let price_exp = cursor.read_i8()?;
    let qty_exp = cursor.read_i8()?;
    let bid_price = scale_decimal(cursor.read_i64()?, price_exp);
    let bid_qty = scale_decimal(cursor.read_i64()?, qty_exp);
    let ask_price = scale_decimal(cursor.read_i64()?, price_exp);
    let ask_qty = scale_decimal(cursor.read_i64()?, qty_exp);
    cursor.pos = body_start + block_length;
    let symbol = cursor.read_var_string8()?;
    Ok(SbeStreamEvent::BestBidAsk {
        symbol,
        event_time_ns,
        book_update_id,
        bid_price,
        bid_qty,
        ask_price,
        ask_qty,
    })
}

fn decode_depth_snapshot(
    cursor: &mut Cursor<'_>,
    body_start: usize,
    block_length: usize,
) -> Result<SbeStreamEvent> {
    ensure!(
        block_length >= 18,
        "Binance SBE DepthSnapshotStreamEvent blockLength {block_length} < 18"
    );
    let event_time_ns = us_to_ns(cursor.read_i64()?)?;
    let book_update_id = cursor.read_i64()?;
    let price_exp = cursor.read_i8()?;
    let qty_exp = cursor.read_i8()?;
    cursor.pos = body_start + block_length;
    let bids = decode_levels_group16(cursor, price_exp, qty_exp)?;
    let asks = decode_levels_group16(cursor, price_exp, qty_exp)?;
    let symbol = cursor.read_var_string8()?;
    Ok(SbeStreamEvent::DepthSnapshot {
        symbol,
        event_time_ns,
        book_update_id,
        bids,
        asks,
    })
}

fn decode_depth_diff(
    cursor: &mut Cursor<'_>,
    body_start: usize,
    block_length: usize,
) -> Result<SbeStreamEvent> {
    ensure!(
        block_length >= 26,
        "Binance SBE DepthDiffStreamEvent blockLength {block_length} < 26"
    );
    let event_time_ns = us_to_ns(cursor.read_i64()?)?;
    let first_book_update_id = cursor.read_i64()?;
    let last_book_update_id = cursor.read_i64()?;
    let price_exp = cursor.read_i8()?;
    let qty_exp = cursor.read_i8()?;
    cursor.pos = body_start + block_length;
    let bids = decode_levels_group16(cursor, price_exp, qty_exp)?;
    let asks = decode_levels_group16(cursor, price_exp, qty_exp)?;
    let symbol = cursor.read_var_string8()?;
    Ok(SbeStreamEvent::DepthDiff {
        symbol,
        event_time_ns,
        first_book_update_id,
        last_book_update_id,
        bids,
        asks,
    })
}

fn decode_levels_group16(
    cursor: &mut Cursor<'_>,
    price_exp: i8,
    qty_exp: i8,
) -> Result<Vec<Level>> {
    // groupSize16Encoding: blockLength (u16), numInGroup (u16)
    let group_block_len = cursor.read_u16()? as usize;
    let num_in_group = cursor.read_u16()? as usize;
    ensure!(
        group_block_len >= 16,
        "Binance SBE level group blockLength {group_block_len} < 16"
    );
    ensure!(
        cursor.remaining() >= num_in_group.saturating_mul(group_block_len),
        "Binance SBE depth frame truncated in level group"
    );
    let mut levels = Vec::with_capacity(num_in_group);
    for _ in 0..num_in_group {
        let entry_start = cursor.pos;
        let price = scale_decimal(cursor.read_i64()?, price_exp);
        let size = scale_decimal(cursor.read_i64()?, qty_exp);
        cursor.pos = entry_start + group_block_len;
        levels.push(Level { price, size });
    }
    Ok(levels)
}

fn us_to_ns(us: i64) -> Result<i64> {
    us.checked_mul(1_000)
        .ok_or_else(|| anyhow::anyhow!("Binance SBE microsecond timestamp overflow: {us}"))
}

/// Convert an SBE `(mantissa, exponent)` decimal to `f64`.
fn scale_decimal(mantissa: i64, exponent: i8) -> f64 {
    const POW10: [f64; 13] = [
        1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
    ];
    let m = mantissa as f64;
    if exponent == 0 {
        m
    } else if exponent < 0 {
        let neg = exponent.unsigned_abs() as usize;
        if neg < POW10.len() {
            m / POW10[neg]
        } else {
            m * 10f64.powi(exponent as i32)
        }
    } else {
        let pos = exponent as usize;
        if pos < POW10.len() {
            m * POW10[pos]
        } else {
            m * 10f64.powi(exponent as i32)
        }
    }
}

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

    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(
            self.remaining() >= n,
            "unexpected EOF in Binance SBE frame at byte {} (needed {n})",
            self.pos
        );
        let slice = &self.bytes[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_i8(&mut self) -> Result<i8> {
        Ok(self.read_u8()? as i8)
    }

    fn read_u16(&mut self) -> Result<u16> {
        let b = self.read_bytes(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self) -> Result<u32> {
        let b = self.read_bytes(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i64(&mut self) -> Result<i64> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_var_string8(&mut self) -> Result<String> {
        let len = self.read_u8()? as usize;
        let slice = self.read_bytes(len)?;
        std::str::from_utf8(slice)
            .map(str::to_owned)
            .map_err(|err| anyhow::anyhow!("invalid UTF-8 in Binance SBE varString8: {err}"))
    }
}

#[cfg(test)]
pub(super) mod test_encode {
    use super::*;

    fn push_header(buf: &mut Vec<u8>, block_length: u16, template_id: u16) {
        buf.extend_from_slice(&block_length.to_le_bytes());
        buf.extend_from_slice(&template_id.to_le_bytes());
        buf.extend_from_slice(&SBE_SCHEMA_ID.to_le_bytes());
        buf.extend_from_slice(&0u16.to_le_bytes());
    }

    fn push_var_string8(buf: &mut Vec<u8>, s: &str) {
        buf.push(s.len() as u8);
        buf.extend_from_slice(s.as_bytes());
    }

    pub(in crate::binance) fn encode_best_bid_ask(
        event_time_us: i64,
        book_update_id: i64,
        price_exp: i8,
        qty_exp: i8,
        bid_px: i64,
        bid_qty: i64,
        ask_px: i64,
        ask_qty: i64,
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(&mut buf, 50, TEMPLATE_BEST_BID_ASK);
        buf.extend_from_slice(&event_time_us.to_le_bytes());
        buf.extend_from_slice(&book_update_id.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(qty_exp as u8);
        buf.extend_from_slice(&bid_px.to_le_bytes());
        buf.extend_from_slice(&bid_qty.to_le_bytes());
        buf.extend_from_slice(&ask_px.to_le_bytes());
        buf.extend_from_slice(&ask_qty.to_le_bytes());
        push_var_string8(&mut buf, symbol);
        buf
    }

    pub(in crate::binance) fn encode_depth_diff(
        event_time_us: i64,
        first_u: i64,
        last_u: i64,
        price_exp: i8,
        qty_exp: i8,
        bids: &[(i64, i64)],
        asks: &[(i64, i64)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(&mut buf, 26, TEMPLATE_DEPTH_DIFF);
        buf.extend_from_slice(&event_time_us.to_le_bytes());
        buf.extend_from_slice(&first_u.to_le_bytes());
        buf.extend_from_slice(&last_u.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(qty_exp as u8);
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(bids.len() as u16).to_le_bytes());
        for &(p, q) in bids {
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
        }
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(asks.len() as u16).to_le_bytes());
        for &(p, q) in asks {
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
        }
        push_var_string8(&mut buf, symbol);
        buf
    }

    pub(in crate::binance) fn encode_depth_snapshot(
        event_time_us: i64,
        book_update_id: i64,
        price_exp: i8,
        qty_exp: i8,
        bids: &[(i64, i64)],
        asks: &[(i64, i64)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(&mut buf, 18, TEMPLATE_DEPTH_SNAPSHOT);
        buf.extend_from_slice(&event_time_us.to_le_bytes());
        buf.extend_from_slice(&book_update_id.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(qty_exp as u8);
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(bids.len() as u16).to_le_bytes());
        for &(p, q) in bids {
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
        }
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(&(asks.len() as u16).to_le_bytes());
        for &(p, q) in asks {
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
        }
        push_var_string8(&mut buf, symbol);
        buf
    }

    pub(in crate::binance) fn encode_trades(
        event_time_us: i64,
        transact_time_us: i64,
        price_exp: i8,
        qty_exp: i8,
        trades: &[(i64, i64, i64, bool)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(&mut buf, 18, TEMPLATE_TRADES);
        buf.extend_from_slice(&event_time_us.to_le_bytes());
        buf.extend_from_slice(&transact_time_us.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(qty_exp as u8);
        buf.extend_from_slice(&25u16.to_le_bytes());
        buf.extend_from_slice(&(trades.len() as u32).to_le_bytes());
        for &(id, p, q, buyer_maker) in trades {
            buf.extend_from_slice(&id.to_le_bytes());
            buf.extend_from_slice(&p.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
            buf.push(u8::from(buyer_maker));
        }
        push_var_string8(&mut buf, symbol);
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode::*;
    use super::*;

    #[test]
    fn decodes_all_four_spot_sbe_stream_templates() {
        let bba = encode_best_bid_ask(
            1_700_000_000_123_456,
            9001,
            -2,
            -5,
            1_005_000,
            250_000,
            1_005_100,
            150_000,
            "BTCUSDT",
        );
        assert_eq!(
            decode_frame(&bba).unwrap(),
            SbeStreamEvent::BestBidAsk {
                symbol: "BTCUSDT".to_string(),
                event_time_ns: 1_700_000_000_123_456_000,
                book_update_id: 9001,
                bid_price: 10050.0,
                bid_qty: 2.5,
                ask_price: 10051.0,
                ask_qty: 1.5,
            }
        );

        let diff = encode_depth_diff(
            1_700_000_000_200_000,
            9002,
            9005,
            -2,
            -3,
            &[(1_005_000, 3_000), (1_004_900, 0)],
            &[(1_005_100, 4_500)],
            "BTCUSDT",
        );
        assert_eq!(
            decode_frame(&diff).unwrap(),
            SbeStreamEvent::DepthDiff {
                symbol: "BTCUSDT".to_string(),
                event_time_ns: 1_700_000_000_200_000_000,
                first_book_update_id: 9002,
                last_book_update_id: 9005,
                bids: vec![
                    Level {
                        price: 10050.0,
                        size: 3.0
                    },
                    Level {
                        price: 10049.0,
                        size: 0.0
                    },
                ],
                asks: vec![Level {
                    price: 10051.0,
                    size: 4.5
                }],
            }
        );

        let snap = encode_depth_snapshot(
            1_700_000_000_300_000,
            9010,
            -2,
            -2,
            &[(1_005_000, 100)],
            &[(1_005_100, 200)],
            "BTCUSDT",
        );
        assert_eq!(
            decode_frame(&snap).unwrap(),
            SbeStreamEvent::DepthSnapshot {
                symbol: "BTCUSDT".to_string(),
                event_time_ns: 1_700_000_000_300_000_000,
                book_update_id: 9010,
                bids: vec![Level {
                    price: 10050.0,
                    size: 1.0
                }],
                asks: vec![Level {
                    price: 10051.0,
                    size: 2.0
                }],
            }
        );

        let trades = encode_trades(
            1_700_000_000_400_000,
            1_700_000_000_399_500,
            -2,
            -4,
            &[(42, 1_005_100, 5_000, false), (43, 1_005_000, 2_500, true)],
            "BTCUSDT",
        );
        assert_eq!(
            decode_frame(&trades).unwrap(),
            SbeStreamEvent::Trades {
                symbol: "BTCUSDT".to_string(),
                event_time_ns: 1_700_000_000_400_000_000,
                transact_time_ns: 1_700_000_000_399_500_000,
                trades: vec![
                    SbeTrade {
                        id: 42,
                        price: 10051.0,
                        qty: 0.5,
                        is_buyer_maker: false,
                    },
                    SbeTrade {
                        id: 43,
                        price: 10050.0,
                        qty: 0.25,
                        is_buyer_maker: true,
                    },
                ],
            }
        );
    }

    #[test]
    fn rejects_truncated_or_unknown_schema_frames() {
        assert!(decode_frame(&[0, 1, 2]).is_err());
        let mut bad_schema = encode_best_bid_ask(1, 1, 0, 0, 1, 1, 2, 1, "BTCUSDT");
        bad_schema[4] = 99;
        assert!(decode_frame(&bad_schema).is_err());
        // Extreme i8::MIN (-128) exponent must not panic in debug builds.
        let extreme = encode_best_bid_ask(1, 1, i8::MIN, i8::MIN, 1, 1, 2, 1, "BTCUSDT");
        assert!(decode_frame(&extreme).is_ok());
    }
}
