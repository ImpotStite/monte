//! Allocation-lean Engine.IO v4 / Socket.IO v4 wire parsing and PT/YT book
//! normalization for Pendle's Limit Order Book (`PENDLELOB`).
//!
//! Pendle's Socket.IO server (`/pendle-v2` namespace) pushes full limit-order
//! depth snapshots (`includeAmm = false`) every few seconds as:
//! `42/pendle-v2,["order-book",{"longYieldEntries":[...],"shortYieldEntries":[...]}]`.
//!
//! Each entry quotes `pySize` (raw `10^pt_decimals` PT/YT units) and
//! `notionalSize` (raw `10^pt_decimals` `accountingAsset` units). Dividing
//! `notionalSize / pySize` yields the exact PT price in `accountingAsset` in
//! `(0, 1)`, and `1 - pt_price` yields the paired YT price:
//! - On `PT`: `shortYieldEntries` are Bids (descending price), `longYieldEntries` are Asks (ascending price).
//! - On `YT`: `longYieldEntries` are Bids (descending price), `shortYieldEntries` are Asks (ascending price).

use crate::level_events::Level;
use crate::recorder_common::WsStr;
use anyhow::{Context, Result, bail};
use monte_venues::pendle::definition::PendleTokenKind;
use monte_venues::pendle_lob::{SOCKET_IO_NAMESPACE, VENUE};
use serde::Deserialize;
use std::collections::BTreeMap;

/// Parsed Engine.IO v4 / Socket.IO v4 frame from Pendle's WebSocket.
pub(super) enum WireFrame<'a> {
    /// Engine.IO open packet (`0{...}`).
    Open {
        ping_interval_ms: u64,
        ping_timeout_ms: u64,
    },
    /// Engine.IO close packet (`1`).
    Close,
    /// Engine.IO server ping (`2`); client must reply `"3"`.
    Ping,
    /// Engine.IO pong (`3`) or noop (`6`) or benign control frame.
    Ignored,
    /// Socket.IO namespace connect confirmation (`40/pendle-v2,{...}`).
    NamespaceConnected,
    /// Socket.IO namespace disconnect (`41/pendle-v2...`).
    NamespaceDisconnected,
    /// Socket.IO namespace connect error (`44/pendle-v2...`).
    NamespaceError(&'a str),
    /// Socket.IO `"order-book"` snapshot event (`42/pendle-v2,["order-book",{...}]`).
    OrderBook(OrderBookPayload<'a>),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EngineIoOpen {
    ping_interval: u64,
    ping_timeout: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderBookPayload<'a> {
    #[serde(default, borrow)]
    pub(super) long_yield_entries: Vec<OrderBookEntry<'a>>,
    #[serde(default, borrow)]
    pub(super) short_yield_entries: Vec<OrderBookEntry<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderBookEntry<'a> {
    #[serde(borrow)]
    pub(super) py_size: WsStr<'a>,
    #[serde(borrow)]
    pub(super) notional_size: WsStr<'a>,
}

/// Normalized snapshot ready for archiving and live publishing.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum NormalizedBook {
    Valid { bids: Vec<Level>, asks: Vec<Level> },
    Crossed { best_bid: f64, best_ask: f64 },
}

/// Parse one Engine.IO v4 / Socket.IO v4 text frame without building a
/// `serde_json::Value` DOM tree on the hot path.
pub(super) fn parse_wire_frame(text: &str) -> Result<WireFrame<'_>> {
    let Some(first) = text.as_bytes().first().copied() else {
        return Ok(WireFrame::Ignored);
    };
    match first {
        b'0' => {
            let open: EngineIoOpen = serde_json::from_str(&text[1..])
                .with_context(|| format!("bad {VENUE} Engine.IO open frame: {text}"))?;
            Ok(WireFrame::Open {
                ping_interval_ms: open.ping_interval,
                ping_timeout_ms: open.ping_timeout,
            })
        }
        b'1' => Ok(WireFrame::Close),
        b'2' => Ok(WireFrame::Ping),
        b'3' | b'6' => Ok(WireFrame::Ignored),
        b'4' => parse_socket_io_frame(&text[1..]),
        _ => Ok(WireFrame::Ignored),
    }
}

fn parse_socket_io_frame(rest: &str) -> Result<WireFrame<'_>> {
    let Some(sio_type) = rest.as_bytes().first().copied() else {
        return Ok(WireFrame::Ignored);
    };
    let after_type = &rest[1..];
    match sio_type {
        b'0' => {
            if after_type.starts_with(SOCKET_IO_NAMESPACE) {
                Ok(WireFrame::NamespaceConnected)
            } else {
                Ok(WireFrame::Ignored)
            }
        }
        b'1' => {
            if after_type.is_empty() || after_type.starts_with(SOCKET_IO_NAMESPACE) {
                Ok(WireFrame::NamespaceDisconnected)
            } else {
                Ok(WireFrame::Ignored)
            }
        }
        b'4' => Ok(WireFrame::NamespaceError(after_type)),
        b'2' => {
            // Strip `/pendle-v2,` namespace prefix (and any optional numeric ack id).
            let Some(after_ns) = after_type.strip_prefix(SOCKET_IO_NAMESPACE) else {
                return Ok(WireFrame::Ignored);
            };
            let Some(after_comma) = after_ns.strip_prefix(',') else {
                bail!("bad {VENUE} Socket.IO event frame missing comma: 4{rest}");
            };
            let json_start = after_comma
                .find('[')
                .ok_or_else(|| anyhow::anyhow!("bad {VENUE} Socket.IO event payload: 4{rest}"))?;
            let json = &after_comma[json_start..];
            parse_socket_io_event(json)
        }
        _ => Ok(WireFrame::Ignored),
    }
}

fn parse_socket_io_event<'a>(json: &'a str) -> Result<WireFrame<'a>> {
    // Fast single-pass check: `["order-book",{...}]` without allocating an intermediate Value.
    let trimmed = json.trim_start();
    let Some(after_bracket) = trimmed.strip_prefix('[') else {
        bail!("bad {VENUE} Socket.IO event array: {json}");
    };
    let after_bracket = after_bracket.trim_start();
    if let Some(after_name) = after_bracket.strip_prefix("\"order-book\"") {
        let after_name = after_name.trim_start();
        let Some(after_comma) = after_name.strip_prefix(',') else {
            bail!("bad {VENUE} order-book event missing payload: {json}");
        };
        let payload_and_close = after_comma.trim_end();
        let Some(payload_json) = payload_and_close.strip_suffix(']') else {
            bail!("bad {VENUE} order-book event missing closing bracket: {json}");
        };
        let payload: OrderBookPayload<'a> = serde_json::from_str(payload_json)
            .with_context(|| format!("bad {VENUE} order-book payload: {json}"))?;
        return Ok(WireFrame::OrderBook(payload));
    }
    Ok(WireFrame::Ignored)
}

/// Convert a Pendle Socket.IO order-book snapshot into canonical `PT` or `YT`
/// levels (strictly sorted bids descending and asks ascending, with duplicate
/// price buckets summed).
pub(super) fn normalize_book(
    payload: &OrderBookPayload<'_>,
    pt_decimals: u8,
    token_kind: PendleTokenKind,
) -> Result<NormalizedBook> {
    let scale = 10_f64.powi(i32::from(pt_decimals));
    let (raw_bids, raw_asks, is_yt) = match token_kind {
        PendleTokenKind::Pt => (
            &payload.short_yield_entries,
            &payload.long_yield_entries,
            false,
        ),
        PendleTokenKind::Yt => (
            &payload.long_yield_entries,
            &payload.short_yield_entries,
            true,
        ),
    };
    let bids = normalize_side(raw_bids, scale, is_yt, true)?;
    let asks = normalize_side(raw_asks, scale, is_yt, false)?;
    // `Feed::is_crossed` is strict (`best bid > best ask`). A locked book
    // (`best_bid == best_ask`) is a real resting state and stays publishable.
    if let (Some(best_bid), Some(best_ask)) = (bids.first(), asks.first())
        && best_bid.price > best_ask.price
    {
        return Ok(NormalizedBook::Crossed {
            best_bid: best_bid.price,
            best_ask: best_ask.price,
        });
    }
    Ok(NormalizedBook::Valid { bids, asks })
}

fn normalize_side(
    entries: &[OrderBookEntry<'_>],
    scale: f64,
    is_yt: bool,
    descending: bool,
) -> Result<Vec<Level>> {
    // Key by ordered f64 bit representation so identical prices aggregate
    // cleanly without duplicate levels. Every valid price is finite and in (0, 1),
    // so IEEE-754 u64 bit order equals numeric order.
    let mut by_price: BTreeMap<u64, f64> = BTreeMap::new();
    for entry in entries {
        let py_str = entry.py_size.0.as_ref().trim();
        let notional_str = entry.notional_size.0.as_ref().trim();
        let py_raw: u128 = py_str
            .parse()
            .with_context(|| format!("invalid {VENUE} pySize {py_str:?}"))?;
        let notional_raw: u128 = notional_str
            .parse()
            .with_context(|| format!("invalid {VENUE} notionalSize {notional_str:?}"))?;
        if py_raw == 0 || notional_raw == 0 || notional_raw >= py_raw {
            continue;
        }
        let size = (py_raw as f64) / scale;
        // Integers already require `notional < py`, so the true price is in
        // `(0, 1)`. f64 can still round a near-par ratio up to 1 and drop the
        // level. Keep it at the last price below 1 so `1 - pt_price` stays
        // positive and the paired book still sums to 1. A ratio that rounds
        // to 0 is skipped on both sides (`PT` at 0, `YT` at 1), which keeps
        // that pair absent together.
        let mut pt_price = (notional_raw as f64) / (py_raw as f64);
        if !pt_price.is_finite() || pt_price >= 1.0 {
            pt_price = 1.0f64.next_down();
        }
        let price = if is_yt { 1.0 - pt_price } else { pt_price };
        if !size.is_finite() || size <= 0.0 || !price.is_finite() || price <= 0.0 || price >= 1.0 {
            continue;
        }
        *by_price.entry(price.to_bits()).or_insert(0.0) += size;
    }

    let mut out = Vec::with_capacity(by_price.len());
    if descending {
        for (bits, size) in by_price.into_iter().rev() {
            out.push(Level {
                price: f64::from_bits(bits),
                size,
            });
        }
    } else {
        for (bits, size) in by_price {
            out.push(Level {
                price: f64::from_bits(bits),
                size,
            });
        }
    }
    Ok(out)
}

/// Build the Engine.IO / Socket.IO namespace connect packet (`/pendle-v2`).
pub(super) fn namespace_connect_packet() -> String {
    format!("40{SOCKET_IO_NAMESPACE},")
}

/// Build the Socket.IO subscribe packet for one market room.
pub(super) fn subscribe_packet(room: &str) -> String {
    format!("42{SOCKET_IO_NAMESPACE},[\"subscribe\",\"{room}\"]")
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_MONAD_SUSDE_FRAME: &str = concat!(
        "42/pendle-v2,[\"order-book\",{",
        "\"longYieldEntries\":[",
        "{\"impliedApy\":0.0477,\"pySize\":\"1456517223047010558698725\",\"notionalSize\":\"1448618664617748231694101\",\"incentiveQualifiedPySize\":\"1456517223047010558698725\"},",
        "{\"impliedApy\":0.04765,\"pySize\":\"184641172216517523197836\",\"notionalSize\":\"183640757660965565076994\",\"incentiveQualifiedPySize\":\"184641172216517523197836\"}",
        "],",
        "\"shortYieldEntries\":[",
        "{\"impliedApy\":0.05149,\"pySize\":\"1713086193170461909080165\",\"notionalSize\":\"1703078001140680092114863\",\"incentiveQualifiedPySize\":\"1713086193170461909080165\"},",
        "{\"impliedApy\":0.052,\"pySize\":\"253686733079023228189270\",\"notionalSize\":\"252190372823779383864058\",\"incentiveQualifiedPySize\":\"253686733079023228189270\"}",
        "]}]"
    );

    #[test]
    fn parses_engine_io_and_socket_io_control_frames() {
        let open = parse_wire_frame(
            r#"0{"sid":"abc","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":16384}"#,
        )
        .unwrap();
        assert!(matches!(
            open,
            WireFrame::Open {
                ping_interval_ms: 25_000,
                ping_timeout_ms: 20_000
            }
        ));
        assert!(matches!(parse_wire_frame("1").unwrap(), WireFrame::Close));
        assert!(matches!(parse_wire_frame("2").unwrap(), WireFrame::Ping));
        assert!(matches!(parse_wire_frame("3").unwrap(), WireFrame::Ignored));
        assert!(matches!(
            parse_wire_frame(r#"40/pendle-v2,{"sid":"xyz"}"#).unwrap(),
            WireFrame::NamespaceConnected
        ));
        assert!(matches!(
            parse_wire_frame("41/pendle-v2").unwrap(),
            WireFrame::NamespaceDisconnected
        ));
        assert!(matches!(
            parse_wire_frame(r#"44/pendle-v2,{"message":"unauthorized"}"#).unwrap(),
            WireFrame::NamespaceError(_)
        ));
        assert_eq!(namespace_connect_packet(), "40/pendle-v2,");
        assert_eq!(
            subscribe_packet("market:143-0xabc:order-book:precision-3"),
            r#"42/pendle-v2,["subscribe","market:143-0xabc:order-book:precision-3"]"#
        );
    }

    #[test]
    fn normalizes_pt_and_yt_books_with_exact_duality_and_ordering() {
        let WireFrame::OrderBook(payload) = parse_wire_frame(SAMPLE_MONAD_SUSDE_FRAME).unwrap()
        else {
            panic!("expected OrderBook frame");
        };
        let NormalizedBook::Valid {
            bids: pt_bids,
            asks: pt_asks,
        } = normalize_book(&payload, 18, PendleTokenKind::Pt).unwrap()
        else {
            panic!("expected valid PT book");
        };
        let NormalizedBook::Valid {
            bids: yt_bids,
            asks: yt_asks,
        } = normalize_book(&payload, 18, PendleTokenKind::Yt).unwrap()
        else {
            panic!("expected valid YT book");
        };

        assert_eq!(pt_bids.len(), 2);
        assert_eq!(pt_asks.len(), 2);
        assert!(pt_bids[0].price > pt_bids[1].price);
        assert!(pt_asks[0].price < pt_asks[1].price);
        assert!(pt_bids[0].price < pt_asks[0].price);
        assert!((pt_bids[0].price - 0.99415837).abs() < 1e-6);
        assert!((pt_asks[0].price - 0.99457735).abs() < 1e-6);

        assert_eq!(yt_bids.len(), 2);
        assert_eq!(yt_asks.len(), 2);
        assert!(yt_bids[0].price > yt_bids[1].price);
        assert!(yt_asks[0].price < yt_asks[1].price);
        assert!(yt_bids[0].price < yt_asks[0].price);

        // Exact PT/YT duality at every level.
        for (pt_ask, yt_bid) in pt_asks.iter().zip(yt_bids.iter()) {
            assert_eq!(yt_bid.price, 1.0 - pt_ask.price);
            assert_eq!(yt_bid.size, pt_ask.size);
        }
        for (pt_bid, yt_ask) in pt_bids.iter().zip(yt_asks.iter()) {
            assert_eq!(yt_ask.price, 1.0 - pt_bid.price);
            assert_eq!(yt_ask.size, pt_bid.size);
        }
    }

    #[test]
    fn sums_duplicate_price_levels_preserves_one_sided_and_detects_crossed_books() {
        let dup_frame = concat!(
            "42/pendle-v2,[\"order-book\",{",
            "\"longYieldEntries\":[",
            "{\"pySize\":\"1000000\",\"notionalSize\":\"990000\"},",
            "{\"pySize\":\"2000000\",\"notionalSize\":\"1980000\"}",
            "],",
            "\"shortYieldEntries\":[]}]"
        );
        let WireFrame::OrderBook(payload) = parse_wire_frame(dup_frame).unwrap() else {
            panic!("expected OrderBook");
        };
        let NormalizedBook::Valid { bids, asks } =
            normalize_book(&payload, 6, PendleTokenKind::Pt).unwrap()
        else {
            panic!("expected valid one-sided book");
        };
        assert!(bids.is_empty());
        assert_eq!(asks.len(), 1);
        assert!((asks[0].price - 0.99).abs() < 1e-12);
        assert!((asks[0].size - 3.0).abs() < 1e-12);

        // Crossed book: shortYield PT price (0.995) > longYield PT price (0.990).
        // A locked book (equal prices) stays valid, matching `Feed::is_crossed`.
        let crossed_frame = concat!(
            "42/pendle-v2,[\"order-book\",{",
            "\"longYieldEntries\":[{\"pySize\":\"1000000\",\"notionalSize\":\"990000\"}],",
            "\"shortYieldEntries\":[{\"pySize\":\"1000000\",\"notionalSize\":\"995000\"}]}]"
        );
        let WireFrame::OrderBook(crossed) = parse_wire_frame(crossed_frame).unwrap() else {
            panic!("expected OrderBook");
        };
        assert!(matches!(
            normalize_book(&crossed, 6, PendleTokenKind::Pt).unwrap(),
            NormalizedBook::Crossed { .. }
        ));
        assert!(matches!(
            normalize_book(&crossed, 6, PendleTokenKind::Yt).unwrap(),
            NormalizedBook::Crossed { .. }
        ));

        let locked_frame = concat!(
            "42/pendle-v2,[\"order-book\",{",
            "\"longYieldEntries\":[{\"pySize\":\"1000000\",\"notionalSize\":\"990000\"}],",
            "\"shortYieldEntries\":[{\"pySize\":\"1000000\",\"notionalSize\":\"990000\"}]}]"
        );
        let WireFrame::OrderBook(locked) = parse_wire_frame(locked_frame).unwrap() else {
            panic!("expected OrderBook");
        };
        assert!(
            matches!(
                normalize_book(&locked, 6, PendleTokenKind::Pt).unwrap(),
                NormalizedBook::Valid { .. }
            ),
            "a locked book is published; only best_bid > best_ask unseeds"
        );

        // 2^80 is exactly representable. 2^80 - 1 rounds to the same f64, so
        // the ratio is 1.0 even though notional < py. The level must stay, at
        // the last price below 1, and the YT price must be its complement.
        let near_par = concat!(
            "42/pendle-v2,[\"order-book\",{",
            "\"longYieldEntries\":[{\"pySize\":\"1208925819614629174706176\",\"notionalSize\":\"1208925819614629174706175\"}],",
            "\"shortYieldEntries\":[]}]"
        );
        let WireFrame::OrderBook(near_par) = parse_wire_frame(near_par).unwrap() else {
            panic!("expected OrderBook");
        };
        let NormalizedBook::Valid { bids, asks } =
            normalize_book(&near_par, 18, PendleTokenKind::Pt).unwrap()
        else {
            panic!("near-par PT level must not be dropped");
        };
        assert!(bids.is_empty());
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].price, 1.0f64.next_down());
        let NormalizedBook::Valid {
            bids: yt_bids,
            asks: yt_asks,
        } = normalize_book(&near_par, 18, PendleTokenKind::Yt).unwrap()
        else {
            panic!("near-par YT level must not be dropped");
        };
        assert!(yt_asks.is_empty());
        assert_eq!(yt_bids.len(), 1);
        assert_eq!(yt_bids[0].price, 1.0 - asks[0].price);
        assert_eq!(yt_bids[0].size, asks[0].size);

        // Near-maturity rounding (`notionalSize == pySize`) and zero size are skipped safely.
        let edge_frame = concat!(
            "42/pendle-v2,[\"order-book\",{",
            "\"longYieldEntries\":[",
            "{\"pySize\":\"1000000\",\"notionalSize\":\"1000000\"},",
            "{\"pySize\":\"0\",\"notionalSize\":\"0\"},",
            "{\"pySize\":\"5000000\",\"notionalSize\":\"4990000\"}",
            "],\"shortYieldEntries\":[]}]"
        );
        let WireFrame::OrderBook(edge) = parse_wire_frame(edge_frame).unwrap() else {
            panic!("expected OrderBook");
        };
        let NormalizedBook::Valid { bids, asks } =
            normalize_book(&edge, 6, PendleTokenKind::Pt).unwrap()
        else {
            panic!("expected valid book");
        };
        assert!(bids.is_empty());
        assert_eq!(asks.len(), 1);
        assert!((asks[0].size - 5.0).abs() < 1e-12);
    }

    #[test]
    fn rejects_malformed_numeric_fields() {
        let bad = r#"42/pendle-v2,["order-book",{"longYieldEntries":[{"pySize":"notanumber","notionalSize":"100"}],"shortYieldEntries":[]}]"#;
        let WireFrame::OrderBook(payload) = parse_wire_frame(bad).unwrap() else {
            panic!("expected OrderBook");
        };
        assert!(normalize_book(&payload, 18, PendleTokenKind::Pt).is_err());
    }
}
