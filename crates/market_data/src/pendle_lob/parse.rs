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
//!
//! `impliedApy` is the annual rate Pendle groups a level by. It is the same on
//! `PT` and `YT`, and cannot be recomputed exactly from the price, because
//! Pendle does not say at what time it priced the book.

use crate::recorder_common::WsStr;
use anyhow::{Context, Result, bail};
use monte_venues::pendle::definition::PendleTokenKind;
use monte_venues::pendle_lob::{SOCKET_IO_NAMESPACE, VENUE};
use num_rational::Ratio;
use num_traits::ToPrimitive;
use serde::Deserialize;
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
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

// Serde also accepts positional arrays for named structs. Require named
// fields on the wire so an array cannot masquerade as a book or a level.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(ObjectVisitor(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderBookPayload<'a> {
    #[serde(default, borrow, deserialize_with = "present_array")]
    long_yield_entries: Option<Vec<Object<OrderBookEntry<'a>>>>,
    #[serde(default, borrow, deserialize_with = "present_array")]
    short_yield_entries: Option<Vec<Object<OrderBookEntry<'a>>>>,
}

// Missing sides are allowed. A present side must be an array, even when empty.
fn present_array<'de, D, T>(deserializer: D) -> Result<Option<Vec<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Vec::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderBookEntry<'a> {
    #[serde(borrow)]
    pub(super) py_size: WsStr<'a>,
    #[serde(borrow)]
    pub(super) notional_size: WsStr<'a>,
    /// Only archived, so a level without it is still recorded.
    pub(super) implied_apy: Option<f64>,
    /// In the units of `py_size`. Optional in Pendle's API, and only archived.
    #[serde(default, borrow)]
    pub(super) incentive_qualified_py_size: Option<WsStr<'a>>,
}

/// One normalized book level, with what Pendle says about its orders.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct PendleLevel {
    pub(super) price: f64,
    pub(super) size: f64,
    /// As a fraction (`0.05` is 5% a year). `None` if Pendle sent none, or if
    /// levels with different rates share this price.
    pub(super) implied_apy: Option<f64>,
    /// The part of `size` that earns Pendle's maker rewards. `None` if Pendle
    /// did not say for all of it.
    pub(super) incentive_qualified_size: Option<f64>,
}

impl PendleLevel {
    /// Add another level at the same price.
    fn merge(&mut self, other: &Self) {
        self.size += other.size;
        if self.implied_apy != other.implied_apy {
            self.implied_apy = None;
        }
        self.incentive_qualified_size = self
            .incentive_qualified_size
            .zip(other.incentive_qualified_size)
            .map(|(ours, theirs)| ours + theirs);
    }
}

/// Normalized snapshot ready for archiving and live publishing.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum NormalizedBook {
    Valid {
        bids: Vec<PendleLevel>,
        asks: Vec<PendleLevel>,
    },
    /// The best PT bid is above the best PT ask.
    Crossed {
        bids: Vec<PendleLevel>,
        asks: Vec<PendleLevel>,
    },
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
    let after_type = rest.get(1..).context("non-ASCII Socket.IO packet type")?;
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
        let Object(payload): Object<OrderBookPayload<'a>> = serde_json::from_str(payload_json)
            .with_context(|| format!("bad {VENUE} order-book payload: {json}"))?;
        if payload.long_yield_entries.is_none() && payload.short_yield_entries.is_none() {
            bail!("{VENUE} order-book payload contains neither side");
        }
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
    // Check the PT book before projecting either side. Two different PT
    // prices may round to the same YT price, masking a cross.
    let mut bids = normalize_side(
        payload.short_yield_entries.as_deref().unwrap_or_default(),
        scale,
        true,
    )?;
    let mut asks = normalize_side(
        payload.long_yield_entries.as_deref().unwrap_or_default(),
        scale,
        false,
    )?;
    // Pendle never matches two makers, so their orders can rest crossed.
    let crossed = matches!(
        (bids.first(), asks.first()),
        (Some(bid), Some(ask)) if bid.price > ask.price
    );
    if token_kind == PendleTokenKind::Yt {
        std::mem::swap(&mut bids, &mut asks);
        for side in [&mut bids, &mut asks] {
            for level in side.iter_mut() {
                level.price = 1.0 - level.price;
            }
            // Complementing reverses price order, keeping equal buckets adjacent.
            side.dedup_by(|next, previous| {
                if next.price != previous.price {
                    return false;
                }
                previous.merge(next);
                true
            });
        }
    }
    Ok(if crossed {
        NormalizedBook::Crossed { bids, asks }
    } else {
        NormalizedBook::Valid { bids, asks }
    })
}

fn normalize_side(
    entries: &[Object<OrderBookEntry<'_>>],
    scale: f64,
    descending: bool,
) -> Result<Vec<PendleLevel>> {
    // Key by ordered f64 bit representation so identical prices aggregate
    // cleanly without duplicate levels. Every valid price is finite and in (0, 1),
    // so IEEE-754 u64 bit order equals numeric order.
    let mut by_price: BTreeMap<u64, PendleLevel> = BTreeMap::new();
    for Object(entry) in entries {
        let py_str = entry.py_size.0.as_ref().trim();
        let notional_str = entry.notional_size.0.as_ref().trim();
        let py_raw: u128 = py_str
            .parse()
            .with_context(|| format!("invalid {VENUE} pySize {py_str:?}"))?;
        let notional_raw: u128 = notional_str
            .parse()
            .with_context(|| format!("invalid {VENUE} notionalSize {notional_str:?}"))?;
        let qualified_raw = entry
            .incentive_qualified_py_size
            .as_ref()
            .map(|raw| {
                let raw = raw.trim();
                raw.parse::<u128>()
                    .with_context(|| format!("invalid {VENUE} incentiveQualifiedPySize {raw:?}"))
            })
            .transpose()?;
        if py_raw == 0 || notional_raw == 0 || notional_raw >= py_raw {
            continue;
        }
        let size = (py_raw as f64) / scale;
        // Integers already require `notional < py`, so the true price is in
        // `(0, 1)`. f64 can still round a near-par ratio up to 1 and drop the
        // level. Keep it at the last price below 1 so `1 - pt_price` stays
        // positive. At the other extreme, drop a pair together when its
        // YT price would round to 1.
        // Round the ratio once. Rounding each integer first can turn two
        // exact 99/100 prices at different sizes into a crossed book.
        let price = Ratio::new_raw(notional_raw, py_raw)
            .to_f64()
            .context("invalid Pendle limit price")?
            .min(1.0f64.next_down());
        if 1.0 - price == 1.0 {
            continue;
        }
        let level = PendleLevel {
            price,
            size,
            implied_apy: entry.implied_apy,
            incentive_qualified_size: qualified_raw.map(|raw| raw as f64 / scale),
        };
        by_price
            .entry(price.to_bits())
            .and_modify(|shown| shown.merge(&level))
            .or_insert(level);
    }

    Ok(if descending {
        by_price.into_values().rev().collect()
    } else {
        by_price.into_values().collect()
    })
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
        for kind in [PendleTokenKind::Pt, PendleTokenKind::Yt] {
            assert!(matches!(
                normalize_book(&locked, 6, kind).unwrap(),
                NormalizedBook::Valid { bids, asks } if bids[0].price == asks[0].price
            ));
        }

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
    fn keeps_the_implied_apy_of_each_level_on_both_books() {
        let apys = |frame: &str, kind| {
            let WireFrame::OrderBook(payload) = parse_wire_frame(frame).unwrap() else {
                panic!("expected OrderBook");
            };
            let (NormalizedBook::Valid { bids, asks } | NormalizedBook::Crossed { bids, asks }) =
                normalize_book(&payload, 18, kind).unwrap();
            [bids, asks].map(|side| side.iter().map(|l| l.implied_apy).collect::<Vec<_>>())
        };
        let long = vec![Some(0.0477), Some(0.04765)];
        let short = vec![Some(0.05149), Some(0.052)];
        assert_eq!(
            apys(SAMPLE_MONAD_SUSDE_FRAME, PendleTokenKind::Pt),
            [short.clone(), long.clone()]
        );
        assert_eq!(
            apys(SAMPLE_MONAD_SUSDE_FRAME, PendleTokenKind::Yt),
            [long, short]
        );

        // One price holds one rate, so two rates there leave none. A level
        // without a rate is still a level.
        let shared = concat!(
            "42/pendle-v2,[\"order-book\",{\"longYieldEntries\":[",
            "{\"impliedApy\":0.05,\"pySize\":\"100\",\"notionalSize\":\"97\"},",
            "{\"impliedApy\":0.05,\"pySize\":\"200\",\"notionalSize\":\"194\"},",
            "{\"impliedApy\":0.04,\"pySize\":\"100\",\"notionalSize\":\"98\"},",
            "{\"impliedApy\":0.03,\"pySize\":\"200\",\"notionalSize\":\"196\"},",
            "{\"pySize\":\"100\",\"notionalSize\":\"99\"}]}]"
        );
        let expected = vec![Some(0.05), None, None];
        assert_eq!(
            apys(shared, PendleTokenKind::Pt),
            [vec![], expected.clone()]
        );
        assert_eq!(apys(shared, PendleTokenKind::Yt), [expected, vec![]]);
    }

    #[test]
    fn keeps_the_size_that_earns_maker_rewards_on_both_books() {
        // The first level is real: Monad USDat at precision 0, in part eligible.
        let frame = concat!(
            "42/pendle-v2,[\"order-book\",{\"longYieldEntries\":[",
            "{\"impliedApy\":0.07,\"pySize\":\"402615847618\",\"notionalSize\":\"401699435268\",\"incentiveQualifiedPySize\":\"28172843340\"},",
            "{\"pySize\":\"1000000\",\"notionalSize\":\"998000\",\"incentiveQualifiedPySize\":\"0\"},",
            "{\"pySize\":\"1000000\",\"notionalSize\":\"999000\",\"incentiveQualifiedPySize\":\"1000000\"},",
            "{\"pySize\":\"2000000\",\"notionalSize\":\"1998000\",\"incentiveQualifiedPySize\":\"500000\"},",
            "{\"pySize\":\"1000000\",\"notionalSize\":\"999500\",\"incentiveQualifiedPySize\":\"1000000\"},",
            "{\"pySize\":\"2000000\",\"notionalSize\":\"1999000\"}]}]"
        );
        let WireFrame::OrderBook(payload) = parse_wire_frame(frame).unwrap() else {
            panic!("expected OrderBook");
        };
        // Entries sharing a price add up, unless Pendle left one out.
        let expected = [Some(28_172.84334), Some(0.0), Some(1.5), None];
        for kind in [PendleTokenKind::Pt, PendleTokenKind::Yt] {
            let NormalizedBook::Valid { bids, asks } = normalize_book(&payload, 6, kind).unwrap()
            else {
                panic!("expected a valid book");
            };
            let side = if kind == PendleTokenKind::Pt {
                asks
            } else {
                bids
            };
            let qualified: Vec<_> = side.iter().map(|l| l.incentive_qualified_size).collect();
            assert_eq!(qualified, expected);
        }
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
