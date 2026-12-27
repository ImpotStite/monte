//! Ordering of exchange trade arrays in native replay and the live consumer.
//! The recorder marks each new message. Older publishers and archives have
//! already ordered these venues' trades and must pass through unchanged.

use monte_engine::SourceExchange;
use serde::Deserialize;

pub(crate) const INLINE_BYTES: usize = 24;

/// Keep typical trade IDs and types inline. Longer exchange strings must
/// survive decoding intact, including non-numeric IDs used as tie breakers.
#[derive(Clone, Debug)]
pub(crate) enum TradeText {
    Inline { len: u8, bytes: [u8; INLINE_BYTES] },
    Heap(String),
}

impl TradeText {
    #[inline]
    pub(crate) fn from_str_inline(value: &str) -> Self {
        if value.len() > INLINE_BYTES {
            return Self::Heap(value.to_owned());
        }
        let mut bytes = [0; INLINE_BYTES];
        bytes[..value.len()].copy_from_slice(value.as_bytes());
        Self::Inline {
            len: value.len() as u8,
            bytes,
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, bytes } => std::str::from_utf8(&bytes[..usize::from(*len)])
                .expect("inline text was copied from a complete UTF-8 string"),
            Self::Heap(value) => value,
        }
    }

    pub(crate) fn matches(&self, expected: &str) -> bool {
        match self {
            Self::Inline { len, bytes } => &bytes[..usize::from(*len)] == expected.as_bytes(),
            Self::Heap(value) => value == expected,
        }
    }

    pub(crate) fn into_string(self) -> String {
        match self {
            Self::Inline { len, bytes } => String::from_utf8(bytes[..usize::from(len)].to_vec())
                .expect("inline text was copied from a complete UTF-8 string"),
            Self::Heap(value) => value,
        }
    }
}

impl<'de> Deserialize<'de> for TradeText {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TradeTextVisitor;
        impl serde::de::Visitor<'_> for TradeTextVisitor {
            type Value = TradeText;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a trade ID or type")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(TradeText::from_str_inline(value))
            }
        }
        deserializer.deserialize_str(TradeTextVisitor)
    }
}

pub(crate) fn uses_raw_batches(source: &SourceExchange) -> bool {
    matches!(
        source,
        SourceExchange::Bitget | SourceExchange::Cdc | SourceExchange::Extended
    )
}

/// Order a single marked message. Crypto.com may already be chronological.
/// Match its previous timestamp comparison, breaking ties by numeric ID
/// (or lexically when either ID isn't numeric).
pub(crate) fn order_batch<T>(
    source: &SourceExchange,
    trades: &mut [T],
    key: impl Fn(&T) -> (i64, Option<&TradeText>),
) {
    if trades.len() < 2 {
        return;
    }
    match source {
        SourceExchange::Bitget => trades.reverse(),
        SourceExchange::Cdc => {
            let (first_ts, first_id) = key(&trades[0]);
            let (last_ts, last_id) = key(&trades[trades.len() - 1]);
            let order = first_ts
                .cmp(&last_ts)
                .then_with(|| match (first_id, last_id) {
                    (Some(a), Some(b)) => {
                        match (a.as_str().parse::<u128>(), b.as_str().parse::<u128>()) {
                            (Ok(i), Ok(j)) => i.cmp(&j),
                            _ => a.as_str().cmp(b.as_str()),
                        }
                    }
                    _ => std::cmp::Ordering::Equal,
                });
            if order.is_gt() {
                trades.reverse();
            }
        }
        SourceExchange::Extended => {
            trades.sort_by_key(|trade| key(trade).1.and_then(|id| id.as_str().parse::<u64>().ok()));
        }
        _ => {}
    }
}
