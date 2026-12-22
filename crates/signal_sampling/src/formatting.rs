use monte_config::{SignalConfig, SignalSamplingConfig};
use monte_core::{SignalId, Timestamp};
use monte_signals::{SignalSnapshot, SignalValue};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::fmt::Write as _;

pub(crate) fn signal_column(signal: &SignalConfig) -> String {
    if signal.signal_type.as_deref() == Some("BookField") {
        let side = signal.params.get("side").and_then(JsonValue::as_str);
        let field = signal.params.get("field").and_then(JsonValue::as_str);
        let level = signal.params.get("level").and_then(JsonValue::as_u64);
        if let (Some(side), Some(field), Some(level)) = (side, field, level) {
            return format!("best_{side}_{field}_{level}");
        }
    }
    if signal.signal_type.as_deref() == Some("BlockchainAttr") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "BlockNumber" => "block_number".to_owned(),
                "TransactionIndex" => "transaction_index".to_owned(),
                "LogIndex" => "log_index".to_owned(),
                "TransactionHash" => "transaction_hash".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }
    if signal.signal_type.as_deref() == Some("TradeAttrImpulse") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "side" => "trade_side".to_owned(),
                "price" => "trade_price".to_owned(),
                "quantity" => "trade_quantity".to_owned(),
                "signed_quantity" => "trade_signed_quantity".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }
    if signal.signal_type.as_deref() == Some("TradePacketAccumulatorImpulse") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "count" => "trade_packet_count".to_owned(),
                "quantity" => "trade_packet_quantity".to_owned(),
                "signed_quantity" => "trade_packet_signed_quantity".to_owned(),
                "average_price" => "trade_packet_average_price".to_owned(),
                "notional" => "trade_packet_notional".to_owned(),
                "buy_notional" => "trade_packet_buy_notional".to_owned(),
                "sell_notional" => "trade_packet_sell_notional".to_owned(),
                "min_price" => "trade_packet_min_price".to_owned(),
                "max_price" => "trade_packet_max_price".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }

    signal
        .id
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "signal".to_owned())
}

pub(crate) fn signal_labels_from_config(
    config: &SignalSamplingConfig,
) -> BTreeMap<SignalId, String> {
    config
        .signals
        .iter()
        .filter_map(|signal| {
            signal
                .id
                .as_ref()
                .map(|id| (id.clone(), trace_signal_label(signal)))
        })
        .collect()
}

fn trace_signal_label(signal: &SignalConfig) -> String {
    let signal_type = signal.signal_type.as_deref().unwrap_or("Signal");
    let instrument = signal
        .params
        .get("instrument")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    match signal_type {
        "PriceForSize" => {
            let target_qty = signal
                .params
                .get("target_qty")
                .map(json_label_value)
                .unwrap_or_else(|| "?".to_owned());
            let metric = signal
                .params
                .get("metric")
                .and_then(JsonValue::as_str)
                .unwrap_or("mean");
            format!("PriceForSize({instrument}, target_qty={target_qty}, metric={metric})")
        }
        "PriceForNotional" => {
            let target_notional = signal
                .params
                .get("target_notional")
                .map(json_label_value)
                .unwrap_or_else(|| "?".to_owned());
            let metric = signal
                .params
                .get("metric")
                .and_then(JsonValue::as_str)
                .unwrap_or("mean");
            format!(
                "PriceForNotional({instrument}, target_notional={target_notional}, metric={metric})"
            )
        }
        "Midpoint" if !instrument.is_empty() => format!("Midpoint({instrument})"),
        _ => signal_column(signal),
    }
}

fn json_label_value(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null => "null".to_owned(),
        JsonValue::Array(_) | JsonValue::Object(_) => value.to_string(),
    }
}
pub(crate) fn timestamp_iso(timestamp_ns: Timestamp) -> String {
    let seconds = (timestamp_ns / 1_000_000_000) as i64;
    let nanos = (timestamp_ns % 1_000_000_000) as u32;
    DateTime::<Utc>::from_timestamp(seconds, nanos)
        .map(|timestamp| timestamp.to_rfc3339_opts(SecondsFormat::Nanos, true))
        .unwrap_or_else(|| timestamp_ns.to_string())
}

/// Formats a sampled value for the output CSV.
///
/// Numbers keep 15 significant digits, then drop trailing zeros. A fixed
/// number of decimal places would round prices of low-priced assets to a
/// coarse relative step (six places is about 1 bp at 0.01). Fifteen digits is
/// as many as an `f64` reliably holds, so it keeps the value while dropping
/// last-bit arithmetic noise: an average of trades at 1582.26 is written as
/// `1582.26`, not `1582.2599999999998`.
pub(crate) fn format_signal_value(value: &SignalValue) -> String {
    let mut out = String::new();
    write_signal_value(&mut out, value);
    out
}

/// Appends [`format_signal_value`]'s text for `value` to `out`.
pub(crate) fn write_signal_value(out: &mut String, value: &SignalValue) {
    match value {
        SignalValue::Number(value) => write_number(out, *value),
        SignalValue::Integer(value) => {
            write!(out, "{value}").expect("write to String");
        }
        SignalValue::Text(value) => out.push_str(value),
    }
}

/// Appends the RFC 4180 CSV cell text for `value` to `out`.
pub(crate) fn write_csv_signal_value(out: &mut String, value: &SignalValue) {
    match value {
        SignalValue::Number(value) => write_number(out, *value),
        SignalValue::Integer(value) => {
            write!(out, "{value}").expect("write to String");
        }
        SignalValue::Text(value) => {
            let mut buf = Vec::with_capacity(value.len());
            monte_post_trade::write_csv_field(&mut buf, value).expect("write to Vec");
            out.push_str(std::str::from_utf8(&buf).expect("CSV field is valid UTF-8"));
        }
    }
}

const SIGNIFICANT_DIGITS: usize = 15;

/// Writes `value` rounded to [`SIGNIFICANT_DIGITS`], as the shortest plain
/// decimal of the rounded `f64`, the text [`write_number_reparsed`] gives.
///
/// Distinct decimals of at most 15 significant digits never map to the same
/// normal `f64` (`f64::DIGITS` is 15), so that text is just the value's 15
/// correctly rounded significant digits with trailing zeros dropped. Those
/// digits come from the shortest round-trip digits, which `ryu` finds
/// cheaply:
///
/// - With 15 or fewer, they are the 15-digit rounding: it is the one decimal
///   of that length that reads back as `value`.
/// - With 16 or 17, they are the closest decimal of that length to `value`,
///   within half a unit in their last place. Unless the dropped digits are
///   exactly a half (a `5` after trailing zeros are dropped), `value` is on
///   the same side of the rounding midpoint as they are, so rounding them
///   rounds `value`.
///
/// The rest take [`write_number_exact`]: dropped digits of exactly a half,
/// and powers of two, whose rounding interval is lopsided so the shortest
/// digits need not be the closest. Subnormals hold fewer digits, and
/// rounding near `f64::MAX` can overflow, so those are reparsed.
fn write_number(out: &mut String, value: f64) {
    let magnitude = value.abs();
    if magnitude == 0.0 {
        out.push_str(if value.is_sign_negative() { "-0" } else { "0" });
        return;
    }
    if !(f64::MIN_POSITIVE..=1e300).contains(&magnitude) {
        write_number_reparsed(out, value);
        return;
    }
    const MANTISSA_BITS: u64 = (1 << 52) - 1;
    if value.to_bits() & MANTISSA_BITS == 0 {
        write_number_exact(out, value);
        return;
    }
    let mut buffer = ryu::Buffer::new();
    let shortest = buffer.format_finite(value);
    let mut digits = [0u8; 17];
    let (negative, len, mut exponent) = significant_digits(shortest, &mut digits);
    let mut digits = &mut digits[..len];
    if digits.len() > SIGNIFICANT_DIGITS {
        let dropped = &digits[SIGNIFICANT_DIGITS..];
        if dropped == b"5" {
            write_number_exact(out, value);
            return;
        }
        let round_up = dropped[0] >= b'5';
        digits = &mut digits[..SIGNIFICANT_DIGITS];
        if round_up && increment(digits) {
            // 999...9 rounded up to 1000...0.
            digits[0] = b'1';
            digits = &mut digits[..1];
            exponent += 1;
        }
        let kept = digits
            .iter()
            .rposition(|digit| *digit != b'0')
            .map_or(1, |i| i + 1);
        digits = &mut digits[..kept];
    }
    write_plain_decimal(out, negative, digits, exponent);
}

/// Reads `ryu`'s text for a nonzero finite number (`123.45`, `0.0001`,
/// `1.5e-7`, `1e16`) into its significant digits, without leading or
/// trailing zeros. Returns the sign, the digit count, and the power of ten
/// of the first digit.
fn significant_digits(text: &str, digits: &mut [u8; 17]) -> (bool, usize, i32) {
    // One pass over the bytes: this runs for every sampled number, and
    // searching the short text for `.` and `e` separately cost as much as
    // ryu itself.
    let bytes = text.as_bytes();
    let negative = bytes.first() == Some(&b'-');
    let mut len = 0;
    // Mantissa digits before the decimal point, and zeros before the first
    // nonzero digit.
    let mut integer_len = 0i32;
    let mut leading = 0i32;
    let mut in_fraction = false;
    let mut exponent = 0i32;
    let mut index = usize::from(negative);
    while index < bytes.len() {
        let byte = bytes[index];
        index += 1;
        match byte {
            b'.' => in_fraction = true,
            b'e' => {
                let exponent_text = &text[index..];
                exponent = exponent_text.parse().expect("ryu exponent is an integer");
                break;
            }
            _ => {
                debug_assert!(byte.is_ascii_digit());
                if !in_fraction {
                    integer_len += 1;
                }
                if len == 0 && byte == b'0' {
                    leading += 1;
                } else {
                    digits[len] = byte;
                    len += 1;
                }
            }
        }
    }
    while len > 1 && digits[len - 1] == b'0' {
        len -= 1;
    }
    debug_assert!(len > 0, "nonzero value has a nonzero digit");
    (negative, len, exponent + integer_len - 1 - leading)
}

/// Adds one in the last place of ASCII `digits`, returning whether it
/// carried out of the first.
fn increment(digits: &mut [u8]) -> bool {
    for digit in digits.iter_mut().rev() {
        if *digit == b'9' {
            *digit = b'0';
        } else {
            *digit += 1;
            return false;
        }
    }
    true
}

/// [`write_number`] from one correctly rounded scientific format, written to
/// a stack buffer: right for every normal `f64`, but slower than `ryu`.
fn write_number_exact(out: &mut String, value: f64) {
    let mut scientific = StackBuffer::new();
    write!(
        scientific,
        "{value:.precision$e}",
        precision = SIGNIFICANT_DIGITS - 1
    )
    .expect("15 significant digits fit the buffer");
    let text = scientific.as_str();
    let (mantissa, exponent) = text
        .split_once('e')
        .expect("scientific format has an exponent");
    let exponent: i32 = exponent.parse().expect("scientific exponent is an integer");
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(mantissa) => (true, mantissa),
        None => (false, mantissa),
    };
    let mut digits = [0u8; SIGNIFICANT_DIGITS];
    let mut count = 0;
    for byte in mantissa.bytes().filter(u8::is_ascii_digit) {
        digits[count] = byte;
        count += 1;
    }
    debug_assert_eq!(count, SIGNIFICANT_DIGITS);
    while count > 1 && digits[count - 1] == b'0' {
        count -= 1;
    }
    write_plain_decimal(out, negative, &digits[..count], exponent);
}

/// Writes significant `digits`, the first in the 10^`exponent` place, as a
/// plain decimal, as `f64`'s `Display` does.
fn write_plain_decimal(out: &mut String, negative: bool, digits: &[u8], exponent: i32) {
    if negative {
        out.push('-');
    }
    if exponent < 0 {
        out.push_str("0.");
        for _ in 0..(-exponent - 1) {
            out.push('0');
        }
        push_digits(out, digits);
    } else {
        let integer_digits = exponent as usize + 1;
        if digits.len() <= integer_digits {
            push_digits(out, digits);
            for _ in digits.len()..integer_digits {
                out.push('0');
            }
        } else {
            push_digits(out, &digits[..integer_digits]);
            out.push('.');
            push_digits(out, &digits[integer_digits..]);
        }
    }
}

/// [`write_number`] by rounding through text and parsing it back: the
/// reference behavior, used where the fast path's digit argument does not
/// hold.
fn write_number_reparsed(out: &mut String, value: f64) {
    if !value.is_finite() {
        write!(out, "{value}").expect("write to String");
        return;
    }
    let rounded = format!("{value:.precision$e}", precision = SIGNIFICANT_DIGITS - 1);
    let rounded = rounded
        .parse::<f64>()
        .expect("Rust parses its own float formatting");
    write!(out, "{rounded}").expect("write to String");
}

/// Appends ASCII `digits` to `out`.
fn push_digits(out: &mut String, digits: &[u8]) {
    out.extend(digits.iter().map(|digit| char::from(*digit)));
}

/// A fixed buffer for one scientific-format number, so formatting a value
/// does not allocate.
struct StackBuffer {
    bytes: [u8; 32],
    len: usize,
}

impl StackBuffer {
    fn new() -> Self {
        Self {
            bytes: [0; 32],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("formatted text is UTF-8")
    }
}

impl std::fmt::Write for StackBuffer {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let end = self.len + text.len();
        let slot = self.bytes.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        slot.copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// One output column's last number cell, so a value that has not changed
/// since the previous row is copied rather than formatted again. Most cells
/// repeat: a row sampled on one instrument's trade leaves the other
/// instruments' Signals where they were.
#[derive(Default)]
pub(crate) struct CellCache {
    /// The bits of the number `text` holds; `None` before any.
    bits: Option<u64>,
    text: String,
}

impl CellCache {
    // Only numeric cells populate this cache. Other kinds require rendering.
    pub(crate) fn matches_number(&self, snapshot: Option<&SignalSnapshot>) -> bool {
        matches!(snapshot, Some(SignalSnapshot {
            value: SignalValue::Number(value),
            is_valid: true,
        }) if self.bits == Some(value.to_bits()))
    }

    /// Appends [`write_signal_snapshot`]'s text for `snapshot` to `out`.
    pub(crate) fn write(&mut self, out: &mut String, snapshot: Option<&SignalSnapshot>) {
        match snapshot.filter(|snapshot| snapshot.is_valid) {
            Some(SignalSnapshot {
                value: SignalValue::Number(value),
                ..
            }) => {
                let bits = value.to_bits();
                if self.bits != Some(bits) {
                    self.text.clear();
                    write_number(&mut self.text, *value);
                    self.bits = Some(bits);
                }
                out.push_str(&self.text);
            }
            Some(snapshot) => write_csv_signal_value(out, &snapshot.value),
            None => {}
        }
    }
}

/// Appends a sampled cell for `snapshot` to `out`: its value, or nothing
/// when it is missing or invalid. [`CellCache::write`] does this for every
/// cell; this uncached form is what it is tested against.
#[cfg(test)]
fn write_signal_snapshot(out: &mut String, snapshot: Option<&SignalSnapshot>) {
    if let Some(snapshot) = snapshot.filter(|snapshot| snapshot.is_valid) {
        write_csv_signal_value(out, &snapshot.value);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CellCache, write_number, write_number_exact, write_number_reparsed, write_signal_snapshot,
    };
    use monte_signals::{SignalSnapshot, SignalValue};

    #[test]
    fn section_reuse_requires_valid_numeric_cells_with_identical_bits() {
        let number = |value, is_valid| SignalSnapshot {
            value: SignalValue::Number(value),
            is_valid,
        };
        let mut cache = CellCache::default();
        let zero = number(0.0, true);
        assert!(!cache.matches_number(Some(&zero)));
        cache.write(&mut String::new(), Some(&zero));
        assert!(cache.matches_number(Some(&zero)));
        assert!(!cache.matches_number(Some(&number(-0.0, true))));
        assert!(!cache.matches_number(Some(&number(0.0, false))));
        assert!(!cache.matches_number(None));
        assert!(!cache.matches_number(Some(&SignalSnapshot {
            value: SignalValue::Integer(0),
            is_valid: true,
        })));
    }

    #[test]
    fn a_cached_cell_writes_what_formatting_the_snapshot_writes() {
        let number = |value: f64, is_valid: bool| SignalSnapshot {
            value: SignalValue::Number(value),
            is_valid,
        };
        let snapshots = [
            Some(number(1582.2599999999998, true)),
            Some(number(1582.2599999999998, true)),
            Some(number(1582.2599999999998, false)),
            None,
            Some(number(1582.2599999999998, true)),
            Some(number(0.0, true)),
            Some(number(-0.0, true)),
            Some(SignalSnapshot {
                value: SignalValue::Integer(7),
                is_valid: true,
            }),
            Some(number(-0.0, true)),
            Some(number(0.1 + 0.2, true)),
        ];
        let mut cache = CellCache::default();
        for snapshot in &snapshots {
            let mut cached = String::from("prefix");
            cache.write(&mut cached, snapshot.as_ref());
            let mut direct = String::from("prefix");
            write_signal_snapshot(&mut direct, snapshot.as_ref());
            assert_eq!(cached, direct, "{snapshot:?}");
        }
    }

    #[test]
    fn csv_escapes_text_signal_values_with_commas_quotes_and_newlines() {
        let mut cache = CellCache::default();
        let cases = [
            ("plain", "plain"),
            ("a,b", "\"a,b\""),
            ("say \"hi\"", "\"say \"\"hi\"\"\""),
            ("line1\nline2", "\"line1\nline2\""),
            ("line1\r\nline2", "\"line1\r\nline2\""),
        ];
        for (raw, expected) in cases {
            let snapshot = SignalSnapshot {
                value: SignalValue::Text(raw.to_owned()),
                is_valid: true,
            };
            let mut cell = String::new();
            cache.write(&mut cell, Some(&snapshot));
            assert_eq!(cell, expected, "raw={raw:?}");
            assert_eq!(super::format_signal_value(&snapshot.value), raw);
        }
    }

    fn fast(value: f64) -> String {
        let mut out = String::new();
        write_number(&mut out, value);
        out
    }

    fn exact(value: f64) -> String {
        let mut out = String::new();
        write_number_exact(&mut out, value);
        out
    }

    #[test]
    fn exact_digits_match_reparsing_the_rounded_value() {
        for value in [
            1.000_000_000_000_005,
            0.123_456_789_012_345_5,
            1024.0,
            1582.2599999999998,
        ] {
            assert_eq!(exact(value), reparsed(value), "{value:?}");
        }
    }

    fn reparsed(value: f64) -> String {
        let mut out = String::new();
        write_number_reparsed(&mut out, value);
        out
    }

    #[test]
    fn digits_from_the_shortest_form_match_reparsing_the_rounded_value() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            // xorshift64*
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d)
        };
        let edges = [
            0.0,
            -0.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            -f64::MAX,
            1e300,
            9.999_999_999_999_999e299,
            5e-324,
            0.999_999_999_999_999_9,
            9.999_999_999_999_995,
            99_999_999_999_999.95,
            1e15,
            1e16,
            123_456_789_012_345_680_000.0,
            // Powers of two, whose rounding interval is lopsided.
            1024.0,
            0.5,
            2f64.powi(-30),
            2f64.powi(70),
            // Shortest digits ending in a dropped half.
            1.000_000_000_000_005,
            0.123_456_789_012_345_5,
        ];
        for value in edges {
            assert_eq!(fast(value), reparsed(value), "{value:?}");
        }
        for exponent in -1022..=996 {
            let value = 2f64.powi(exponent);
            assert_eq!(fast(value), reparsed(value), "{value:?}");
        }
        for _ in 0..25_000 {
            // Any bit pattern, so every exponent and sign.
            let value = f64::from_bits(next());
            assert_eq!(fast(value), reparsed(value), "{value:?}");
            // Prices and quantities: a few digits, sometimes with noise.
            let cents = (next() % 100_000_000) as f64 / 100.0;
            let noisy = cents * (1.0 + (next() % 3) as f64 * f64::EPSILON);
            assert_eq!(fast(noisy), reparsed(noisy), "{noisy:?}");
            let ratio = (next() as f64 / u64::MAX as f64) * 10f64.powi((next() % 30) as i32 - 15);
            assert_eq!(fast(ratio), reparsed(ratio), "{ratio:?}");
            // Next to a rounding midpoint: 15 digits, then a 5, then maybe more.
            let midpoint = format!(
                "{}5{}e{}",
                100_000_000_000_000 + next() % 900_000_000_000_000,
                if next() % 2 == 0 {
                    String::new()
                } else {
                    (next() % 10).to_string()
                },
                (next() % 40) as i32 - 30,
            )
            .parse::<f64>()
            .expect("valid float");
            assert_eq!(fast(midpoint), reparsed(midpoint), "{midpoint:?}");
        }
    }
}
