//! The strategy's decimal prices and sizes in a venue's integer units, written
//! exactly or not at all.

/// `value` scaled by `10^decimals`, refusing anything that does not land on
/// an integer: rounding an order silently would trade a size or price the
/// strategy did not ask for.
pub(crate) fn to_raw(value: f64, decimals: u32) -> Result<u128, String> {
    if !value.is_finite() || value < 0.0 {
        return Err("must be a finite, non-negative number".to_owned());
    }
    let scaled = value * 10f64.powi(decimals as i32);
    // Past 2^53 an f64 cannot tell neighbouring integers apart.
    if scaled >= (1u64 << 53) as f64 {
        return Err("is too large to write exactly".to_owned());
    }
    let raw = scaled.round();
    // Scaling a decimal costs at most a few units in the last place.
    if (scaled - raw).abs() > scaled * 4.0 * f64::EPSILON {
        return Err(format!("has more than {decimals} decimal places"));
    }
    Ok(raw as u128)
}

/// `raw / 10^decimals` as a plain decimal string without trailing zeros.
pub(crate) fn decimal_text(raw: u128, decimals: u32) -> String {
    let scale = 10u128.pow(decimals);
    let whole = raw / scale;
    let fraction = raw % scale;
    if fraction == 0 {
        return whole.to_string();
    }
    let digits = format!("{fraction:0width$}", width = decimals as usize);
    format!("{whole}.{}", digits.trim_end_matches('0'))
}

/// Format an arbitrary-precision `BigUint` scaled by `10^-decimals` with no
/// trailing fractional zeros.
pub(crate) fn format_biguint_decimal(raw: &num_bigint::BigUint, decimals: u32) -> String {
    let digits = raw.to_string();
    if decimals == 0 {
        return digits;
    }
    let digits = format!("{digits:0>width$}", width = decimals as usize + 1);
    let split = digits.len() - decimals as usize;
    let fraction = digits[split..].trim_end_matches('0');
    if fraction.is_empty() {
        digits[..split].into()
    } else {
        format!("{}.{fraction}", &digits[..split])
    }
}

/// Exact positive decimal grid step (`scaled * 10^-decimals`), used by CEX
/// adapters to validate and format prices/sizes without floating-point noise.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct DecimalStep {
    value: f64,
    decimals: u32,
    scaled: u128,
}

impl DecimalStep {
    pub(crate) fn parse(text: &str, venue: &str, label: &str) -> Result<Self, String> {
        let trimmed = text.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(format!("invalid {venue} {label} {text:?}"));
        }
        let (whole, frac) = match trimmed.split_once('.') {
            Some((w, f)) => (w, f.trim_end_matches('0')),
            None => (trimmed, ""),
        };
        if whole.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(format!("invalid {venue} {label} {text:?}"));
        }
        let decimals = u32::try_from(frac.len())
            .ok()
            .filter(|&d| d <= 38)
            .ok_or_else(|| format!("{venue} {label} {text:?} has too many decimals"))?;
        let combined = format!("{whole}{frac}");
        let scaled = combined
            .parse::<u128>()
            .map_err(|_| format!("{venue} {label} {text:?} overflows"))?;
        if scaled == 0 {
            return Err(format!("{venue} {label} {text:?} must be positive"));
        }
        let value = trimmed
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v > 0.0)
            .ok_or_else(|| format!("invalid {venue} {label} {text:?}"))?;
        Ok(Self {
            value,
            decimals,
            scaled,
        })
    }

    pub(crate) fn value(&self) -> f64 {
        self.value
    }

    /// The grid of products of two steps, such as the value of one price tick
    /// on one size step.
    pub(crate) fn times(&self, other: &Self) -> Result<Self, String> {
        let scaled = self.scaled.checked_mul(other.scaled);
        Ok(Self {
            value: self.value * other.value,
            decimals: self.decimals + other.decimals,
            scaled: scaled.ok_or("decimal overflow")?,
        })
    }

    fn format_unsigned(&self, count: u128) -> String {
        match count.checked_mul(self.scaled) {
            Some(raw) => decimal_text(raw, self.decimals),
            None => {
                let raw = num_bigint::BigUint::from(count) * num_bigint::BigUint::from(self.scaled);
                format_biguint_decimal(&raw, self.decimals)
            }
        }
    }

    /// Format `count` multiples of this step without trailing zeros or
    /// scientific notation.
    pub(crate) fn format_units(&self, count: u64) -> String {
        self.format_unsigned(u128::from(count))
    }

    /// Format signed `count` multiples of this step without trailing zeros or
    /// scientific notation.
    pub(crate) fn format_signed_units(&self, count: i128) -> String {
        let sign = if count < 0 { "-" } else { "" };
        format!("{sign}{}", self.format_unsigned(count.unsigned_abs()))
    }

    /// Exact numerator and number of decimal places for a validated step count.
    pub(crate) fn raw_units(&self, count: u64) -> Result<(u128, u32), String> {
        self.scaled
            .checked_mul(u128::from(count))
            .map(|raw| (raw, self.decimals))
            .ok_or_else(|| "decimal overflow".into())
    }

    /// Count whole steps without formatting a temporary decimal string.
    pub(crate) fn positive_steps(&self, value: f64, label: &str) -> Result<u64, String> {
        if !value.is_finite() || value <= 0.0 {
            return Err(format!("{label} must be finite and positive"));
        }
        let raw = to_raw(value, self.decimals).map_err(|error| format!("{label} {error}"))?;
        if raw == 0 || !raw.is_multiple_of(self.scaled) {
            return Err(format!(
                "{label} {value} is not a multiple of step {}",
                self.value
            ));
        }
        let steps = u64::try_from(raw / self.scaled)
            .map_err(|_| format!("{label} {value} is too large"))?;
        Ok(steps)
    }

    /// Validate and quantize a positive `f64` onto this grid, returning
    /// `(steps, formatted_str)`.
    pub(crate) fn quantize_positive(
        &self,
        value: f64,
        label: &str,
    ) -> Result<(u64, String), String> {
        let steps = self.positive_steps(value, label)?;
        Ok((steps, self.format_units(steps)))
    }

    /// Format a positive `f64` on this grid, refusing anything off-grid or
    /// non-positive.
    pub(crate) fn format_positive(&self, value: f64, label: &str) -> Result<String, String> {
        self.quantize_positive(value, label).map(|(_, text)| text)
    }

    /// Parse a wire decimal string into `(numerator, denominator)` where the
    /// exact count of this step is `numerator / denominator`.
    fn parse_ratio(&self, text: &str) -> Result<(u128, u128), String> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Ok((0, 1));
        }
        let (int_part, frac_part) = match trimmed.split_once('.') {
            Some((i, f)) => (i, f.trim_end_matches('0')),
            None => (trimmed, ""),
        };
        if (int_part.is_empty() && frac_part.is_empty())
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(format!("not a non-negative decimal: {text:?}"));
        }
        let frac_len =
            u32::try_from(frac_part.len()).map_err(|_| format!("too many decimals in {text:?}"))?;
        let digits = format!("{int_part}{frac_part}");
        let raw = digits
            .parse::<u128>()
            .map_err(|_| format!("not a non-negative decimal: {text:?}"))?;
        if frac_len <= self.decimals {
            let factor = 10u128
                .checked_pow(self.decimals - frac_len)
                .ok_or("decimal overflow")?;
            Ok((
                raw.checked_mul(factor).ok_or("decimal overflow")?,
                self.scaled,
            ))
        } else {
            let factor = 10u128
                .checked_pow(frac_len - self.decimals)
                .ok_or("decimal overflow")?;
            Ok((
                raw,
                self.scaled.checked_mul(factor).ok_or("decimal overflow")?,
            ))
        }
    }

    /// Parse a wire decimal string into an exact count of this step.
    pub(crate) fn parse_units(&self, text: &str) -> Result<u64, String> {
        let (lhs, rhs) = self.parse_ratio(text)?;
        if !lhs.is_multiple_of(rhs) {
            return Err(format!("{text:?} is not a multiple of step {}", self.value));
        }
        u64::try_from(lhs / rhs).map_err(|_| format!("{text:?} overflows u64 steps"))
    }

    /// Parse a wire decimal string into `ceil(value / step)` using exact
    /// integer arithmetic (avoids `f64` rounding `0.00001 / 1e-8 = 1000.0000000000001`
    /// up to `1001`).
    pub(crate) fn parse_units_ceil(&self, text: &str) -> Result<u64, String> {
        let (lhs, rhs) = self.parse_ratio(text)?;
        if lhs == 0 {
            return Ok(0);
        }
        let quot = lhs / rhs;
        let ceil = if lhs.is_multiple_of(rhs) {
            quot
        } else {
            quot.checked_add(1).ok_or("decimal overflow")?
        };
        u64::try_from(ceil).map_err(|_| format!("{text:?} overflows u64 steps"))
    }

    /// Parse a signed wire decimal string into signed steps.
    pub(crate) fn parse_signed_units(&self, text: &str) -> Result<i128, String> {
        let trimmed = text.trim();
        if trimmed.is_empty() || trimmed == "0" {
            return Ok(0);
        }
        if let Some(rest) = trimmed.strip_prefix('-') {
            let mag = self.parse_units(rest)?;
            Ok(-i128::from(mag))
        } else {
            let rest = trimmed.strip_prefix('+').unwrap_or(trimmed);
            let mag = self.parse_units(rest)?;
            Ok(i128::from(mag))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use num_bigint::BigUint;

    #[test]
    fn format_biguint_decimal_handles_edges_and_large_values() {
        assert_eq!(format_biguint_decimal(&BigUint::from(0u32), 0), "0");
        assert_eq!(format_biguint_decimal(&BigUint::from(0u32), 6), "0");
        assert_eq!(format_biguint_decimal(&BigUint::from(5u32), 6), "0.000005");
        assert_eq!(
            format_biguint_decimal(&BigUint::from(1_500_000u32), 6),
            "1.5"
        );
        assert_eq!(format_biguint_decimal(&BigUint::from(2_000_000u32), 6), "2");
        let huge = BigUint::from(u128::MAX) * BigUint::from(100u32);
        assert_eq!(format_biguint_decimal(&huge, 2), u128::MAX.to_string());
    }

    #[test]
    fn decimal_step_parse_units_ceil_avoids_float_overshoot() {
        let step = DecimalStep::parse("0.00000001", "test", "step").unwrap();
        assert_eq!(step.parse_units_ceil("0.00001").unwrap(), 1000);
        assert_eq!(step.parse_units_ceil("0.000010001").unwrap(), 1001);
        assert_eq!(step.parse_units_ceil("0").unwrap(), 0);

        let nickel = DecimalStep::parse("0.05", "test", "step").unwrap();
        assert_eq!(nickel.parse_units_ceil("0.10").unwrap(), 2);
        assert_eq!(nickel.parse_units_ceil("0.11").unwrap(), 3);
    }

    #[test]
    fn decimal_step_quantize_format_and_signed_parsing() {
        let step = DecimalStep::parse("0.05", "test", "tick").unwrap();
        assert_eq!(
            step.quantize_positive(1.25, "price").unwrap(),
            (25, "1.25".to_owned())
        );
        assert!(step.quantize_positive(1.23, "price").is_err());
        assert_eq!(step.format_units(20), "1");
        assert_eq!(step.format_signed_units(-25), "-1.25");
        assert_eq!(step.format_signed_units(0), "0");

        assert_eq!(step.parse_signed_units("-1.25").unwrap(), -25);
        assert_eq!(step.parse_signed_units("+1.25").unwrap(), 25);
        assert_eq!(step.parse_signed_units("0").unwrap(), 0);
        // Reject malformed signs and non-digit inputs.
        assert!(step.parse_units(".+5").is_err());
        assert!(step.parse_signed_units("-+1").is_err());
        assert!(step.parse_signed_units("+++1").is_err());
        assert!(step.parse_units(".").is_err());
    }

    #[test]
    fn decimal_step_format_signed_units_handles_u128_overflow() {
        let step = DecimalStep::parse("100000000000000000000.00", "test", "step").unwrap();
        let text = step.format_signed_units(-i128::MAX);
        assert!(text.starts_with('-'));
        assert!(text.ends_with("00000000000000000000"));
    }
}
