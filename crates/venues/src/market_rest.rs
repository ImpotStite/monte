//! What the market definition resolvers share: a JSON GET of a venue's public
//! API that keeps the venue's own error body, and the character rule every
//! instrument symbol follows.

/// GET `url` and parse its JSON body. A failed status reports the body,
/// where these venues say which symbol they refused. Some venues refuse a
/// request without a user agent, so this sends a generic one.
pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    venue: &str,
    url: &str,
) -> Result<T, String> {
    let response = http
        .get(url)
        .header(reqwest::header::USER_AGENT, "monte-market-data")
        .send()
        .await
        .map_err(|error| format!("{venue} request {url} failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| format!("{venue} request {url} failed: {error}"))?;
    if !status.is_success() {
        return Err(format!("{venue} request {url} failed: {status}: {body}"));
    }
    serde_json::from_str(&body).map_err(|error| format!("bad {venue} response from {url}: {error}"))
}

/// Strict spelling for venues that use uppercase alphanumeric symbols.
pub(crate) fn is_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

/// Use a static field label so errors never include rejected metadata.
pub(crate) fn validate_symbol(field: &'static str, symbol: &str) -> Result<(), String> {
    let limit = crate::asset_symbol::MAX_BYTES;
    if symbol.len() > limit {
        return Err(format!("{field} exceeds {limit} bytes"));
    }
    if !is_symbol(symbol) {
        return Err(format!("{field} is not uppercase ASCII alphanumeric"));
    }
    Ok(())
}

/// The part of an instrument ID after its first dot, or the whole ID if it
/// has none: `BTCUSDT` for `BINANCE.BTCUSDT`.
pub(crate) fn instrument_symbol(instrument: &str) -> &str {
    instrument
        .split_once('.')
        .map_or(instrument, |(_, symbol)| symbol)
}

/// Format `10^-decimals` as a plain decimal string (e.g. `0` -> `"1"`, `2` -> `"0.01"`).
pub(crate) fn decimal_step(venue: &str, decimals: u32) -> Result<String, String> {
    if decimals == 0 {
        return Ok("1".to_string());
    }
    if decimals > 18 {
        return Err(format!("{venue} precision {decimals} exceeds 18 decimals"));
    }
    let mut s = String::with_capacity(decimals as usize + 2);
    s.push_str("0.");
    for _ in 1..decimals {
        s.push('0');
    }
    s.push('1');
    Ok(s)
}

pub(crate) fn parse_positive_decimal(raw: &str) -> Option<f64> {
    let value: f64 = raw.trim().parse().ok()?;
    (value.is_finite() && value > 0.0).then_some(value)
}

pub(crate) fn normalize_optional_positive(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    parse_positive_decimal(trimmed).map(|_| trimmed.to_string())
}

/// One part of an instrument symbol, from a venue's spelling.
pub(crate) use crate::evm::market_definition::symbol_part;

/// Refuses two markets resolving to one instrument ID.
pub(crate) use crate::evm::market_definition::DistinctNames;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_symbol_errors_identify_the_field_without_echoing_input() {
        let symbol = "A".repeat(64);
        validate_symbol("TEST base", &symbol).unwrap();
        let error = validate_symbol("TEST base", &format!("{symbol}A")).unwrap_err();
        assert_eq!(error, "TEST base exceeds 64 bytes");
        for invalid in ["", "lowercase", "<USD>"] {
            let error = validate_symbol("TEST quote", invalid).unwrap_err();
            assert_eq!(error, "TEST quote is not uppercase ASCII alphanumeric");
        }
    }

    #[test]
    fn decimal_step_formats_and_bounds_precision() {
        assert_eq!(decimal_step("Test", 0).unwrap(), "1");
        assert_eq!(decimal_step("Test", 2).unwrap(), "0.01");
        assert_eq!(decimal_step("Test", 18).unwrap(), "0.000000000000000001");
        assert!(decimal_step("Test", 19).is_err());
    }

    #[test]
    fn parse_and_normalize_positive_decimal() {
        assert_eq!(parse_positive_decimal(" 1.25 "), Some(1.25));
        assert_eq!(parse_positive_decimal("0"), None);
        assert_eq!(parse_positive_decimal("-1"), None);
        assert_eq!(parse_positive_decimal("NaN"), None);
        assert_eq!(parse_positive_decimal("inf"), None);
        assert_eq!(
            normalize_optional_positive(Some(" 0.5 ")).as_deref(),
            Some("0.5")
        );
        assert_eq!(normalize_optional_positive(Some("0")), None);
        assert_eq!(normalize_optional_positive(None), None);
    }
}
