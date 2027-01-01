use crate::{FeedConfig, ValidationError};
use monte_core::InstrumentId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The longest `stale_age_seconds` or `max_feed_silence_seconds` a feed
/// override may set: one day. Keeps nanosecond conversions finite and far from
/// overflowing `u64`.
const MAX_STALE_AGE_SECONDS: f64 = 86_400.0;
const MAX_FEED_SILENCE_SECONDS: f64 = 86_400.0;

/// The longest path a Unix socket address holds on every platform, less its
/// closing NUL.
const MAX_SOCKET_PATH_BYTES: usize = 103;

/// How a feed transitions from unseeded to valid.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedSeedingMode {
    /// Follow the venue's default seeding policy (`SourceExchange`).
    #[default]
    Default,
    /// Do not wait for a full book snapshot; seed on the first book update or
    /// non-empty snapshot.
    Immediate,
    /// Require a non-empty book snapshot before marking the feed valid.
    WaitForSnapshot,
}

/// Per-instrument live runtime overrides for a feed in `runtime.json`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeedRuntimeOverride {
    /// Override the channel token in `md.<venue>.<symbol>.<channel>` (for
    /// example `"bbo"`, `"proposed"`, or `"default"`). Mutually exclusive with
    /// `subject`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    /// Explicit full NATS subject override. Mutually exclusive with `channel`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// Read this feed straight from the recorder listening at this socket
    /// path, on the same host, instead of through NATS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_socket: Option<String>,
    /// Override how the feed transitions from unseeded to valid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeding_mode: Option<FeedSeedingMode>,
    /// Override `SourceExchange::trades_lead_the_book` for this instrument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trades_lead_the_book: Option<bool>,
    /// Override `SourceExchange::caps_book_depth` for this instrument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caps_book_depth: Option<bool>,
    /// Override the live arriving-data staleness age limit in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_age_seconds: Option<f64>,
    /// Override how many seconds this feed may go without an envelope before
    /// the live runtime marks it stale. Equivalent to top-level
    /// `max_feed_silence_seconds.<instrument>` and mutually exclusive with it
    /// for the same instrument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_feed_silence_seconds: Option<f64>,
}

/// Whether `channel` is a literal lowercase channel token matching
/// `subject_token` verbatim (`[a-z0-9_]+` with no leading or trailing `_`).
/// Rejects uppercase, hyphens, or special characters explicitly rather than
/// letting subject builders silently rewrite them.
pub(crate) fn is_valid_channel_token(channel: &str) -> bool {
    !channel.is_empty()
        && !channel.starts_with('_')
        && !channel.ends_with('_')
        && channel
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Whether `token` is a single literal ASCII NATS subject token (non-empty,
/// printable ASCII without `.`, whitespace, or wildcards `*` / `>`).
pub(crate) fn is_valid_nats_token(token: &str) -> bool {
    !token.is_empty()
        && token
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'.' | b'*' | b'>'))
}

/// Whether `subject` is a concrete dot-separated ASCII NATS subject without
/// empty tokens, whitespace, or wildcards.
pub(crate) fn is_valid_nats_subject(subject: &str) -> bool {
    !subject.is_empty() && subject.split('.').all(is_valid_nats_token)
}

/// Validate `RuntimeConfig.feed_overrides`: each entry names one of the
/// strategy's feeds and carries valid, mutually consistent override values.
pub(crate) fn validate_feed_overrides(
    feed_overrides: &BTreeMap<InstrumentId, FeedRuntimeOverride>,
    max_feed_silence_seconds: &BTreeMap<InstrumentId, f64>,
    feeds: &[FeedConfig],
    errors: &mut Vec<ValidationError>,
) {
    let subscribed: BTreeSet<InstrumentId> = feeds
        .iter()
        .filter_map(|feed| feed.params.get("instrument").and_then(Value::as_str))
        .map(InstrumentId::from)
        .collect();
    for (instrument, override_cfg) in feed_overrides {
        let owner = format!("feed_overrides.{instrument}");
        if !subscribed.contains(instrument) {
            errors.push(ValidationError::new(
                owner.clone(),
                "names an instrument with no feed",
            ));
        }
        if override_cfg.channel.is_some() && override_cfg.subject.is_some() {
            errors.push(ValidationError::new(
                owner.clone(),
                "set channel or subject, not both",
            ));
        }
        if let Some(channel) = &override_cfg.channel
            && !is_valid_channel_token(channel)
        {
            errors.push(ValidationError::new(
                format!("{owner}.channel"),
                "must be a non-empty lowercase ASCII token matching [a-z0-9_] without leading or trailing '_'",
            ));
        }
        if let Some(subject) = &override_cfg.subject
            && !is_valid_nats_subject(subject)
        {
            errors.push(ValidationError::new(
                format!("{owner}.subject"),
                "must be a non-empty dot-separated ASCII NATS subject without empty tokens, whitespace, or wildcards",
            ));
        }
        if let Some(path) = &override_cfg.direct_socket
            && !(path.starts_with('/')
                && path.len() <= MAX_SOCKET_PATH_BYTES
                && !path.contains('\0'))
        {
            errors.push(ValidationError::new(
                format!("{owner}.direct_socket"),
                format!(
                    "must be the absolute path of a recorder's socket, at most {MAX_SOCKET_PATH_BYTES} bytes"
                ),
            ));
        }
        if let Some(seconds) = override_cfg.stale_age_seconds
            && !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_STALE_AGE_SECONDS)
        {
            errors.push(ValidationError::new(
                format!("{owner}.stale_age_seconds"),
                format!(
                    "must be a finite positive number of seconds, at most {MAX_STALE_AGE_SECONDS}"
                ),
            ));
        }
        if let Some(seconds) = override_cfg.max_feed_silence_seconds {
            if !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_FEED_SILENCE_SECONDS) {
                errors.push(ValidationError::new(
                    format!("{owner}.max_feed_silence_seconds"),
                    format!(
                        "must be a finite positive number of seconds, at most {MAX_FEED_SILENCE_SECONDS}"
                    ),
                ));
            }
            if max_feed_silence_seconds.contains_key(instrument) {
                errors.push(ValidationError::new(
                    format!("{owner}.max_feed_silence_seconds"),
                    format!(
                        "already set in top-level max_feed_silence_seconds.{instrument}; set it in one place"
                    ),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RuntimeConfig;

    fn runtime_with_overrides(overrides: &str) -> String {
        format!(
            r#"{{
  "strategy_id": "Strategy:test",
  "venue": {{
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct"
  }},
  "strategy": {{
    "actors": [
      {{
        "id": "Quoter:q1",
        "type": "Quoter",
        "instrument": "KURU2.MONUSDC",
        "valuation": "Midpoint:kuru",
        "baseline_edge_bps": 10.0,
        "quantity": 1.0,
        "iterations_max": 5,
        "iterations_widen": 3,
        "prop_skew_entry": 0.5,
        "prop_skew_exit": 0.25,
        "prop_skew_entry_widen": 0.0,
        "prop_maintain": 0.3
      }}
    ],
    "signals": [
      {{
        "id": "Midpoint:kuru",
        "type": "Midpoint",
        "instrument": "KURU2.MONUSDC"
      }},
      {{
        "id": "Midpoint:binance",
        "type": "Midpoint",
        "instrument": "BINANCE.BTCUSDT"
      }}
    ],
    "feeds": [
      {{"instrument": "KURU2.MONUSDC"}},
      {{"instrument": "BINANCE.BTCUSDT"}}
    ],
    "pnl_mark_signal": "Midpoint:kuru",
    "pnl_monitor_params": {{
      "drawdown_reduce": 100.0,
      "drawdown_shutdown": 200.0
    }}
  }},
  "feed_overrides": {overrides}
}}"#
        )
    }

    #[test]
    fn omitted_feed_overrides_defaults_empty() {
        let json = runtime_with_overrides("{}").replace(",\n  \"feed_overrides\": {}", "");
        let config = RuntimeConfig::from_json(&json).unwrap();
        assert!(config.feed_overrides.is_empty());
    }

    #[test]
    fn parses_valid_feed_overrides_with_channel_and_subject() {
        let config = RuntimeConfig::from_json(&runtime_with_overrides(
            r#"{
              "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "seeding_mode": "immediate",
                "trades_lead_the_book": false,
                "caps_book_depth": false,
                "stale_age_seconds": 1.5
              },
              "KURU2.MONUSDC": {
                "subject": "custom.kuru2.monusdc.feed",
                "seeding_mode": "wait_for_snapshot",
                "trades_lead_the_book": true,
                "caps_book_depth": true,
                "stale_age_seconds": 45
              }
            }"#,
        ))
        .unwrap();

        let binance = &config.feed_overrides[&InstrumentId::from("BINANCE.BTCUSDT")];
        assert_eq!(binance.channel.as_deref(), Some("bbo"));
        assert_eq!(binance.subject, None);
        assert_eq!(binance.seeding_mode, Some(FeedSeedingMode::Immediate));
        assert_eq!(binance.trades_lead_the_book, Some(false));
        assert_eq!(binance.caps_book_depth, Some(false));
        assert_eq!(binance.stale_age_seconds, Some(1.5));

        let kuru = &config.feed_overrides[&InstrumentId::from("KURU2.MONUSDC")];
        assert_eq!(kuru.channel, None);
        assert_eq!(kuru.subject.as_deref(), Some("custom.kuru2.monusdc.feed"));
        assert_eq!(kuru.seeding_mode, Some(FeedSeedingMode::WaitForSnapshot));
        assert_eq!(kuru.trades_lead_the_book, Some(true));
        assert_eq!(kuru.caps_book_depth, Some(true));
        assert_eq!(kuru.stale_age_seconds, Some(45.0));
    }

    #[test]
    fn rejects_unknown_fields_and_invalid_seeding_mode() {
        let unknown = runtime_with_overrides(r#"{"BINANCE.BTCUSDT": {"typo_field": true}}"#);
        let err = RuntimeConfig::from_json(&unknown).unwrap_err().to_string();
        assert!(err.contains("typo_field"), "{err}");

        let bad_mode = runtime_with_overrides(r#"{"BINANCE.BTCUSDT": {"seeding_mode": "fast"}}"#);
        assert!(RuntimeConfig::from_json(&bad_mode).is_err());
    }

    #[test]
    fn rejects_channel_and_subject_together() {
        let json = runtime_with_overrides(
            r#"{"BINANCE.BTCUSDT": {"channel": "bbo", "subject": "md.binance.btcusdt.bbo"}}"#,
        );
        let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
        assert!(
            err.contains("feed_overrides.BINANCE.BTCUSDT: set channel or subject, not both"),
            "{err}"
        );
    }

    #[test]
    fn rejects_unknown_instrument_in_feed_overrides() {
        let json = runtime_with_overrides(r#"{"OKX.NOPE": {"channel": "default"}}"#);
        let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
        assert!(
            err.contains("feed_overrides.OKX.NOPE: names an instrument with no feed"),
            "{err}"
        );
    }

    #[test]
    fn accepts_literal_lowercase_channel_tokens_and_rejects_invalid_ones() {
        for good_channel in ["bbo", "fast_bbo", "bbo_1"] {
            let json = runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"channel": {}}}}}"#,
                serde_json::to_string(good_channel).unwrap()
            ));
            let config = RuntimeConfig::from_json(&json)
                .unwrap_or_else(|err| panic!("{good_channel:?} should be accepted: {err}"));
            assert_eq!(
                config.feed_overrides[&InstrumentId::from("BINANCE.BTCUSDT")]
                    .channel
                    .as_deref(),
                Some(good_channel)
            );
        }

        for bad_channel in [
            "",
            "Fast-BBO",
            "BBO",
            "bbo-1",
            "_bbo",
            "bbo_",
            "bbo.extra",
            "a.b",
            "bbo ",
            " bbo",
            "*",
            ">",
            "bbo*",
            "bbo/1",
            "café",
            "a\tb",
        ] {
            let json = runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"channel": {}}}}}"#,
                serde_json::to_string(bad_channel).unwrap()
            ));
            let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.channel"),
                "{bad_channel:?}: {err}"
            );
        }

        for bad_subject in [
            "",
            ".md.a",
            "md.a.",
            "md..a",
            "md.binance.*",
            "md.binance.>",
            "md.binance.btcusdt bbo",
            "md.café.bbo",
        ] {
            let json = runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"subject": {}}}}}"#,
                serde_json::to_string(bad_subject).unwrap()
            ));
            let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.subject"),
                "{bad_subject:?}: {err}"
            );
        }
    }

    #[test]
    fn a_direct_socket_is_an_absolute_path() {
        let parse = |path: &str| {
            RuntimeConfig::from_json(&runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"direct_socket": {}}}}}"#,
                serde_json::to_string(path).unwrap()
            )))
        };
        let path = "/run/monte-md-binance-perp/md.sock";
        assert_eq!(
            parse(path).unwrap().feed_overrides[&InstrumentId::from("BINANCE.BTCUSDT")]
                .direct_socket
                .as_deref(),
            Some(path)
        );
        for bad in ["", "md.sock", "/run/a\0b", &format!("/{}", "x".repeat(103))] {
            let err = parse(bad).unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.direct_socket"),
                "{bad:?}: {err}"
            );
        }
    }

    #[test]
    fn rejects_invalid_stale_age_seconds() {
        for bad in ["0", "-1", "-0.001", "1e12"] {
            let json = runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"stale_age_seconds": {bad}}}}}"#
            ));
            let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.stale_age_seconds"),
                "{bad}: {err}"
            );
        }

        // Also check direct non-finite f64 values through `validate()`.
        let mut config = RuntimeConfig::from_json(&runtime_with_overrides("{}")).unwrap();
        for non_finite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            config.feed_overrides.insert(
                InstrumentId::from("BINANCE.BTCUSDT"),
                FeedRuntimeOverride {
                    stale_age_seconds: Some(non_finite),
                    ..FeedRuntimeOverride::default()
                },
            );
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.stale_age_seconds"),
                "{non_finite}: {err}"
            );
        }
    }

    #[test]
    fn parses_and_validates_feed_override_max_feed_silence_seconds() {
        let json = runtime_with_overrides(
            r#"{
              "BINANCE.BTCUSDT": {
                "stale_age_seconds": 1.0,
                "max_feed_silence_seconds": 15.5
              },
              "KURU2.MONUSDC": {
                "max_feed_silence_seconds": 86400
              }
            }"#,
        );
        let config = RuntimeConfig::from_json(&json).unwrap();
        assert_eq!(
            config.feed_overrides[&InstrumentId::from("BINANCE.BTCUSDT")].max_feed_silence_seconds,
            Some(15.5)
        );
        assert_eq!(
            config.feed_overrides[&InstrumentId::from("KURU2.MONUSDC")].max_feed_silence_seconds,
            Some(86_400.0)
        );

        for bad in ["0", "-1", "-0.001", "86400.1", "1e12"] {
            let json = runtime_with_overrides(&format!(
                r#"{{"BINANCE.BTCUSDT": {{"max_feed_silence_seconds": {bad}}}}}"#
            ));
            let err = RuntimeConfig::from_json(&json).unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"),
                "{bad}: {err}"
            );
        }

        let mut config = RuntimeConfig::from_json(&runtime_with_overrides("{}")).unwrap();
        for non_finite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            config.feed_overrides.insert(
                InstrumentId::from("BINANCE.BTCUSDT"),
                FeedRuntimeOverride {
                    max_feed_silence_seconds: Some(non_finite),
                    ..FeedRuntimeOverride::default()
                },
            );
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"),
                "{non_finite}: {err}"
            );
        }
    }

    #[test]
    fn rejects_duplicate_max_feed_silence_seconds_for_same_instrument_only() {
        // Same instrument in both top-level max_feed_silence_seconds and feed_overrides -> rejected.
        let mut raw: Value = serde_json::from_str(&runtime_with_overrides(
            r#"{"BINANCE.BTCUSDT": {"max_feed_silence_seconds": 10.0}}"#,
        ))
        .unwrap();
        raw["max_feed_silence_seconds"] = serde_json::json!({"BINANCE.BTCUSDT": 10.0});
        let err = RuntimeConfig::from_json(&raw.to_string())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"),
            "{err}"
        );
        assert!(
            err.contains("already set in top-level max_feed_silence_seconds.BINANCE.BTCUSDT"),
            "{err}"
        );

        // Different instruments (and same instrument with top-level silence + override stale_age_seconds) -> allowed.
        let mut mixed: Value = serde_json::from_str(&runtime_with_overrides(
            r#"{
              "BINANCE.BTCUSDT": {"stale_age_seconds": 1.0},
              "KURU2.MONUSDC": {"max_feed_silence_seconds": 45.0}
            }"#,
        ))
        .unwrap();
        mixed["max_feed_silence_seconds"] = serde_json::json!({"BINANCE.BTCUSDT": 10.0});
        let config = RuntimeConfig::from_json(&mixed.to_string()).unwrap();
        assert_eq!(
            config.max_feed_silence_seconds[&InstrumentId::from("BINANCE.BTCUSDT")],
            10.0
        );
        assert_eq!(
            config.feed_overrides[&InstrumentId::from("KURU2.MONUSDC")].max_feed_silence_seconds,
            Some(45.0)
        );
    }

    #[test]
    fn feed_settings_parses_policy_fields_on_strategy_and_signal_sampling() {
        use crate::{SignalSamplingConfig, StrategyConfig};

        let mut runtime_json: Value = serde_json::from_str(&runtime_with_overrides("{}")).unwrap();
        runtime_json["strategy"]["feed_settings"] = serde_json::json!({
            "BINANCE.BTCUSDT": {
                "max_book_depth_bps": 500,
                "seeding_mode": "immediate",
                "trades_lead_the_book": false,
                "caps_book_depth": false
            },
            "KURU2.MONUSDC": {
                "seeding_mode": "wait_for_snapshot",
                "trades_lead_the_book": true,
                "caps_book_depth": true
            }
        });
        let strategy =
            StrategyConfig::from_json(&runtime_json["strategy"].to_string()).unwrap();
        let binance = &strategy.feed_settings[&InstrumentId::from("BINANCE.BTCUSDT")];
        assert_eq!(binance.max_book_depth_bps, Some(500.0));
        assert_eq!(binance.seeding_mode, Some(FeedSeedingMode::Immediate));
        assert_eq!(binance.trades_lead_the_book, Some(false));
        assert_eq!(binance.caps_book_depth, Some(false));

        let sampling_json = serde_json::json!({
            "signals": [
                {"id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT"}
            ],
            "output_signals": ["Midpoint:btc"],
            "samplers": [
                {"id": "ClockSampler:1s", "type": "ClockSampler", "interval_ms": 1000}
            ],
            "feeds": [{"instrument": "BINANCE.BTCUSDT"}],
            "feed_settings": {
                "BINANCE.BTCUSDT": {
                    "seeding_mode": "immediate",
                    "trades_lead_the_book": false,
                    "caps_book_depth": false
                }
            }
        });
        let sampling = SignalSamplingConfig::from_json(&sampling_json.to_string()).unwrap();
        let sampling_btc = &sampling.feed_settings[&InstrumentId::from("BINANCE.BTCUSDT")];
        assert_eq!(sampling_btc.seeding_mode, Some(FeedSeedingMode::Immediate));
        assert_eq!(sampling_btc.trades_lead_the_book, Some(false));
        assert_eq!(sampling_btc.caps_book_depth, Some(false));

        // Unknown fields and invalid seeding_mode are rejected on FeedSettings.
        let mut bad_field = sampling_json.clone();
        bad_field["feed_settings"]["BINANCE.BTCUSDT"]["channel"] = serde_json::json!("bbo");
        let err = SignalSamplingConfig::from_json(&bad_field.to_string())
            .unwrap_err()
            .to_string();
        assert!(err.contains("channel"), "{err}");

        let mut bad_mode = sampling_json;
        bad_mode["feed_settings"]["BINANCE.BTCUSDT"]["seeding_mode"] = serde_json::json!("fast");
        assert!(SignalSamplingConfig::from_json(&bad_mode.to_string()).is_err());
    }
}
