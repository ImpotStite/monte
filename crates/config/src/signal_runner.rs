use crate::validation::{
    MAX_FEED_SILENCE_SECONDS, ValidationError, finish_validation, validate_feed_settings,
    validate_feeds, validate_max_feed_silence, validate_signals,
};
use crate::{
    ConfigError, FeedConfig, FeedSettings, OnchainBlocks, SignalConfig, ValidationRegistry,
};
use monte_core::{InstrumentId, SignalId};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Default NATS subject prefix when `sink` is `{"type": "nats"}` without
/// `subject_prefix`: outputs publish to `signal.<group>.<name>`.
pub const DEFAULT_SIGNAL_NATS_PREFIX: &str = "signal";

/// Standard feed staleness age threshold in seconds when
/// `stale_feed_age_seconds` is omitted.
pub const DEFAULT_STALE_FEED_AGE_SECONDS: f64 = 30.0;

/// Upper bound on `stale_feed_age_seconds`, matching `max_feed_silence_seconds`
/// so nanosecond conversion cannot overflow.
pub const MAX_STALE_FEED_AGE_SECONDS: f64 = 86_400.0;

/// Configuration for the headless `monte_signal_runner` service.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalRunnerConfig {
    /// Non-empty ASCII subject token grouping this runner's outputs (for
    /// example `"fair_values"`).
    pub group: String,
    /// Market-data feeds to subscribe to. When omitted or empty, feeds are
    /// inferred from the instruments subscribed by `signals`.
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    /// Per-instrument feed settings such as `max_book_depth_bps`.
    #[serde(default)]
    pub feed_settings: BTreeMap<InstrumentId, FeedSettings>,
    /// Per-instrument stream channel, concrete subject, and staleness age
    /// overrides.
    #[serde(default)]
    pub feed_overrides: BTreeMap<InstrumentId, SignalRunnerFeedOverride>,
    /// Signals forming the `SignalGraph` evaluated by the runner.
    #[serde(default)]
    pub signals: Vec<SignalConfig>,
    /// Named outputs streamed to `sink`.
    pub outputs: Vec<SignalOutputConfig>,
    /// Destination transport for emitted signal envelopes.
    pub sink: SignalSinkConfig,
    /// Which blocks the live stream of an on-chain venue's feeds follows.
    /// Off-chain feeds are unaffected.
    #[serde(default)]
    pub onchain_blocks: OnchainBlocks,
    /// Default book depth cap (in basis points from midpoint) for level-venue
    /// feeds that do not set an instrument override in `feed_settings`.
    /// `0` keeps every level; omitted uses Monte's default.
    #[serde(default)]
    pub max_book_depth_bps: Option<f64>,
    /// Per-instrument feed-silence timeout overrides in seconds.
    #[serde(default)]
    pub max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
    /// Age threshold in seconds after which arriving data marks a feed stale.
    /// Defaults to 30 seconds when omitted.
    #[serde(default)]
    pub stale_feed_age_seconds: Option<f64>,
    /// Optional explicit NATS market-data subscription subjects overriding
    /// automatic derivation from `feeds`, `feed_overrides`, and `onchain_blocks`.
    #[serde(default)]
    pub subjects: Vec<String>,
}

/// Per-instrument overrides for stream channel/subject selection, staleness
/// age threshold, and feed silence timeout.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalRunnerFeedOverride {
    /// Non-empty lowercase ASCII channel name (`[a-z0-9_]` with no leading or
    /// trailing `_`) overriding the default live channel for this instrument.
    /// Mutually exclusive with `subject`.
    #[serde(default)]
    pub channel: Option<String>,
    /// Non-empty concrete NATS subject (no whitespace, `*`, or `>`) overriding
    /// automatic subject derivation for this instrument. Mutually exclusive
    /// with `channel`.
    #[serde(default)]
    pub subject: Option<String>,
    /// Age threshold in seconds after which arriving data marks this feed
    /// stale, overriding top-level `stale_feed_age_seconds`.
    #[serde(default)]
    pub stale_age_seconds: Option<f64>,
    /// Silence timeout in seconds after which no arriving envelopes mark this
    /// feed stale, overriding the derived default. Cannot be combined with a
    /// top-level `max_feed_silence_seconds` entry for the same instrument.
    #[serde(default)]
    pub max_feed_silence_seconds: Option<f64>,
}

/// One named output emitted by `monte_signal_runner`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalOutputConfig {
    /// Unique non-empty ASCII subject token naming this output.
    pub name: String,
    /// Signal ID in `signals` whose value and validity are emitted.
    pub signal_id: SignalId,
    /// Optional minimum interval in milliseconds between published values.
    /// Validity transitions always publish immediately, bypassing this throttle.
    #[serde(default)]
    pub min_publish_interval_ms: Option<u64>,
    /// Optional minimum absolute change from the last published numeric value
    /// before emitting again. Validity transitions always publish immediately.
    #[serde(default)]
    pub min_delta: Option<f64>,
}

/// Output transport for `monte_signal_runner`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SignalSinkConfig {
    /// Publish JSON envelopes to Core NATS on `<prefix>.<group>.<name>`.
    /// Defaults `subject_prefix` to `"signal"`.
    Nats { subject_prefix: Option<String> },
    /// Stream newline-delimited JSON envelopes to a TCP endpoint (`host:port`).
    Tcp { addr: String },
    /// Stream newline-delimited JSON envelopes to a Unix domain socket path.
    Unix { path: String },
    /// Stream newline-delimited JSON envelopes to stdout.
    Stdout,
}

impl SignalSinkConfig {
    /// Subject prefix for NATS publication, or `None` for non-NATS sinks.
    pub fn nats_subject_prefix(&self) -> Option<&str> {
        match self {
            Self::Nats { subject_prefix } => Some(
                subject_prefix
                    .as_deref()
                    .unwrap_or(DEFAULT_SIGNAL_NATS_PREFIX),
            ),
            Self::Tcp { .. } | Self::Unix { .. } | Self::Stdout => None,
        }
    }
}

/// Reads `type`, then the rest as that sink variant's config. Avoids serde's
/// `#[serde(tag = "type")]` buffering, which interacts poorly with
/// `serde_json/arbitrary_precision` enabled across workspace binaries.
impl<'de> Deserialize<'de> for SignalSinkConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawNatsSink {
            #[serde(default)]
            subject_prefix: Option<String>,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawTcpSink {
            addr: String,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawUnixSink {
            path: String,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawStdoutSink {}

        const TYPES: &[&str] = &["nats", "tcp", "unix", "stdout"];
        let mut value = Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| de::Error::custom("sink must be an object"))?;
        let sink_type = object
            .remove("type")
            .ok_or_else(|| de::Error::missing_field("type"))?;
        let sink = match sink_type.as_str() {
            Some("nats") => RawNatsSink::deserialize(value).map(|raw| Self::Nats {
                subject_prefix: raw.subject_prefix,
            }),
            Some("tcp") => RawTcpSink::deserialize(value).map(|raw| Self::Tcp { addr: raw.addr }),
            Some("unix") => {
                RawUnixSink::deserialize(value).map(|raw| Self::Unix { path: raw.path })
            }
            Some("stdout") => RawStdoutSink::deserialize(value).map(|_| Self::Stdout),
            Some(other) => return Err(de::Error::unknown_variant(other, TYPES)),
            None => return Err(de::Error::custom("sink.type must be a string")),
        };
        sink.map_err(de::Error::custom)
    }
}

impl SignalRunnerConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        validate_subject_token(&self.group, "group", &mut errors);

        let signal_graph = validate_signals(&self.signals, registry, &mut errors);
        validate_outputs(&self.outputs, &signal_graph.signal_ids, &mut errors);
        validate_sink(&self.sink, &mut errors);

        validate_feeds(&self.feeds, &mut errors);
        for (index, feed) in self.feeds.iter().enumerate() {
            if let Some(Value::String(instrument)) = feed.params.get("instrument")
                && instrument.trim().is_empty()
            {
                errors.push(ValidationError::new(
                    format!("feeds[{index}].instrument"),
                    "must be non-empty",
                ));
            }
        }

        let signal_instruments = self.inferred_signal_instruments();
        if self.feeds.is_empty() {
            let inferred: Vec<FeedConfig> = signal_instruments
                .iter()
                .map(feed_config_for_instrument)
                .collect();
            validate_feed_settings(&self.feed_settings, &inferred, &mut errors);
            validate_max_feed_silence(&self.max_feed_silence_seconds, &inferred, &mut errors);
            validate_feed_overrides(
                &self.feed_overrides,
                &self.max_feed_silence_seconds,
                &inferred,
                &mut errors,
            );
        } else {
            let configured: BTreeSet<InstrumentId> =
                self.configured_feed_instruments().into_iter().collect();
            for instrument in &signal_instruments {
                if !configured.contains(instrument) {
                    errors.push(ValidationError::new(
                        "feeds",
                        format!("missing feed for signal instrument {instrument}"),
                    ));
                }
            }
            validate_feed_settings(&self.feed_settings, &self.feeds, &mut errors);
            validate_max_feed_silence(&self.max_feed_silence_seconds, &self.feeds, &mut errors);
            validate_feed_overrides(
                &self.feed_overrides,
                &self.max_feed_silence_seconds,
                &self.feeds,
                &mut errors,
            );
        }

        if let Some(bps) = self.max_book_depth_bps
            && !(bps.is_finite() && bps >= 0.0)
        {
            errors.push(ValidationError::new(
                "max_book_depth_bps",
                "must be a non-negative number of basis points, or 0 to keep every level",
            ));
        }

        if let Some(seconds) = self.stale_feed_age_seconds
            && !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_STALE_FEED_AGE_SECONDS)
        {
            errors.push(ValidationError::new(
                "stale_feed_age_seconds",
                format!(
                    "must be a positive number of seconds, at most {MAX_STALE_FEED_AGE_SECONDS}"
                ),
            ));
        }

        for (index, subject) in self.subjects.iter().enumerate() {
            if subject.is_empty()
                || subject
                    .chars()
                    .any(|ch| ch.is_whitespace() || ch.is_ascii_control())
                || subject.split('.').any(str::is_empty)
            {
                errors.push(ValidationError::new(
                    format!("subjects[{index}]"),
                    "must be a non-empty NATS subject without whitespace or empty tokens",
                ));
            }
        }

        finish_validation(errors)
    }

    /// NATS publish subject (`<prefix>.<group>.<name>`) for `name` when the
    /// configured sink is `SignalSinkConfig::Nats`.
    pub fn nats_subject_for_output(&self, name: &str) -> Option<String> {
        let prefix = self.sink.nats_subject_prefix()?;
        Some(format!("{prefix}.{}.{name}", self.group))
    }

    /// Instruments explicitly declared in `feeds`, deduplicated in order.
    pub fn configured_feed_instruments(&self) -> Vec<InstrumentId> {
        let mut seen = BTreeSet::new();
        let mut instruments = Vec::new();
        for feed in &self.feeds {
            if let Some(raw) = feed.params.get("instrument").and_then(Value::as_str)
                && !raw.trim().is_empty()
            {
                let instrument = InstrumentId::from(raw);
                if seen.insert(instrument.clone()) {
                    instruments.push(instrument);
                }
            }
        }
        instruments
    }

    /// Instruments referenced via `"instrument"` fields in `signals`.
    pub fn inferred_signal_instruments(&self) -> BTreeSet<InstrumentId> {
        let mut instruments = BTreeSet::new();
        for signal in &self.signals {
            collect_instruments_from_map(&signal.params, &mut instruments);
        }
        instruments
    }

    /// Effective per-instrument silence limits in seconds:
    /// `feed_settings.<instrument>.max_feed_silence_seconds`, replaced by the
    /// top-level `max_feed_silence_seconds` or
    /// `feed_overrides.<instrument>.max_feed_silence_seconds`.
    pub fn effective_max_feed_silence_seconds(&self) -> BTreeMap<InstrumentId, f64> {
        let mut merged = crate::max_feed_silence_from_settings(&self.feed_settings);
        merged.extend(self.max_feed_silence_seconds.clone());
        for (instrument, override_cfg) in &self.feed_overrides {
            if let Some(seconds) = override_cfg.max_feed_silence_seconds {
                merged.insert(instrument.clone(), seconds);
            }
        }
        merged
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

fn feed_config_for_instrument(instrument: &InstrumentId) -> FeedConfig {
    let mut params = Map::new();
    params.insert(
        "instrument".to_owned(),
        Value::String(instrument.as_str().to_owned()),
    );
    FeedConfig { params }
}

fn collect_instruments_from_map(
    map: &Map<String, Value>,
    instruments: &mut BTreeSet<InstrumentId>,
) {
    if let Some(Value::String(instrument)) = map.get("instrument")
        && !instrument.trim().is_empty()
    {
        instruments.insert(InstrumentId::from(instrument.as_str()));
    }
    for value in map.values() {
        collect_instruments_from_value(value, instruments);
    }
}

fn collect_instruments_from_value(value: &Value, instruments: &mut BTreeSet<InstrumentId>) {
    match value {
        Value::Object(map) => collect_instruments_from_map(map, instruments),
        Value::Array(items) => {
            for item in items {
                collect_instruments_from_value(item, instruments);
            }
        }
        _ => {}
    }
}

fn validate_outputs(
    outputs: &[SignalOutputConfig],
    signal_ids: &BTreeSet<SignalId>,
    errors: &mut Vec<ValidationError>,
) {
    if outputs.is_empty() {
        errors.push(ValidationError::new(
            "outputs",
            "must list at least one output",
        ));
        return;
    }

    let mut seen_names = BTreeSet::new();
    for (index, output) in outputs.iter().enumerate() {
        let path = format!("outputs[{index}]");
        validate_subject_token(&output.name, &format!("{path}.name"), errors);
        if !output.name.is_empty() && !seen_names.insert(output.name.clone()) {
            errors.push(ValidationError::new(
                format!("{path}.name"),
                format!("duplicate output name {}", output.name),
            ));
        }
        if !signal_ids.contains(&output.signal_id) {
            errors.push(ValidationError::new(
                format!("{path}.signal_id"),
                format!("unknown output signal {}", output.signal_id),
            ));
        }
        if let Some(min_delta) = output.min_delta
            && !(min_delta.is_finite() && min_delta > 0.0)
        {
            errors.push(ValidationError::new(
                format!("{path}.min_delta"),
                "must be a positive finite number",
            ));
        }
    }
}

fn validate_sink(sink: &SignalSinkConfig, errors: &mut Vec<ValidationError>) {
    match sink {
        SignalSinkConfig::Nats { subject_prefix } => {
            if let Some(prefix) = subject_prefix
                && !is_valid_subject_prefix(prefix)
            {
                errors.push(ValidationError::new(
                    "sink.subject_prefix",
                    "must be one or more dot-separated ASCII subject tokens [A-Za-z0-9_-]",
                ));
            }
        }
        SignalSinkConfig::Tcp { addr } => {
            if !is_valid_host_port(addr) {
                errors.push(ValidationError::new(
                    "sink.addr",
                    "must be a valid host:port address with a non-zero port",
                ));
            }
        }
        SignalSinkConfig::Unix { path } => {
            if path.trim().is_empty() || path.contains('\0') {
                errors.push(ValidationError::new(
                    "sink.path",
                    "must be a non-empty socket path without NUL bytes",
                ));
            }
        }
        SignalSinkConfig::Stdout => {}
    }
}

fn validate_feed_overrides(
    feed_overrides: &BTreeMap<InstrumentId, SignalRunnerFeedOverride>,
    max_feed_silence_seconds: &BTreeMap<InstrumentId, f64>,
    feeds: &[FeedConfig],
    errors: &mut Vec<ValidationError>,
) {
    let subscribed: BTreeSet<&str> = feeds
        .iter()
        .filter_map(|feed| feed.params.get("instrument").and_then(Value::as_str))
        .collect();
    for (instrument, override_cfg) in feed_overrides {
        let owner = format!("feed_overrides.{instrument}");
        if !subscribed.contains(instrument.as_str()) {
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
            && !is_valid_channel_name(channel)
        {
            errors.push(ValidationError::new(
                format!("{owner}.channel"),
                "must be a non-empty lowercase ASCII channel name using only [a-z0-9_] without leading or trailing '_'",
            ));
        }
        if let Some(subject) = &override_cfg.subject
            && !is_valid_concrete_subject(subject)
        {
            errors.push(ValidationError::new(
                format!("{owner}.subject"),
                "must be a non-empty concrete NATS subject without whitespace or wildcards (*, >)",
            ));
        }
        if let Some(seconds) = override_cfg.stale_age_seconds
            && !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_STALE_FEED_AGE_SECONDS)
        {
            errors.push(ValidationError::new(
                format!("{owner}.stale_age_seconds"),
                format!(
                    "must be a positive number of seconds, at most {MAX_STALE_FEED_AGE_SECONDS}"
                ),
            ));
        }
        if let Some(seconds) = override_cfg.max_feed_silence_seconds {
            if !(seconds.is_finite() && seconds > 0.0 && seconds <= MAX_FEED_SILENCE_SECONDS) {
                errors.push(ValidationError::new(
                    format!("{owner}.max_feed_silence_seconds"),
                    format!(
                        "must be a positive number of seconds, at most {MAX_FEED_SILENCE_SECONDS}"
                    ),
                ));
            }
            if max_feed_silence_seconds.contains_key(instrument) {
                errors.push(ValidationError::new(
                    format!("{owner}.max_feed_silence_seconds"),
                    format!(
                        "max_feed_silence_seconds for {instrument} is set in both \
                         max_feed_silence_seconds and {owner}; set it in one place only"
                    ),
                ));
            }
        }
    }
}

fn validate_subject_token(value: &str, path: &str, errors: &mut Vec<ValidationError>) {
    if !is_valid_subject_token(value) {
        errors.push(ValidationError::new(
            path,
            "must be a non-empty ASCII subject token using only [A-Za-z0-9_-]",
        ));
    }
}

/// A single safe NATS subject token: non-empty ASCII `[A-Za-z0-9_-]`.
/// Rejects whitespace, `.`, `*`, `>`, and non-ASCII characters.
pub fn is_valid_subject_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

pub fn is_valid_channel_name(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('_')
        && !value.ends_with('_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

pub fn is_valid_concrete_subject(value: &str) -> bool {
    !value.is_empty()
        && !value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_ascii_control())
        && !value.contains('*')
        && !value.contains('>')
        && value.split('.').all(|token| !token.is_empty())
}

fn is_valid_subject_prefix(value: &str) -> bool {
    !value.is_empty() && value.split('.').all(is_valid_subject_token)
}

fn is_valid_host_port(addr: &str) -> bool {
    if addr.is_empty() || addr.chars().any(char::is_whitespace) {
        return false;
    }
    let Some((host, port_str)) = addr.rsplit_once(':') else {
        return false;
    };
    let host_ok = if host.starts_with('[') || host.ends_with(']') {
        host.starts_with('[')
            && host.ends_with(']')
            && host.len() > 2
            && !host[1..host.len() - 1].is_empty()
    } else {
        !host.is_empty() && !host.contains(':')
    };
    host_ok && matches!(port_str.parse::<u16>(), Ok(port) if port > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn valid_config_value() -> Value {
        json!({
            "group": "fair_values",
            "feeds": [
                {"instrument": "BINANCE.BTCUSDT"}
            ],
            "signals": [
                {
                    "id": "Midpoint:btc",
                    "type": "Midpoint",
                    "instrument": "BINANCE.BTCUSDT"
                }
            ],
            "outputs": [
                {
                    "name": "btc_mid",
                    "signal_id": "Midpoint:btc",
                    "min_publish_interval_ms": 50,
                    "min_delta": 0.01
                }
            ],
            "sink": {
                "type": "nats"
            }
        })
    }

    #[test]
    fn parses_valid_config_with_all_sink_variants() {
        let base = valid_config_value();
        let config = SignalRunnerConfig::from_json(&base.to_string()).expect("valid nats config");
        assert_eq!(config.group, "fair_values");
        assert_eq!(config.onchain_blocks, OnchainBlocks::Finalized);
        assert_eq!(
            config.nats_subject_for_output("btc_mid").as_deref(),
            Some("signal.fair_values.btc_mid")
        );

        let mut custom_prefix = base.clone();
        custom_prefix["sink"] = json!({"type": "nats", "subject_prefix": "prod.val"});
        let config =
            SignalRunnerConfig::from_json(&custom_prefix.to_string()).expect("custom prefix");
        assert_eq!(
            config.nats_subject_for_output("btc_mid").as_deref(),
            Some("prod.val.fair_values.btc_mid")
        );

        let mut tcp = base.clone();
        tcp["sink"] = json!({"type": "tcp", "addr": "127.0.0.1:9100"});
        let config = SignalRunnerConfig::from_json(&tcp.to_string()).expect("tcp sink");
        assert_eq!(
            config.sink,
            SignalSinkConfig::Tcp {
                addr: "127.0.0.1:9100".to_owned()
            }
        );
        assert_eq!(config.nats_subject_for_output("btc_mid"), None);

        let mut ipv6_tcp = base.clone();
        ipv6_tcp["sink"] = json!({"type": "tcp", "addr": "[::1]:9100"});
        SignalRunnerConfig::from_json(&ipv6_tcp.to_string()).expect("ipv6 tcp sink");

        let mut unix = base.clone();
        unix["sink"] = json!({"type": "unix", "path": "/tmp/monte-signals.sock"});
        let config = SignalRunnerConfig::from_json(&unix.to_string()).expect("unix sink");
        assert_eq!(
            config.sink,
            SignalSinkConfig::Unix {
                path: "/tmp/monte-signals.sock".to_owned()
            }
        );

        let mut stdout = base;
        stdout["sink"] = json!({"type": "stdout"});
        let config = SignalRunnerConfig::from_json(&stdout.to_string()).expect("stdout sink");
        assert_eq!(config.sink, SignalSinkConfig::Stdout);
    }

    #[test]
    fn allows_omitted_feeds_and_infers_signal_instruments() {
        let mut value = valid_config_value();
        value.as_object_mut().unwrap().remove("feeds");
        value["max_feed_silence_seconds"] = json!({"BINANCE.BTCUSDT": 45.0});
        value["feed_settings"] = json!({"BINANCE.BTCUSDT": {"max_book_depth_bps": 100.0}});
        let config = SignalRunnerConfig::from_json(&value.to_string()).expect("inferred feeds");
        assert!(config.feeds.is_empty());
        assert!(
            config
                .inferred_signal_instruments()
                .contains(&InstrumentId::from("BINANCE.BTCUSDT"))
        );
    }

    #[test]
    fn rejects_unknown_top_level_and_nested_fields() {
        let mut top = valid_config_value();
        top["unexpected_key"] = json!(true);
        assert!(SignalRunnerConfig::from_json(&top.to_string()).is_err());

        let mut out = valid_config_value();
        out["outputs"][0]["bogus"] = json!(1);
        assert!(SignalRunnerConfig::from_json(&out.to_string()).is_err());

        let mut sink = valid_config_value();
        sink["sink"] = json!({"type": "stdout", "addr": "127.0.0.1:9000"});
        assert!(SignalRunnerConfig::from_json(&sink.to_string()).is_err());

        let mut nats_sink = valid_config_value();
        nats_sink["sink"] = json!({"type": "nats", "unknown": "x"});
        assert!(SignalRunnerConfig::from_json(&nats_sink.to_string()).is_err());
    }

    #[test]
    fn validates_group_outputs_feeds_sink_and_thresholds() {
        // Invalid group token
        let mut bad_group = valid_config_value();
        bad_group["group"] = json!("bad.group");
        let err = SignalRunnerConfig::from_json(&bad_group.to_string()).unwrap_err();
        assert!(
            err.validation_errors().iter().any(|e| e.path == "group"),
            "{err}"
        );

        // Duplicate output names
        let mut dup_out = valid_config_value();
        dup_out["outputs"] = json!([
            {"name": "mid", "signal_id": "Midpoint:btc"},
            {"name": "mid", "signal_id": "Midpoint:btc"}
        ]);
        let err = SignalRunnerConfig::from_json(&dup_out.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "outputs[1].name" && e.message.contains("duplicate")),
            "{err}"
        );

        // Missing output signal_id
        let mut missing_sig = valid_config_value();
        missing_sig["outputs"][0]["signal_id"] = json!("Midpoint:does_not_exist");
        let err = SignalRunnerConfig::from_json(&missing_sig.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "outputs[0].signal_id"),
            "{err}"
        );

        // Empty outputs
        let mut empty_out = valid_config_value();
        empty_out["outputs"] = json!([]);
        let err = SignalRunnerConfig::from_json(&empty_out.to_string()).unwrap_err();
        assert!(
            err.validation_errors().iter().any(|e| e.path == "outputs"),
            "{err}"
        );

        // Invalid min_delta <= 0
        for bad_delta in [0.0, -0.5] {
            let mut value = valid_config_value();
            value["outputs"][0]["min_delta"] = json!(bad_delta);
            let err = SignalRunnerConfig::from_json(&value.to_string()).unwrap_err();
            assert!(
                err.validation_errors()
                    .iter()
                    .any(|e| e.path == "outputs[0].min_delta"),
                "{err}"
            );
        }

        // NaN min_delta via direct struct validate
        let mut nan_cfg = SignalRunnerConfig::from_json(&valid_config_value().to_string()).unwrap();
        nan_cfg.outputs[0].min_delta = Some(f64::NAN);
        let err = nan_cfg.validate().unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "outputs[0].min_delta"),
            "{err}"
        );

        // Invalid subject token in output name and NATS prefix
        let mut bad_name = valid_config_value();
        bad_name["outputs"][0]["name"] = json!("bad*name");
        let err = SignalRunnerConfig::from_json(&bad_name.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "outputs[0].name"),
            "{err}"
        );

        let mut bad_prefix = valid_config_value();
        bad_prefix["sink"] = json!({"type": "nats", "subject_prefix": "signal.>"});
        let err = SignalRunnerConfig::from_json(&bad_prefix.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "sink.subject_prefix"),
            "{err}"
        );

        // Explicit feeds missing a signal instrument
        let mut missing_feed = valid_config_value();
        missing_feed["feeds"] = json!([{"instrument": "OKX.ETHUSDT"}]);
        let err = SignalRunnerConfig::from_json(&missing_feed.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "feeds" && e.message.contains("BINANCE.BTCUSDT")),
            "{err}"
        );

        // Invalid stale_feed_age_seconds and max_book_depth_bps
        let mut bad_thresholds = valid_config_value();
        bad_thresholds["stale_feed_age_seconds"] = json!(0.0);
        bad_thresholds["max_book_depth_bps"] = json!(-5.0);
        let err = SignalRunnerConfig::from_json(&bad_thresholds.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "stale_feed_age_seconds"),
            "{err}"
        );
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "max_book_depth_bps"),
            "{err}"
        );

        // Invalid TCP addr and Unix path
        let mut bad_tcp = valid_config_value();
        bad_tcp["sink"] = json!({"type": "tcp", "addr": "127.0.0.1:0"});
        let err = SignalRunnerConfig::from_json(&bad_tcp.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "sink.addr"),
            "{err}"
        );

        let mut bad_unix = valid_config_value();
        bad_unix["sink"] = json!({"type": "unix", "path": "   "});
        let err = SignalRunnerConfig::from_json(&bad_unix.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "sink.path"),
            "{err}"
        );
    }

    #[test]
    fn accepts_custom_signal_types_via_validation_registry() {
        let mut value = valid_config_value();
        value["signals"] = json!([
            {
                "id": "CustomFair:v1",
                "type": "CustomFair",
                "instrument": "BINANCE.BTCUSDT"
            }
        ]);
        value["outputs"] = json!([
            {"name": "custom_fv", "signal_id": "CustomFair:v1"}
        ]);

        assert!(SignalRunnerConfig::from_json(&value.to_string()).is_err());

        let mut registry = ValidationRegistry::default();
        registry.register_signal_type("CustomFair");
        SignalRunnerConfig::from_json_with_registry(&value.to_string(), &registry)
            .expect("custom signal type accepted");
    }

    #[test]
    fn handles_scientific_notation_numbers_under_arbitrary_precision() {
        let mut value = valid_config_value();
        value["outputs"][0]["min_delta"] = json!(1e-5);
        value["stale_feed_age_seconds"] = json!(1.5e1);
        let config =
            SignalRunnerConfig::from_json(&value.to_string()).expect("scientific notation");
        assert_eq!(config.outputs[0].min_delta, Some(1e-5));
        assert_eq!(config.stale_feed_age_seconds, Some(15.0));
    }

    #[test]
    fn validates_feed_overrides() {
        // Valid channel + stale_age_seconds override (including with inferred feeds).
        let mut channel_cfg = valid_config_value();
        channel_cfg.as_object_mut().unwrap().remove("feeds");
        channel_cfg["feed_overrides"] = json!({
            "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "stale_age_seconds": 5.0
            }
        });
        let parsed = SignalRunnerConfig::from_json(&channel_cfg.to_string())
            .expect("valid channel override");
        let ov = parsed
            .feed_overrides
            .get(&InstrumentId::from("BINANCE.BTCUSDT"))
            .expect("override present");
        assert_eq!(ov.channel.as_deref(), Some("bbo"));
        assert_eq!(ov.subject, None);
        assert_eq!(ov.stale_age_seconds, Some(5.0));

        // Valid concrete subject override.
        let mut subject_cfg = valid_config_value();
        subject_cfg["feed_overrides"] = json!({
            "BINANCE.BTCUSDT": {
                "subject": "md.binance.btcusdt.bbo"
            }
        });
        SignalRunnerConfig::from_json(&subject_cfg.to_string()).expect("valid subject override");

        // Unknown field inside feed_overrides rejected (deny_unknown_fields).
        let mut unknown_field = valid_config_value();
        unknown_field["feed_overrides"] = json!({
            "BINANCE.BTCUSDT": {"bogus": true}
        });
        assert!(SignalRunnerConfig::from_json(&unknown_field.to_string()).is_err());

        // Mutually exclusive channel + subject rejected.
        let mut both = valid_config_value();
        both["feed_overrides"] = json!({
            "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "subject": "md.binance.btcusdt.bbo"
            }
        });
        let err = SignalRunnerConfig::from_json(&both.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT"
                    && e.message.contains("not both")),
            "{err}"
        );

        // Uppercase, hyphenated, leading/trailing underscore, or invalid characters in channel rejected.
        for bad_channel in ["", "BBO", "bbo-1", "_bbo", "bbo_", "bbo.fast", "bbo*"] {
            let mut bad = valid_config_value();
            bad["feed_overrides"] = json!({"BINANCE.BTCUSDT": {"channel": bad_channel}});
            let err = SignalRunnerConfig::from_json(&bad.to_string()).unwrap_err();
            assert!(
                err.validation_errors()
                    .iter()
                    .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT.channel"),
                "channel={bad_channel}: {err}"
            );
        }

        // Wildcard, empty, or whitespace subject rejected.
        for bad_subject in [
            "",
            "md.binance.btcusdt.*",
            "md.binance.>",
            "md.binance .bbo",
            "md..bbo",
        ] {
            let mut bad = valid_config_value();
            bad["feed_overrides"] = json!({"BINANCE.BTCUSDT": {"subject": bad_subject}});
            let err = SignalRunnerConfig::from_json(&bad.to_string()).unwrap_err();
            assert!(
                err.validation_errors()
                    .iter()
                    .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT.subject"),
                "subject={bad_subject}: {err}"
            );
        }

        // Invalid stale_age_seconds rejected.
        for bad_age in [0.0, -1.0, MAX_STALE_FEED_AGE_SECONDS + 1.0] {
            let mut bad = valid_config_value();
            bad["feed_overrides"] = json!({"BINANCE.BTCUSDT": {"stale_age_seconds": bad_age}});
            let err = SignalRunnerConfig::from_json(&bad.to_string()).unwrap_err();
            assert!(
                err.validation_errors()
                    .iter()
                    .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT.stale_age_seconds"),
                "stale_age={bad_age}: {err}"
            );
        }

        // Valid max_feed_silence_seconds inside feed_overrides (and effective merge).
        let mut silence_override = valid_config_value();
        silence_override["feed_overrides"] = json!({
            "BINANCE.BTCUSDT": {
                "channel": "bbo",
                "max_feed_silence_seconds": 12.5
            }
        });
        let parsed = SignalRunnerConfig::from_json(&silence_override.to_string())
            .expect("valid feed_overrides.max_feed_silence_seconds");
        assert_eq!(
            parsed
                .effective_max_feed_silence_seconds()
                .get(&InstrumentId::from("BINANCE.BTCUSDT"))
                .copied(),
            Some(12.5)
        );

        // Invalid max_feed_silence_seconds inside feed_overrides rejected.
        for bad_silence in [0.0, -1.0, MAX_FEED_SILENCE_SECONDS + 1.0] {
            let mut bad = valid_config_value();
            bad["feed_overrides"] = json!({
                "BINANCE.BTCUSDT": {"max_feed_silence_seconds": bad_silence}
            });
            let err = SignalRunnerConfig::from_json(&bad.to_string()).unwrap_err();
            assert!(
                err.validation_errors()
                    .iter()
                    .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"),
                "max_feed_silence_seconds={bad_silence}: {err}"
            );
        }

        // NaN max_feed_silence_seconds inside feed_overrides rejected via direct validate.
        let mut nan_silence =
            SignalRunnerConfig::from_json(&valid_config_value().to_string()).unwrap();
        nan_silence.feed_overrides.insert(
            InstrumentId::from("BINANCE.BTCUSDT"),
            SignalRunnerFeedOverride {
                max_feed_silence_seconds: Some(f64::NAN),
                ..Default::default()
            },
        );
        let err = nan_silence.validate().unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"),
            "{err}"
        );

        // Setting max_feed_silence_seconds in BOTH top-level and feed_overrides for the
        // same instrument is rejected (both identical and conflicting values).
        for (top_val, override_val) in [(15.0, 15.0), (15.0, 30.0)] {
            let mut duplicate = valid_config_value();
            duplicate["max_feed_silence_seconds"] = json!({"BINANCE.BTCUSDT": top_val});
            duplicate["feed_overrides"] = json!({
                "BINANCE.BTCUSDT": {"max_feed_silence_seconds": override_val}
            });
            let err = SignalRunnerConfig::from_json(&duplicate.to_string()).unwrap_err();
            assert!(
                err.validation_errors().iter().any(|e| {
                    e.path == "feed_overrides.BINANCE.BTCUSDT.max_feed_silence_seconds"
                        && e.message.contains("both")
                }),
                "top={top_val}, override={override_val}: {err}"
            );
        }

        // Setting top-level max_feed_silence_seconds for one feed and
        // feed_overrides.max_feed_silence_seconds for another feed is allowed.
        let mut disjoint = valid_config_value();
        disjoint["feeds"] = json!([
            {"instrument": "BINANCE.BTCUSDT"},
            {"instrument": "OKX.ETHUSDT"}
        ]);
        disjoint["max_feed_silence_seconds"] = json!({"BINANCE.BTCUSDT": 10.0});
        disjoint["feed_overrides"] = json!({
            "OKX.ETHUSDT": {"max_feed_silence_seconds": 25.0}
        });
        let parsed = SignalRunnerConfig::from_json(&disjoint.to_string())
            .expect("disjoint top-level and feed_overrides silence limits");
        let effective = parsed.effective_max_feed_silence_seconds();
        assert_eq!(
            effective
                .get(&InstrumentId::from("BINANCE.BTCUSDT"))
                .copied(),
            Some(10.0)
        );
        // feed_settings applies only where neither of them does.
        disjoint["feed_settings"] = json!({
            "BINANCE.BTCUSDT": {"max_feed_silence_seconds": 1.0},
            "OKX.ETHUSDT": {"max_feed_silence_seconds": 2.0}
        });
        disjoint["feed_overrides"] = json!({});
        let settings = SignalRunnerConfig::from_json(&disjoint.to_string())
            .expect("feed_settings silence limits")
            .effective_max_feed_silence_seconds();
        assert_eq!(settings[&InstrumentId::from("BINANCE.BTCUSDT")], 10.0);
        assert_eq!(settings[&InstrumentId::from("OKX.ETHUSDT")], 2.0);
        assert_eq!(
            effective.get(&InstrumentId::from("OKX.ETHUSDT")).copied(),
            Some(25.0)
        );

        // Override referencing an unknown feed instrument rejected.
        let mut unknown_inst = valid_config_value();
        unknown_inst["feed_overrides"] = json!({
            "OKX.ETHUSDT": {"channel": "bbo"}
        });
        let err = SignalRunnerConfig::from_json(&unknown_inst.to_string()).unwrap_err();
        assert!(
            err.validation_errors()
                .iter()
                .any(|e| e.path == "feed_overrides.OKX.ETHUSDT" && e.message.contains("no feed")),
            "{err}"
        );
    }
}
