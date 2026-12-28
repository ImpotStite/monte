//! Helpers every recorder shares.
//!
//! Each websocket writer used to carry its own copy of these. They were
//! identical apart from the venue named in error text, which is now an
//! argument, so a fix to one (an alias, a bound) reaches every venue.

use monte_core::Side;
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, ZstandardSettings, types::Value};
use chrono::Utc;
use serde::de::{self, Deserialize, Deserializer, SeqAccess, Visitor};
use serde_json::{Value as JsonValue, value::RawValue};
use std::{borrow::Cow, collections::HashSet, env, fmt, path::PathBuf, time::Duration};
use tokio::signal::unix::{Signal, SignalKind, signal};

/// SIGINT or SIGTERM, the ways a recorder is asked to stop: systemd stops
/// recorder units with SIGINT. Without a handler either one kills the process
/// before it finalizes its open files, which then sit unannounced until a
/// repair. Register once, before connecting, so a signal that arrives while
/// the connection is still opening is held until the loop reads it.
pub(crate) struct ShutdownSignal {
    interrupt: Signal,
    terminate: Signal,
}

impl ShutdownSignal {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt()).context("failed to handle SIGINT")?,
            terminate: signal(SignalKind::terminate()).context("failed to handle SIGTERM")?,
        })
    }

    pub(crate) async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

/// One market in an on-chain venue's market-data config.
pub(crate) trait ConfiguredMarket {
    fn symbol(&self) -> &str;
    fn address(&self) -> &str;
    /// Whatever else the venue requires of this market.
    fn validate(&self) -> Result<()>;
}

/// Every market validates, and no two share a symbol or an address. A
/// duplicate would quietly give two markets one archive partition.
pub(crate) fn validate_markets<M: ConfiguredMarket>(venue: &str, markets: &[M]) -> Result<()> {
    ensure!(!markets.is_empty(), "no {venue} markets configured");
    let mut symbols = HashSet::new();
    let mut addresses = HashSet::new();
    for market in markets {
        market.validate()?;
        ensure!(
            symbols.insert(market.symbol()),
            "duplicate {venue} symbol {}",
            market.symbol()
        );
        ensure!(
            addresses.insert(market.address().to_ascii_lowercase()),
            "duplicate {venue} market address {}",
            market.address()
        );
    }
    Ok(())
}

/// A contract address a config names, named by venue when it is wrong.
pub(crate) fn validate_market_address(venue: &str, address: &str) -> Result<()> {
    monte_venues::evm::hex::parse_contract_address(address)
        .with_context(|| format!("invalid {venue} address {address}"))?;
    Ok(())
}

/// The first of `keys` that is set.
pub fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

/// `MARKET_DATA_ROOT` (or `DATA_DIR`), defaulting to `data`.
pub fn market_data_root_env() -> PathBuf {
    env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("data"))
}

/// `RUN_SECONDS` (or `CAPTURE_SECONDS`): how long to record; unset means
/// until stopped.
pub(crate) fn run_seconds_env() -> Result<Option<Duration>> {
    env::var("RUN_SECONDS")
        .or_else(|_| env::var("CAPTURE_SECONDS"))
        .ok()
        .map(|value| {
            let secs: u64 = value.parse().context("invalid RUN_SECONDS")?;
            Ok(Duration::from_secs(secs))
        })
        .transpose()
}

/// `INITIAL_LOOKBACK_SECONDS`, defaulting to 5 seconds.
pub(crate) fn initial_lookback_env() -> Result<Duration> {
    Ok(env::var("INITIAL_LOOKBACK_SECONDS")
        .ok()
        .map(|value| {
            let secs: u64 = value.parse().context("invalid INITIAL_LOOKBACK_SECONDS")?;
            Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
        })
        .transpose()?
        .unwrap_or_else(|| Duration::from_secs(5)))
}

/// The client a recorder resolves its market definitions with. `what` names
/// it in the error, for example "the OKX REST client".
pub(crate) fn rest_client(what: &str) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .with_context(|| format!("failed to build {what}"))
}

/// Environment variable `name` parsed as a `T`; unset means `None`.
pub(crate) fn parse_env<T>(name: &str) -> Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    env::var(name)
        .ok()
        .map(|value| value.parse())
        .transpose()
        .with_context(|| format!("invalid {name}"))
}

/// A venue symbol without separators, upper-cased: `mon-usdt` is `MONUSDT`.
pub(crate) fn normalize_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

/// `AVRO_CODEC`, resolved once at startup and turned into a [`Codec`] per file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AvroCodecChoice {
    Null,
    Deflate,
    /// `level` 0 is zstd's own default, level 3.
    Zstandard {
        level: u8,
    },
}

/// The highest level zstd accepts.
const MAX_ZSTD_LEVEL: u8 = 22;

impl AvroCodecChoice {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Self::Null),
            "deflate" => Ok(Self::Deflate),
            "zstandard" | "zstd" => Ok(Self::Zstandard { level: 0 }),
            other => bail!("unsupported AVRO_CODEC {other}"),
        }
    }

    fn parse_zstd_level(value: &str) -> Result<u8> {
        let level: u8 = value
            .trim()
            .parse()
            .with_context(|| format!("invalid AVRO_ZSTD_LEVEL {value}"))?;
        if level > MAX_ZSTD_LEVEL {
            bail!("AVRO_ZSTD_LEVEL {level} is above zstd's maximum, {MAX_ZSTD_LEVEL}");
        }
        Ok(level)
    }

    /// `AVRO_CODEC`, defaulting to zstandard, at `AVRO_ZSTD_LEVEL` when set.
    /// A level with any other codec is an error rather than ignored.
    pub fn from_env() -> Result<Self> {
        Self::from_values(
            env::var("AVRO_CODEC").ok().as_deref(),
            env::var("AVRO_ZSTD_LEVEL").ok().as_deref(),
        )
    }

    fn from_values(codec: Option<&str>, zstd_level: Option<&str>) -> Result<Self> {
        let choice = codec
            .map(Self::parse)
            .transpose()?
            .unwrap_or(Self::Zstandard { level: 0 });
        match (choice, zstd_level) {
            (_, None) => Ok(choice),
            (Self::Zstandard { .. }, Some(level)) => Ok(Self::Zstandard {
                level: Self::parse_zstd_level(level)?,
            }),
            (_, Some(_)) => bail!("AVRO_ZSTD_LEVEL is set but AVRO_CODEC is not zstandard"),
        }
    }

    pub fn codec(self) -> Codec {
        match self {
            Self::Null => Codec::Null,
            Self::Deflate => Codec::Deflate,
            Self::Zstandard { level } => Codec::Zstandard(ZstandardSettings::new(level)),
        }
    }
}

/// Segment window used when `SEGMENT_SECONDS` is unset: 15 minutes, the
/// production setting and the on-chain recorder's default.
const DEFAULT_SEGMENT_SECONDS: u64 = 900;

/// `SEGMENT_SECONDS` (or `SEGMENT_INTERVAL_SECONDS`); unset means
/// [`DEFAULT_SEGMENT_SECONDS`].
pub fn parse_segment_duration_env() -> Result<Option<Duration>> {
    let Ok(value) = env::var("SEGMENT_SECONDS").or_else(|_| env::var("SEGMENT_INTERVAL_SECONDS"))
    else {
        return Ok(Some(Duration::from_secs(DEFAULT_SEGMENT_SECONDS)));
    };
    let secs: u64 = value.parse().context("invalid SEGMENT_SECONDS")?;
    if secs == 0 {
        bail!("SEGMENT_SECONDS must be greater than zero");
    }
    Ok(Some(Duration::from_secs(secs)))
}

pub(crate) fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

/// How often a recorder that images its own book checks whether one is due.
/// Far shorter than [`IMAGE_INTERVAL_NS`], so an image lands near its
/// boundary rather than up to a tick late.
pub(crate) const IMAGE_TICK: Duration = Duration::from_millis(100);

/// How often such a recorder images its book. A consumer that connects
/// mid-minute waits at most this long for a whole book, so replay seeds from
/// an image at or before any start time, and the live feed from the first one
/// after it. Binance's diff-depth recorder, Bybit and Kraken all record this
/// way.
pub(crate) const IMAGE_INTERVAL_NS: i64 = 60 * 1_000_000_000;

/// The first minute boundary after `now_ns`. Taken from the time the image
/// was written rather than the time it was due, so a recorder that falls
/// behind skips an image instead of writing a burst to catch up.
pub(crate) fn next_image_ns(now_ns: i64) -> i64 {
    now_ns - now_ns.rem_euclid(IMAGE_INTERVAL_NS) + IMAGE_INTERVAL_NS
}

/// Whether a recorder's background tick loop should emit wall-clock minute
/// images.
///
/// Always `true` in production. Disabled under `#[cfg(test)]` so short
/// fake-websocket recorder tests do not flake when the system clock happens to
/// cross a minute boundary mid-run; tests that cover minute-image emission
/// invoke `write_due_images` directly with deterministic timestamps.
pub(crate) const fn periodic_images_enabled() -> bool {
    !cfg!(test)
}

/// A venue-reported decimal string as a finite `f64`.
pub(crate) fn parse_decimal_f64(venue: &str, value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid {venue} {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite {venue} {field}: {value}");
    }
}

/// A venue-reported decimal string as a strictly positive finite `f64`.
pub(crate) fn parse_positive_decimal_f64(venue: &str, value: &str, field: &str) -> Result<f64> {
    let parsed = parse_decimal_f64(venue, value, field)?;
    if parsed <= 0.0 {
        bail!("{venue} {field} must be positive, got {parsed}");
    }
    Ok(parsed)
}

/// A venue-reported decimal string as a non-negative finite `f64`.
pub(crate) fn parse_non_negative_decimal_f64(venue: &str, value: &str, field: &str) -> Result<f64> {
    let parsed = parse_decimal_f64(venue, value, field)?;
    if parsed < 0.0 {
        bail!("{venue} {field} must be non-negative, got {parsed}");
    }
    Ok(parsed)
}

/// Parse a venue side token (`"BUY"`/`"buy"` or `"SELL"`/`"sell"`).
pub(crate) fn parse_buy_sell_side(venue: &str, raw: &str) -> Result<Side> {
    match raw.trim() {
        "BUY" | "buy" => Ok(Side::Buy),
        "SELL" | "sell" => Ok(Side::Sell),
        other if other.eq_ignore_ascii_case("buy") => Ok(Side::Buy),
        other if other.eq_ignore_ascii_case("sell") => Ok(Side::Sell),
        other => bail!("unsupported {venue} side {other:?}"),
    }
}

pub(crate) fn timestamp_ms_to_ns(venue: &str, value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("{venue} timestamp overflows nanoseconds: {value}"))
}

pub(crate) fn timestamp_us_to_ns(venue: &str, value: i64) -> Result<i64> {
    value
        .checked_mul(1_000)
        .ok_or_else(|| anyhow!("{venue} microsecond timestamp overflows nanoseconds: {value}"))
}

pub(crate) fn json_scalar_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null | JsonValue::Array(_) | JsonValue::Object(_) => value.to_string(),
    }
}

/// A nullable field, as every recording schema declares it: `["null", T]`.
pub(crate) fn optional_value(value: Option<Value>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(value)),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

/// A nullable `long`, as every recording schema declares it: `["null", "long"]`.
pub(crate) fn optional_long_value(value: Option<i64>) -> Value {
    optional_value(value.map(Value::Long))
}

/// A nullable `boolean`: `["null", "boolean"]`.
pub(crate) fn optional_bool_value(value: Option<bool>) -> Value {
    optional_value(value.map(Value::Boolean))
}

/// A nullable `string`, as every recording schema declares it: `["null", "string"]`.
pub(crate) fn optional_string_value(value: Option<String>) -> Value {
    optional_value(value.map(Value::String))
}

/// The recording schemas' side enums, whose symbols are `[Reserved0, Buy, Sell]`.
pub(crate) fn side_avro_enum(side: Side) -> Value {
    match side {
        Side::Buy => Value::Enum(1, "Buy".to_string()),
        Side::Sell => Value::Enum(2, "Sell".to_string()),
    }
}

/// A JSON string borrowed from the message when it has no escapes, as a
/// venue's prices, sizes, and topics never do. Deserializing a message
/// straight from its text into these, rather than through a
/// `serde_json::Value` into `String`s, spares two allocations per book level.
#[derive(Clone)]
pub struct WsStr<'a>(pub Cow<'a, str>);

impl std::ops::Deref for WsStr<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for WsStr<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WsStrVisitor;

        impl<'de> Visitor<'de> for WsStrVisitor {
            type Value = WsStr<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_borrowed_str<E: de::Error>(self, value: &'de str) -> Result<Self::Value, E> {
                Ok(WsStr(Cow::Borrowed(value)))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(WsStr(Cow::Owned(value.to_owned())))
            }

            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(WsStr(Cow::Owned(value)))
            }
        }

        deserializer.deserialize_str(WsStrVisitor)
    }
}

/// A book level sent as an array of strings, `[price, size, ...]`, read
/// without allocating: the first two entries are kept, borrowed, and the
/// rest are checked to be strings and skipped, so it accepts exactly what
/// `Vec<String>` does.
pub(crate) struct WsLevel<'a> {
    pub price: Option<WsStr<'a>>,
    pub size: Option<WsStr<'a>>,
}

impl<'de: 'a, 'a> Deserialize<'de> for WsLevel<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WsLevelVisitor;

        impl<'de> Visitor<'de> for WsLevelVisitor {
            type Value = WsLevel<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("an array of strings")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let price = seq.next_element()?;
                let size = if price.is_some() {
                    seq.next_element()?
                } else {
                    None
                };
                if size.is_some() {
                    while seq.next_element::<WsStr<'de>>()?.is_some() {}
                }
                Ok(WsLevel { price, size })
            }
        }

        deserializer.deserialize_seq(WsLevelVisitor)
    }
}

/// A field's raw JSON, `Some` whenever the key is present, `null` included,
/// as `serde_json::Value::get` reports it. Use with `#[serde(default, borrow,
/// deserialize_with = "raw_field")]` to route a message on a few fields
/// without building it.
pub(crate) fn raw_field<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(deserializer).map(Some)
}

/// A raw field as `Value::as_str` reads it: the string, or `None` for any
/// other JSON value.
pub(crate) fn raw_str(value: &RawValue) -> Option<Cow<'_, str>> {
    serde_json::from_str::<&str>(value.get())
        .map(Cow::Borrowed)
        .or_else(|_| serde_json::from_str::<String>(value.get()).map(Cow::Owned))
        .ok()
}

/// A raw field as `Value::as_bool` reads it.
pub(crate) fn raw_bool(value: &RawValue) -> Option<bool> {
    serde_json::from_str(value.get()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `WsLevel` accepts exactly the levels `Vec<String>` does, keeping the
    /// first two entries.
    #[test]
    fn a_ws_level_reads_what_a_vec_of_strings_reads() {
        for json in [
            r#"["1.5","2","0","3"]"#,
            r#"["1.5","2"]"#,
            r#"["1.5"]"#,
            r#"[]"#,
            r#"["1.5","2",3]"#,
            r#"["1.5",2]"#,
            r#"[1.5,"2"]"#,
            r#"["1\u002e5","2"]"#,
            r#""1.5""#,
            r#"{"price":"1.5"}"#,
        ] {
            let expected = serde_json::from_str::<Vec<String>>(json).ok();
            let actual = serde_json::from_str::<WsLevel>(json).ok().map(|level| {
                [level.price, level.size]
                    .into_iter()
                    .flatten()
                    .map(|entry| entry.0.into_owned())
                    .collect::<Vec<_>>()
            });
            let expected = expected.map(|entries| entries.into_iter().take(2).collect());
            assert_eq!(actual, expected, "{json}");
        }
    }

    /// A raw field is present when its key is, `null` included, as
    /// `Value::get` reports it.
    #[test]
    fn a_raw_field_is_present_whenever_its_key_is() {
        #[derive(serde::Deserialize)]
        struct Route<'a> {
            #[serde(default, borrow, deserialize_with = "raw_field")]
            op: Option<&'a RawValue>,
        }
        for json in [r#"{"op":null}"#, r#"{"op":"x"}"#, r#"{"op":1}"#, r#"{}"#] {
            let route: Route = serde_json::from_str(json).unwrap();
            let value: JsonValue = serde_json::from_str(json).unwrap();
            assert_eq!(route.op.is_some(), value.get("op").is_some(), "{json}");
            assert_eq!(
                route.op.and_then(raw_str).map(|s| s.into_owned()),
                value
                    .get("op")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                "{json}"
            );
        }
    }

    /// Every image lands on a minute boundary, whatever time it is taken at,
    /// so the recorders that write them agree on when one is due.
    #[test]
    fn images_fall_on_minute_boundaries() {
        assert_eq!(next_image_ns(0), IMAGE_INTERVAL_NS);
        assert_eq!(next_image_ns(IMAGE_INTERVAL_NS - 1), IMAGE_INTERVAL_NS);
        assert_eq!(next_image_ns(IMAGE_INTERVAL_NS), 2 * IMAGE_INTERVAL_NS);
        // A boundary passed long ago still gives the next one, not a backlog.
        assert_eq!(
            next_image_ns(10 * IMAGE_INTERVAL_NS + 1),
            11 * IMAGE_INTERVAL_NS
        );
    }

    /// systemd stops recorder units with SIGINT, and SIGTERM is the other
    /// usual stop. Each has to reach the recorder's loop, which then finalizes
    /// its files, rather than kill the process before it can.
    ///
    /// The signals go to the whole test process, so they would also stop any
    /// recorder another test is running. Recorder tests hold the environment
    /// lock while they run; holding it here keeps the signals out of them.
    #[test]
    fn a_stop_signal_reaches_the_recorder_loop_instead_of_killing_it() {
        crate::test_env::with_env(&[], || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut shutdown = ShutdownSignal::new().expect("signal handlers");
                for signal in ["-INT", "-TERM"] {
                    let status = {
                        let _guard = crate::test_env::spawning();
                        std::process::Command::new("kill")
                            .args([signal, &std::process::id().to_string()])
                            .status()
                            .expect("kill")
                    };
                    assert!(status.success());
                    tokio::time::timeout(Duration::from_secs(5), shutdown.recv())
                        .await
                        .unwrap_or_else(|_| panic!("{signal} did not reach the loop"));
                }
            });
        });
    }

    #[test]
    fn codec_names_are_case_and_alias_tolerant() {
        assert_eq!(
            AvroCodecChoice::parse(" ZSTD ").unwrap(),
            AvroCodecChoice::Zstandard { level: 0 }
        );
        assert_eq!(
            AvroCodecChoice::parse("Deflate").unwrap(),
            AvroCodecChoice::Deflate
        );
        assert!(AvroCodecChoice::parse("snappy").is_err());
    }

    #[test]
    fn zstd_level_applies_only_to_zstandard() {
        assert_eq!(
            AvroCodecChoice::from_values(None, None).unwrap(),
            AvroCodecChoice::Zstandard { level: 0 }
        );
        assert_eq!(
            AvroCodecChoice::from_values(Some("zstandard"), Some("19")).unwrap(),
            AvroCodecChoice::Zstandard { level: 19 }
        );
        assert_eq!(
            AvroCodecChoice::from_values(None, Some("19"))
                .unwrap()
                .codec(),
            Codec::Zstandard(ZstandardSettings::new(19))
        );
        for (codec, level) in [(None, "23"), (None, "high"), (Some("null"), "19")] {
            assert!(
                AvroCodecChoice::from_values(codec, Some(level)).is_err(),
                "{codec:?} {level}"
            );
        }
    }

    #[test]
    fn decimal_errors_name_the_venue() {
        let error = parse_decimal_f64("Bybit", "NaN", "price").unwrap_err();
        assert_eq!(error.to_string(), "invalid non-finite Bybit price: NaN");
        assert_eq!(parse_decimal_f64("OKX", "1.5", "size").unwrap(), 1.5);
    }
}
