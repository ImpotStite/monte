use anyhow::{Context, Result, anyhow, bail};
use monte_market_data::nats_auth::redact_nats_url;
use std::env;
use std::net::{SocketAddr, ToSocketAddrs};

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8787";
const DEFAULT_NATS_ADDR: &str = "127.0.0.1:4222";
const DEFAULT_SUBJECT: &str = "md.*.*.*";
const DEFAULT_STRATEGY_SUBJECTS: &[&str] = &["strategy.*.status", "strategy.*.log"];
const DEFAULT_BOOK_DEPTH: usize = 50;

/// `Debug` is written out to redact `nats_addr`, which carries the NATS
/// credentials, and `control_token`.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ViewerConfig {
    pub(crate) bind_addr: String,
    pub(crate) nats_addr: String,
    pub(crate) nats_label: String,
    pub(crate) subjects: Vec<String>,
    pub(crate) strategy_subjects: Vec<String>,
    pub(crate) book_depth: usize,
    pub(crate) allowed_origins: Vec<String>,
    /// Serve the page from the source tree on every load, for UI development.
    pub(crate) ui_from_source: bool,
    /// Refuse strategy control requests, so a viewer on a production NATS
    /// cannot change a live strategy.
    pub(crate) read_only: bool,
    /// Shared secret required in the `X-Control-Token` header on
    /// `POST /strategy-control`. When unset on a loopback non-read-only launch,
    /// startup generates a random per-launch token.
    pub(crate) control_token: Option<String>,
    /// Whether `control_token` may be embedded in the served HTML page for
    /// same-origin browser use. True only for auto-generated loopback tokens;
    /// false for explicitly configured tokens so `GET /` cannot leak them.
    pub(crate) embed_control_token: bool,
    /// Optional default query string to redirect bare `/` requests to (for
    /// example, to pre-open specific ladders and charts in a local sandbox).
    pub(crate) default_query: Option<String>,
    pub(crate) show_help: bool,
}

impl std::fmt::Debug for ViewerConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ViewerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("nats_addr", &redact_nats_url(&self.nats_addr))
            .field("nats_label", &self.nats_label)
            .field("subjects", &self.subjects)
            .field("strategy_subjects", &self.strategy_subjects)
            .field("book_depth", &self.book_depth)
            .field("allowed_origins", &self.allowed_origins)
            .field("ui_from_source", &self.ui_from_source)
            .field("read_only", &self.read_only)
            .field("control_token", &self.control_token.as_ref().map(|_| "***"))
            .field("embed_control_token", &self.embed_control_token)
            .field("default_query", &self.default_query)
            .field("show_help", &self.show_help)
            .finish()
    }
}

impl ViewerConfig {
    fn set_nats_url(&mut self, url: &str) -> Result<()> {
        self.nats_addr = nats_addr_from_url(url)?;
        self.nats_label = redact_nats_url(url);
        Ok(())
    }

    pub(crate) fn from_env_and_args(args: impl IntoIterator<Item = String>) -> Result<Self> {
        reject_renamed_env()?;
        Self::from_lookup_and_args(|name| env::var(name).ok(), args)
    }

    pub(crate) fn from_lookup_and_args(
        lookup: impl Fn(&str) -> Option<String>,
        args: impl IntoIterator<Item = String>,
    ) -> Result<Self> {
        let mut config = Self {
            bind_addr: lookup("LIVE_VIEWER_BIND").unwrap_or_else(|| DEFAULT_BIND_ADDR.to_owned()),
            nats_label: lookup("NATS_URL")
                .or_else(|| lookup("NATS_ADDR"))
                .unwrap_or_else(|| DEFAULT_NATS_ADDR.to_owned()),
            nats_addr: String::new(),
            subjects: parse_csv_value(lookup("LIVE_VIEWER_SUBJECTS"))
                .unwrap_or_else(|| vec![DEFAULT_SUBJECT.to_owned()]),
            strategy_subjects: parse_csv_value(lookup("LIVE_VIEWER_STRATEGY_SUBJECTS"))
                .unwrap_or_else(|| {
                    DEFAULT_STRATEGY_SUBJECTS
                        .iter()
                        .map(|subject| (*subject).to_owned())
                        .collect()
                }),
            book_depth: lookup("LIVE_VIEWER_BOOK_DEPTH")
                .map(|value| parse_book_depth(&value))
                .transpose()?
                .unwrap_or(DEFAULT_BOOK_DEPTH),
            read_only: lookup("LIVE_VIEWER_READ_ONLY")
                .map(|value| parse_bool_env("LIVE_VIEWER_READ_ONLY", &value))
                .transpose()?
                .unwrap_or(false),
            control_token: lookup("LIVE_VIEWER_CONTROL_TOKEN")
                .map(|value| parse_control_token(&value))
                .transpose()?,
            embed_control_token: false,
            allowed_origins: parse_csv_value(lookup("LIVE_VIEWER_ALLOWED_ORIGINS"))
                .unwrap_or_default(),
            ui_from_source: false,
            default_query: lookup("LIVE_VIEWER_DEFAULT_QUERY")
                .map(|value| parse_default_query(&value))
                .transpose()?
                .flatten(),
            show_help: false,
        };
        config.set_nats_url(&config.nats_label.clone())?;

        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--bind" => {
                    config.bind_addr = next_arg(&mut args, "--bind")?;
                }
                "--nats-url" | "--nats-addr" => {
                    config.nats_label = next_arg(&mut args, arg.as_str())?;
                    config.set_nats_url(&config.nats_label.clone())?;
                }
                "--subject" => {
                    config.subjects.push(next_arg(&mut args, "--subject")?);
                }
                "--strategy-subject" => {
                    config
                        .strategy_subjects
                        .push(next_arg(&mut args, "--strategy-subject")?);
                }
                "--clear-subjects" => {
                    config.subjects.clear();
                }
                "--clear-strategy-subjects" => {
                    config.strategy_subjects.clear();
                }
                "--book-depth" => {
                    config.book_depth = parse_book_depth(&next_arg(&mut args, "--book-depth")?)?;
                }
                "--allowed-origin" => {
                    config
                        .allowed_origins
                        .push(next_arg(&mut args, "--allowed-origin")?);
                }
                "--ui-from-source" => {
                    config.ui_from_source = true;
                }
                "--read-only" => {
                    config.read_only = true;
                }
                "--control-token" => {
                    config.control_token = Some(parse_control_token(&next_arg(
                        &mut args,
                        "--control-token",
                    )?)?);
                }
                "--default-query" => {
                    config.default_query =
                        parse_default_query(&next_arg(&mut args, "--default-query")?)?;
                }
                "--help" | "-h" => {
                    config.show_help = true;
                }
                unknown => {
                    bail!("unknown argument {unknown}\n{}", usage());
                }
            }
        }
        if !config.show_help {
            if config.subjects.is_empty() {
                bail!("at least one --subject is required");
            }
            if !config.read_only && config.control_token.is_none() {
                if !is_loopback_bind(&config.bind_addr)? {
                    bail!(
                        "refusing to bind {} without --read-only (LIVE_VIEWER_READ_ONLY) or --control-token (LIVE_VIEWER_CONTROL_TOKEN)",
                        config.bind_addr
                    );
                }
                config.control_token = Some(generate_control_token()?);
                config.embed_control_token = true;
            }
        }
        Ok(config)
    }
}

/// The variables were `MARKET_DATA_VIEWER_*` before the viewer was renamed.
/// Ignoring an old one would quietly fall back to a default, such as no
/// allowed origins, so a stale env file fails at startup instead.
fn reject_renamed_env() -> Result<()> {
    if let Some((name, _)) = env::vars().find(|(name, _)| name.starts_with("MARKET_DATA_VIEWER_")) {
        let renamed = name.replacen("MARKET_DATA_VIEWER_", "LIVE_VIEWER_", 1);
        bail!("{name} was renamed to {renamed}");
    }
    Ok(())
}

fn parse_csv_value(raw: Option<String>) -> Option<Vec<String>> {
    raw.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>()
    })
    .filter(|items| !items.is_empty())
}

fn next_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String> {
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn parse_book_depth(value: &str) -> Result<usize> {
    let depth = value
        .parse::<usize>()
        .with_context(|| format!("invalid book depth {value}"))?;
    if depth == 0 {
        bail!("book depth must be positive");
    }
    Ok(depth)
}

fn parse_bool_env(name: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "" | "0" | "false" | "no" => Ok(false),
        _ => bail!("invalid {name} value {value:?}; expected true or false"),
    }
}

fn parse_control_token(value: &str) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("control token must be non-empty");
    }
    if trimmed.contains('\r') || trimmed.contains('\n') {
        bail!("control token must not contain CR or LF");
    }
    Ok(trimmed.to_owned())
}

fn generate_control_token() -> Result<String> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).context("failed to generate control token")?;
    Ok(hex::encode(bytes))
}

pub(crate) fn is_loopback_bind(bind_addr: &str) -> Result<bool> {
    if let Ok(addr) = bind_addr.parse::<SocketAddr>() {
        return Ok(addr.ip().is_loopback());
    }
    let addrs: Vec<SocketAddr> = bind_addr
        .to_socket_addrs()
        .with_context(|| format!("invalid bind address {bind_addr}"))?
        .collect();
    Ok(!addrs.is_empty() && addrs.iter().all(|addr| addr.ip().is_loopback()))
}

/// Credentials stay on the address for `CONNECT`; the label, which the
/// viewer prints and serves to the browser, has them redacted.
fn nats_addr_from_url(value: &str) -> Result<String> {
    if value.trim().is_empty() {
        bail!("NATS address must be non-empty");
    }
    monte_market_data::live_publish::nats_addr_from_url(value)
        .map_err(|error| anyhow!("invalid NATS address {}: {error}", redact_nats_url(value)))
}

fn parse_default_query(value: &str) -> Result<Option<String>> {
    let trimmed = value.trim().trim_start_matches('?');
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.contains('\r') || trimmed.contains('\n') {
        bail!("default query must not contain CR or LF");
    }
    Ok(Some(trimmed.to_owned()))
}

pub(crate) fn usage() -> &'static str {
    "usage: live_viewer [--bind HOST:PORT] [--nats-url nats://HOST:PORT] [--clear-subjects] [--subject SUBJECT] [--clear-strategy-subjects] [--strategy-subject SUBJECT] [--book-depth N] [--allowed-origin ORIGIN] [--ui-from-source] [--read-only] [--control-token TOKEN] [--default-query QUERY]"
}
