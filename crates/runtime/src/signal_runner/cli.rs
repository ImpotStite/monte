use monte_market_data::nats_auth::{parse_nats_url, redact_nats_url};
use std::env;
use std::fmt;
use std::path::PathBuf;

use super::SignalRunnerError;

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_STATUS_EVERY_MESSAGES: u64 = 1_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CliArgs {
    pub(super) config_path: PathBuf,
    pub(super) secrets_env_path: Option<PathBuf>,
    pub(super) validate_only: bool,
    pub(super) nats_url_override: Option<String>,
    pub(super) allow_unauthenticated_nats: bool,
    pub(super) subjects: Vec<String>,
    pub(super) max_packets: Option<u64>,
    pub(super) max_messages: Option<u64>,
    pub(super) status_every_messages: u64,
    pub(super) busy_poll: bool,
    pub(super) pin_cpu: Option<usize>,
}

/// Resolved NATS endpoint after loading any `--secrets-env` file.
/// `Debug` is written out manually to redact credentials in `nats_addr`.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct ResolvedNatsEndpoint {
    pub(super) nats_label: String,
    pub(super) nats_addr: String,
}

impl fmt::Debug for ResolvedNatsEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedNatsEndpoint")
            .field("nats_label", &self.nats_label)
            .field("nats_addr", &redact_nats_url(&self.nats_addr))
            .finish()
    }
}

impl CliArgs {
    pub(super) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, SignalRunnerError> {
        let mut config_path = None;
        let mut secrets_env_path = None;
        let mut validate_only = false;
        let mut nats_url_override = None;
        let mut allow_unauthenticated_nats = false;
        let mut subjects = Vec::new();
        let mut max_packets = None;
        let mut max_messages = None;
        let mut status_every_messages = DEFAULT_STATUS_EVERY_MESSAGES;
        let mut busy_poll = false;
        let mut pin_cpu = None;
        let mut args = args.into_iter();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--config" => {
                    config_path = Some(PathBuf::from(next_value(&mut args, "--config")?));
                }
                "--secrets-env" | "--env-file" => {
                    secrets_env_path = Some(PathBuf::from(next_value(&mut args, &arg)?));
                }
                "--validate-only" => validate_only = true,
                "--nats-url" | "--nats-addr" => {
                    nats_url_override = Some(next_value(&mut args, &arg)?);
                }
                "--allow-unauthenticated-nats" => allow_unauthenticated_nats = true,
                "--subject" => {
                    subjects.push(next_value(&mut args, "--subject")?);
                }
                "--max-packets" => {
                    let raw = next_value(&mut args, "--max-packets")?;
                    max_packets = Some(parse_u64(&raw, "--max-packets")?);
                }
                "--max-messages" => {
                    let raw = next_value(&mut args, "--max-messages")?;
                    max_messages = Some(parse_u64(&raw, "--max-messages")?);
                }
                "--status-every-messages" => {
                    let raw = next_value(&mut args, "--status-every-messages")?;
                    status_every_messages = parse_u64(&raw, "--status-every-messages")?;
                }
                "--busy-poll" => busy_poll = true,
                "--pin-cpu" => {
                    let raw = next_value(&mut args, "--pin-cpu")?;
                    pin_cpu = Some(raw.parse::<usize>().map_err(|_| {
                        SignalRunnerError::Usage("--pin-cpu requires a CPU number".to_owned())
                    })?);
                }
                "--help" | "-h" => return Err(SignalRunnerError::Usage(usage().to_owned())),
                unknown => {
                    return Err(SignalRunnerError::Usage(format!(
                        "unknown argument {unknown}\n{}",
                        usage()
                    )));
                }
            }
        }

        let config_path = config_path.ok_or_else(|| {
            SignalRunnerError::Usage(format!("missing --config <PATH>\n{}", usage()))
        })?;

        Ok(Self {
            config_path,
            secrets_env_path,
            validate_only,
            nats_url_override,
            allow_unauthenticated_nats,
            subjects,
            max_packets,
            max_messages,
            status_every_messages,
            busy_poll,
            pin_cpu,
        })
    }

    /// Resolve `--nats-url` / `NATS_URL` / `NATS_ADDR` and enforce credential
    /// policy unless `--allow-unauthenticated-nats` is set.
    pub(super) fn resolve_nats(&self) -> Result<ResolvedNatsEndpoint, SignalRunnerError> {
        let raw_url = self
            .nats_url_override
            .clone()
            .or_else(|| env::var("NATS_URL").ok())
            .or_else(|| env::var("NATS_ADDR").ok())
            .unwrap_or_else(|| DEFAULT_NATS_URL.to_owned());
        resolve_nats_url(&raw_url, self.allow_unauthenticated_nats)
    }
}

pub(super) fn resolve_nats_url(
    raw_url: &str,
    allow_unauthenticated_nats: bool,
) -> Result<ResolvedNatsEndpoint, SignalRunnerError> {
    let parsed = parse_nats_url(raw_url).map_err(|error| {
        SignalRunnerError::Usage(format!(
            "invalid NATS address {}: {error}",
            redact_nats_url(raw_url)
        ))
    })?;
    if !allow_unauthenticated_nats {
        let has_auth = parsed
            .auth()
            .map_err(|error| {
                SignalRunnerError::Usage(format!(
                    "invalid NATS credentials in {}: {error}",
                    parsed.redacted()
                ))
            })?
            .is_some();
        if !has_auth {
            return Err(SignalRunnerError::Usage(
                "monte_signal_runner requires credentials in NATS_URL \
                 (nats://user:pass@host:port or nats://token@host:port); \
                 pass --allow-unauthenticated-nats to override"
                    .to_owned(),
            ));
        }
    }
    Ok(ResolvedNatsEndpoint {
        nats_label: parsed.redacted(),
        nats_addr: parsed.address(),
    })
}

fn next_value(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> Result<String, SignalRunnerError> {
    args.next()
        .ok_or_else(|| SignalRunnerError::Usage(format!("{flag} requires a value")))
}

fn parse_u64(raw: &str, flag: &str) -> Result<u64, SignalRunnerError> {
    raw.parse::<u64>()
        .map_err(|_| SignalRunnerError::Usage(format!("{flag} requires an unsigned integer")))
}

pub(super) fn usage() -> &'static str {
    "usage: monte_signal_runner --config <SIGNAL_RUNNER_JSON> [--validate-only] \
     [--secrets-env PATH] [--nats-url URL] [--allow-unauthenticated-nats] \
     [--subject SUBJECT]... [--max-packets N] [--max-messages N] \
     [--status-every-messages N] [--busy-poll] [--pin-cpu CPU]"
}
