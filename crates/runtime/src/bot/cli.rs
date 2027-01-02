use std::env;
use std::fmt;
use std::path::PathBuf;

use monte_market_data::nats_auth::{parse_nats_url, redact_nats_url};
use monte_strategy::StrategyMode;

use super::CliError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CliArgs {
    pub(super) config_path: PathBuf,
    pub(super) strategy_path: PathBuf,
    pub(super) secrets_env_path: Option<PathBuf>,
    /// `--output-dir`: where a live or shadow run writes its files. Unset means
    /// `/data/post_trade/<strategy name>`.
    pub(super) output_dir: Option<PathBuf>,
    pub(super) mode: CliMode,
    pub(super) prod_strategy_id: u64,
}

impl CliArgs {
    pub(super) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, CliError> {
        let mut config_path = None;
        let mut strategy_path = None;
        let mut secrets_env_path = None;
        let mut output_dir = None;
        let mut mode = None;
        let mut prod_strategy_id = 0;
        let mut nats_label = env::var("NATS_URL")
            .or_else(|_| env::var("NATS_ADDR"))
            .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned());
        let mut subjects = Vec::new();
        let mut max_messages = None;
        let mut status_every_messages = 1_000;
        let mut strategy_status_subject = None;
        let mut strategy_control_subject = None;
        let mut initial_strategy_mode = Some(StrategyMode::Stopped);
        let mut busy_poll = false;
        let mut pin_cpu = None;
        let mut allow_unauthenticated_nats = false;
        let mut sim_config_path = None;
        let mut disable_kuru2_reconcile = false;
        let mut args = args.into_iter();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--config" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage("--config requires a path".to_owned()));
                    };
                    config_path = Some(PathBuf::from(path));
                }
                "--strategy" | "--strategy-json" => {
                    strategy_path = Some(PathBuf::from(next_cli_value(&mut args, arg.as_str())?));
                }
                "--secrets-env" | "--env-file" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage(format!("{arg} requires a path")));
                    };
                    secrets_env_path = Some(PathBuf::from(path));
                }
                "--prod-strategy-id" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        ));
                    };
                    prod_strategy_id = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--nats-url" | "--nats-addr" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(format!(
                            "{arg} requires a URL or host:port"
                        )));
                    };
                    nats_label = value;
                }
                "--allow-unauthenticated-nats" => allow_unauthenticated_nats = true,
                "--disable-kuru2-reconcile" => disable_kuru2_reconcile = true,
                "--subject" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage("--subject requires a subject".to_owned()));
                    };
                    subjects.push(value);
                }
                "--clear-subjects" => subjects.clear(),
                "--max-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--max-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    max_messages = Some(value.parse::<u64>().map_err(|_| {
                        CliError::Usage("--max-messages requires an unsigned integer".to_owned())
                    })?);
                }
                "--status-every-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    status_every_messages = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--strategy-status-subject" => {
                    strategy_status_subject =
                        Some(next_cli_value(&mut args, "--strategy-status-subject")?);
                }
                "--strategy-control-subject" => {
                    strategy_control_subject =
                        Some(next_cli_value(&mut args, "--strategy-control-subject")?);
                }
                "--output-dir" => {
                    output_dir = Some(PathBuf::from(next_cli_value(&mut args, "--output-dir")?));
                }
                "--initial-strategy-mode" => {
                    let value = next_cli_value(&mut args, "--initial-strategy-mode")?;
                    initial_strategy_mode = Some(parse_initial_strategy_mode(&value)?);
                }
                "--busy-poll" => busy_poll = true,
                "--pin-cpu" => {
                    let value = next_cli_value(&mut args, "--pin-cpu")?;
                    pin_cpu = Some(value.parse::<usize>().map_err(|_| {
                        CliError::Usage("--pin-cpu requires a CPU number".to_owned())
                    })?);
                }
                "--validate-only" => set_mode(&mut mode, CliMode::ValidateOnly)?,
                "--dry-run" => set_mode(&mut mode, CliMode::DryRun)?,
                "--shadow-live" => set_mode(
                    &mut mode,
                    CliMode::ShadowLive(ShadowLiveSettings::default()),
                )?,
                "--live-sim" => set_mode(
                    &mut mode,
                    CliMode::LiveSim {
                        settings: ShadowLiveSettings::default(),
                        sim_config: None,
                    },
                )?,
                "--live" => set_mode(&mut mode, CliMode::Live(ShadowLiveSettings::default()))?,
                "--sim-config" => {
                    sim_config_path =
                        Some(PathBuf::from(next_cli_value(&mut args, "--sim-config")?));
                }
                "--help" | "-h" => return Err(CliError::Usage(usage().to_owned())),
                unknown => {
                    return Err(CliError::Usage(format!(
                        "unknown argument {unknown}\n{}",
                        usage()
                    )));
                }
            }
        }

        if sim_config_path.is_some() && !matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--sim-config requires --live-sim".to_owned(),
            ));
        }
        if prod_strategy_id != 0 && matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--prod-strategy-id must be 0 in --live-sim".to_owned(),
            ));
        }

        if sim_config_path.is_none() && matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--live-sim requires --sim-config PATH with submit and cancel latencies".to_owned(),
            ));
        }

        if matches!(
            mode,
            Some(CliMode::ShadowLive(_) | CliMode::LiveSim { .. } | CliMode::Live(_))
        ) {
            // The label is printed; the address keeps the credentials.
            let parsed_nats = parse_nats_url(&nats_label).map_err(|error| {
                CliError::Usage(format!(
                    "invalid NATS address {}: {error}",
                    redact_nats_url(&nats_label)
                ))
            })?;
            if matches!(mode, Some(CliMode::Live(_))) && !allow_unauthenticated_nats {
                let has_auth = parsed_nats
                    .auth()
                    .map_err(|error| {
                        CliError::Usage(format!(
                            "invalid NATS credentials in {}: {error}",
                            parsed_nats.redacted()
                        ))
                    })?
                    .is_some();
                if !has_auth {
                    return Err(CliError::Usage(
                        "--live requires credentials in NATS_URL (nats://user:pass@host:port or \
                         nats://token@host:port); pass --allow-unauthenticated-nats to override"
                            .to_owned(),
                    ));
                }
            }
            let nats_addr = parsed_nats.address();
            let nats_label = parsed_nats.redacted();
            let settings = ShadowLiveSettings {
                nats_label,
                nats_addr,
                subjects,
                max_messages,
                status_every_messages,
                strategy_status_subject,
                strategy_control_subject,
                initial_strategy_mode,
                busy_poll,
                pin_cpu,
                disable_kuru2_reconcile,
            };
            mode = Some(match mode {
                Some(CliMode::ShadowLive(_)) => CliMode::ShadowLive(settings),
                Some(CliMode::LiveSim { .. }) => CliMode::LiveSim {
                    settings,
                    sim_config: sim_config_path,
                },
                Some(CliMode::Live(_)) => CliMode::Live(settings),
                other => other.expect("live mode checked above"),
            });
        }

        Ok(Self {
            config_path: config_path
                .ok_or_else(|| CliError::Usage(format!("missing --config <PATH>\n{}", usage())))?,
            strategy_path: strategy_path.ok_or_else(|| {
                CliError::Usage(format!("missing --strategy <PATH>\n{}", usage()))
            })?,
            secrets_env_path,
            output_dir,
            mode: mode.ok_or_else(|| {
                CliError::Usage(format!(
                    "choose exactly one mode: --validate-only, --dry-run, --shadow-live, --live-sim, or --live\n{}",
                    usage()
                ))
            })?,
            prod_strategy_id,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CliMode {
    ValidateOnly,
    DryRun,
    ShadowLive(ShadowLiveSettings),
    LiveSim {
        settings: ShadowLiveSettings,
        sim_config: Option<PathBuf>,
    },
    Live(ShadowLiveSettings),
}

impl CliMode {
    /// The execution mode's name if it runs the strategy, else `None`.
    pub(super) fn runs_strategy_as(&self) -> Option<&'static str> {
        match self {
            Self::ValidateOnly | Self::DryRun => None,
            Self::ShadowLive(_) => Some("shadow-live"),
            Self::LiveSim { .. } => Some("live-sim"),
            Self::Live(_) => Some("live"),
        }
    }
}

/// `Debug` is written out to redact `nats_addr`, which carries the NATS
/// credentials.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct ShadowLiveSettings {
    pub(super) nats_label: String,
    pub(super) nats_addr: String,
    pub(super) subjects: Vec<String>,
    pub(super) max_messages: Option<u64>,
    pub(super) status_every_messages: u64,
    pub(super) strategy_status_subject: Option<String>,
    pub(super) strategy_control_subject: Option<String>,
    pub(super) initial_strategy_mode: Option<StrategyMode>,
    /// `--busy-poll`: wait for market data by spinning on the socket instead
    /// of sleeping in the kernel. Costs a whole core.
    pub(super) busy_poll: bool,
    /// `--pin-cpu`: the CPU the loop's thread runs on.
    pub(super) pin_cpu: Option<usize>,
    /// `--disable-kuru2-reconcile`: skip KURU2 periodic in-run reconciliation
    /// against `RECONCILE_RPC_URL`.
    pub(super) disable_kuru2_reconcile: bool,
}

impl fmt::Debug for ShadowLiveSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShadowLiveSettings")
            .field("nats_label", &self.nats_label)
            .field("nats_addr", &redact_nats_url(&self.nats_addr))
            .field("subjects", &self.subjects)
            .field("max_messages", &self.max_messages)
            .field("status_every_messages", &self.status_every_messages)
            .field("strategy_status_subject", &self.strategy_status_subject)
            .field("strategy_control_subject", &self.strategy_control_subject)
            .field("initial_strategy_mode", &self.initial_strategy_mode)
            .field("busy_poll", &self.busy_poll)
            .field("pin_cpu", &self.pin_cpu)
            .field("disable_kuru2_reconcile", &self.disable_kuru2_reconcile)
            .finish()
    }
}

fn set_mode(mode: &mut Option<CliMode>, next: CliMode) -> Result<(), CliError> {
    if mode.replace(next).is_some() {
        return Err(CliError::Usage(
            "choose only one mode: --validate-only, --dry-run, --shadow-live, --live-sim, or --live"
                .to_owned(),
        ));
    }
    Ok(())
}

fn next_cli_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, CliError> {
    args.next()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

fn parse_initial_strategy_mode(value: &str) -> Result<StrategyMode, CliError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "normal" => Ok(StrategyMode::Normal),
        "reduceposition" | "reduce_position" | "reduce-position" => {
            Ok(StrategyMode::ReducePosition)
        }
        "stopped" => Ok(StrategyMode::Stopped),
        _ => Err(CliError::Usage(format!(
            "--initial-strategy-mode must be Normal, ReducePosition, or Stopped; got {value}"
        ))),
    }
}

fn usage() -> &'static str {
    "usage: monte_bot --config <RUNTIME_JSON> --strategy <STRATEGY_JSON> [--secrets-env PATH] [--prod-strategy-id ID] (--validate-only | --dry-run | --shadow-live | --live-sim --sim-config PATH | --live [--nats-url URL] [--allow-unauthenticated-nats] [--disable-kuru2-reconcile] [--subject SUBJECT]... [--max-messages N] [--initial-strategy-mode MODE] [--strategy-status-subject SUBJECT] [--strategy-control-subject SUBJECT] [--output-dir DIR] [--busy-poll] [--pin-cpu CPU])"
}
