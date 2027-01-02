//! Library entrypoint for the `strategy_simulation` CLI.
//!
//! Downstream crates with custom signals can register them on a
//! [`SignalRegistry`] and call [`run_cli`] from a thin binary wrapper.

mod batch;
mod cli;
mod csv;
mod event_groups;
mod feed_silence;
mod gas;
mod handler;
mod holder_rewards;
mod idle_cases;
mod lookahead;
mod maker_rewards;
mod order_instruments;
mod order_quota;
mod output;
mod pnl_periods;
mod pnl_warnings;
mod profile;
mod records;
mod run;
mod settlement;
mod spec;
mod summary;
mod venue_stream;

pub(crate) use spec::{
    FeeBpsSpec, LevelQueueModelSpec, build_order_rules, resolve_fees_for_instruments,
    validate_order_size_inputs,
};

use anyhow::Result;
use cli::CliArgs;
use monte_core::build_info::{ExtensionBuildInfo, startup_line_with_extension};
use monte_signals::SignalRegistry;
use run::run_simulation;
use spec::SimulationSpec;

/// Run the `strategy_simulation` CLI using the provided [`SignalRegistry`].
///
/// Strategy configs are validated against `registry.validation_registry()`, so
/// any custom signal types registered on `registry` are accepted alongside the
/// built-in signals.
pub fn run_cli(args: impl IntoIterator<Item = String>, registry: &SignalRegistry) -> Result<()> {
    run_cli_inner(args, registry, None)
}

/// Run the `strategy_simulation` CLI with downstream extension build metadata,
/// included in the startup version line logged to stderr.
pub fn run_cli_with_extension(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: ExtensionBuildInfo<'_>,
) -> Result<()> {
    run_cli_inner(args, registry, Some(extension))
}

fn run_cli_inner(
    args: impl IntoIterator<Item = String>,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<()> {
    monte_core::logging::init();
    let args = CliArgs::parse(args)?;
    #[cfg(not(feature = "profiling"))]
    if args.profile {
        anyhow::bail!("--profile requires building strategy_simulation with --features profiling");
    }
    tracing::info!(
        "{}",
        startup_line_with_extension("strategy_simulation", env!("MONTE_GIT_COMMIT"), extension)
    );
    let validation = registry.validation_registry();
    let spec = SimulationSpec::from_path_with_registry(&args.config_path, &validation)?;
    let include_yield = spec.include_yield;
    let summary = run_simulation(spec, args.profile, registry)?;
    pnl_warnings::warn(include_yield, &summary);
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}
