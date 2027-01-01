//! Library entrypoint for the `signal_sampling` CLI.
//!
//! Downstream crates with custom signals can register them on a
//! [`SignalRegistry`] and call [`run_cli`] from a thin binary wrapper.

mod cli;
mod formatting;
mod lookaheads;
mod process;
mod profile;
mod run;
mod sample_output;
mod samplers;
mod trace;
mod util;

use anyhow::{Context, Result};
use cli::{Args, create_sample_output, create_temp_output_file, resolve_output_path};
use monte_config::SignalSamplingConfig;
use monte_core::build_info::{ExtensionBuildInfo, startup_line_with_extension};
use monte_signals::SignalRegistry;
use run::HistoricalSignalSamplingRun;
use sample_output::OutputFormat;
use std::io::Write as _;
use trace::HistoricalSignalTraceRun;

/// Short git commit hash (with `-dirty` suffix if workspace sources differ
/// from `HEAD`, or `unknown` outside a git checkout) of the `monte` repository
/// that `monte-signal-sampling` was built from.
pub const MONTE_GIT_COMMIT: &str = env!("MONTE_GIT_COMMIT");

/// Run the `signal_sampling` CLI using the provided [`SignalRegistry`].
///
/// The spec is validated against `registry.validation_registry()`, so any
/// custom signal types registered on `registry` are accepted alongside the
/// built-in signals.
pub fn run_cli(args: impl IntoIterator<Item = String>, registry: &SignalRegistry) -> Result<()> {
    run_cli_inner(args, registry, None)
}

/// Run the `signal_sampling` CLI with downstream extension build metadata,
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
    dotenvy::dotenv().ok();

    let args = Args::parse(args.into_iter())?;
    tracing::info!(
        "{}",
        startup_line_with_extension("signal_sampling", env!("MONTE_GIT_COMMIT"), extension)
    );
    let spec_json = args.read_spec()?;
    let validation = registry.validation_registry();
    let mut config = SignalSamplingConfig::from_json_with_registry(&spec_json, &validation)?;
    args.apply_format(&mut config);
    let output_path = resolve_output_path(args.output_path, &config)?;

    if !args.additional.is_empty() {
        anyhow::ensure!(
            !args.trace_json,
            "--also-sample cannot be combined with --trace-json"
        );
        return run::shared::write_shared(
            config,
            output_path,
            args.additional,
            args.format,
            args.market_data_root,
            registry,
        );
    }
    if args.trace_json {
        let mut run = HistoricalSignalTraceRun::new_with_registry(
            config,
            args.market_data_root,
            args.viewer_instruments,
            registry,
        )?;
        let output = run.run_json(args.book_depth, args.viewer_instrument_depths)?;
        let (mut file, guard) = create_temp_output_file(&output_path)?;
        file.write_all(output.as_bytes())
            .with_context(|| format!("failed to write {}", output_path.display()))?;
        file.flush()
            .with_context(|| format!("failed to write {}", output_path.display()))?;
        drop(file);
        guard.persist(&output_path)?;
    } else {
        let format = OutputFormat::from_config(&config)?;
        let mut run = HistoricalSignalSamplingRun::new_with_registry(
            config,
            args.market_data_root,
            registry,
        )?;
        let mut output = create_sample_output(&output_path, format)?;
        run.write_samples(output.sink())?;
        output.finish()?;
        output.persist()?;
        #[cfg(feature = "profiling")]
        if let Some(summary) = run.profiling_summary() {
            eprintln!("{summary}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
