use anyhow::{Context, Result, bail};
use dotenvy::dotenv;
use monte_market_data::avro_files::{
    AvroFileWindow, ROW_TIMESTAMP_FIELDS, finalize_avro_file, first_avro_timestamp_ns,
    last_avro_timestamp_ns, parse_avro_file_name, recover_unfinalized_avro_file,
    require_segment_spool,
};
use monte_market_data::recorder_common::{AvroCodecChoice, env_var_any};
use std::{
    collections::HashSet,
    env, fs,
    path::{Path, PathBuf},
};

fn main() -> Result<()> {
    monte_core::logging::init();
    dotenv().ok();
    let args = Args::parse(env::args().skip(1))?;
    if args.apply && matches!(args.mode, Mode::StopFromLastRecord) {
        require_segment_spool()?;
    }
    let mut stats = Stats::default();

    for path in avro_files(&args.root)? {
        stats.seen += 1;
        if args.skip_open.contains(&path) {
            stats.skipped_open += 1;
            continue;
        }
        let Some(name) = parse_avro_file_name(&path) else {
            stats.skipped_name += 1;
            continue;
        };
        if args.unfinalized_only {
            recover(&path, &name, &args, &mut stats);
            continue;
        }
        let Some(target) = target_path(&path, &name, args.mode, &mut stats)? else {
            continue;
        };
        if target == path {
            stats.already_final += 1;
            continue;
        }
        if target.exists() {
            eprintln!(
                "skip target exists: {} -> {}",
                path.display(),
                target.display()
            );
            stats.skipped_target_exists += 1;
            continue;
        }
        if args.apply {
            match args.mode {
                Mode::StopFromLastRecord => {
                    finalize_avro_file(&path, name.start_ns, ROW_TIMESTAMP_FIELDS)?;
                }
                Mode::StartFromFirstRecord => {
                    fs::rename(&path, &target).with_context(|| {
                        format!(
                            "failed to rename {} -> {}",
                            path.display(),
                            target.display()
                        )
                    })?;
                }
            }
            println!("renamed {} -> {}", path.display(), target.display());
        } else {
            println!("would rename {} -> {}", path.display(), target.display());
        }
        stats.renamed += 1;
    }

    println!(
        "summary seen={} renamed={} removed_empty={} failed={} already_final={} skipped_open={} skipped_name={} skipped_missing_stop={} skipped_empty={} skipped_target_exists={}",
        stats.seen,
        stats.renamed,
        stats.removed_empty,
        stats.failed,
        stats.already_final,
        stats.skipped_open,
        stats.skipped_name,
        stats.skipped_missing_stop,
        stats.skipped_empty,
        stats.skipped_target_exists
    );
    if stats.failed > 0 {
        bail!("{} files could not be recovered", stats.failed);
    }
    Ok(())
}

/// `--unfinalized-only`: finalize a file a run left named only for its start,
/// keeping its readable rows when the last block is torn. Files already named
/// for a stop are left alone, so registered and uploaded segments are never
/// renamed. A file that cannot be recovered is reported and skipped.
fn recover(path: &Path, name: &AvroFileWindow, args: &Args, stats: &mut Stats) {
    if name.stop_ns.is_some() {
        stats.already_final += 1;
        return;
    }
    if !args.apply {
        println!("would recover {}", path.display());
        stats.renamed += 1;
        return;
    }
    match recover_unfinalized_avro_file(path, name.start_ns, args.codec) {
        Ok(Some(finalized)) => {
            println!("recovered {} -> {}", path.display(), finalized.display());
            stats.renamed += 1;
        }
        Ok(None) => {
            println!("removed {}: no readable rows", path.display());
            stats.removed_empty += 1;
        }
        Err(error) => {
            eprintln!("could not recover {}: {error:#}", path.display());
            stats.failed += 1;
        }
    }
}

struct Args {
    root: PathBuf,
    apply: bool,
    skip_open: HashSet<PathBuf>,
    mode: Mode,
    /// Only finalize files named for their start alone (see [`recover`]).
    unfinalized_only: bool,
    /// For a torn file rewritten without its tail (`AVRO_CODEC`).
    codec: apache_avro::Codec,
}

impl Args {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self> {
        let mut root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"]).map(PathBuf::from);
        let mut apply = false;
        let mut dry_run = false;
        let mut skip_open_list = None;
        let mut mode = Mode::StopFromLastRecord;
        let mut unfinalized_only = false;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--root" => root = Some(PathBuf::from(required_arg(&mut args, "--root")?)),
                "--apply" => apply = true,
                "--dry-run" => dry_run = true,
                "--start-from-first-record" => mode = Mode::StartFromFirstRecord,
                "--unfinalized-only" => unfinalized_only = true,
                "--skip-open-list" => {
                    skip_open_list =
                        Some(PathBuf::from(required_arg(&mut args, "--skip-open-list")?));
                }
                "--help" | "-h" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        if apply && dry_run {
            bail!("choose only one of --apply or --dry-run");
        }
        if !apply && !dry_run {
            bail!("choose --dry-run or --apply");
        }
        if unfinalized_only && matches!(mode, Mode::StartFromFirstRecord) {
            bail!("--unfinalized-only and --start-from-first-record are separate repairs");
        }
        let root = root.context("MARKET_DATA_ROOT, DATA_DIR, or --root is required")?;
        let skip_open = skip_open_list
            .map(read_skip_open_list)
            .transpose()?
            .unwrap_or_default();

        Ok(Self {
            root,
            apply,
            skip_open,
            mode,
            unfinalized_only,
            codec: AvroCodecChoice::from_env()?.codec(),
        })
    }
}

#[derive(Clone, Copy)]
enum Mode {
    StopFromLastRecord,
    StartFromFirstRecord,
}

#[derive(Default)]
struct Stats {
    seen: usize,
    renamed: usize,
    already_final: usize,
    skipped_open: usize,
    skipped_name: usize,
    skipped_missing_stop: usize,
    skipped_empty: usize,
    skipped_target_exists: usize,
    removed_empty: usize,
    failed: usize,
}

fn target_path(
    path: &Path,
    name: &AvroFileWindow,
    mode: Mode,
    stats: &mut Stats,
) -> Result<Option<PathBuf>> {
    match mode {
        Mode::StopFromLastRecord => {
            let Some(last_timestamp_ns) = last_avro_timestamp_ns(path, ROW_TIMESTAMP_FIELDS)?
            else {
                stats.skipped_empty += 1;
                return Ok(None);
            };
            Ok(Some(path.with_file_name(format!(
                "{}_{}.avro",
                name.start_ns, last_timestamp_ns
            ))))
        }
        Mode::StartFromFirstRecord => {
            let Some(stop_ns) = name.stop_ns else {
                stats.skipped_missing_stop += 1;
                return Ok(None);
            };
            let Some(first_timestamp_ns) = first_avro_timestamp_ns(path, ROW_TIMESTAMP_FIELDS)?
            else {
                stats.skipped_empty += 1;
                return Ok(None);
            };
            if first_timestamp_ns > stop_ns {
                bail!(
                    "first timestamp {first_timestamp_ns} is after stop timestamp {stop_ns} in {}",
                    path.display()
                );
            }
            Ok(Some(path.with_file_name(format!(
                "{first_timestamp_ns}_{stop_ns}.avro"
            ))))
        }
    }
}

fn avro_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut stack = vec![root.to_path_buf()];
    let mut files = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)
            .with_context(|| format!("failed to read directory {}", dir.display()))?
        {
            let entry =
                entry.with_context(|| format!("failed to read entry in {}", dir.display()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .with_context(|| format!("failed to inspect {}", path.display()))?;
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && path.extension().and_then(|extension| extension.to_str()) == Some("avro")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    Ok(files)
}

fn read_skip_open_list(path: PathBuf) -> Result<HashSet<PathBuf>> {
    let raw =
        fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;
    Ok(raw
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(PathBuf::from)
        .collect())
}

fn required_arg(args: &mut impl Iterator<Item = String>, name: &str) -> Result<String> {
    args.next()
        .with_context(|| format!("{name} requires an argument"))
}

fn print_usage() {
    eprintln!(
        "usage: finalize_market_data_files --dry-run|--apply [--root PATH] [--skip-open-list PATH] [--unfinalized-only | --start-from-first-record]"
    );
}
