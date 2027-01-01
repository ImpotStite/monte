use crate::sample_output::{OutputFormat, SampleOutput};
use anyhow::{Context, Result, anyhow, bail};
use monte_config::SignalSamplingConfig;
use monte_core::InstrumentId;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    env, fs,
    fs::{File, OpenOptions},
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

const SIGNAL_SAMPLING_ROOT_ENV: &str = "SIGNAL_SAMPLING_ROOT";
static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn resolve_output_path(
    cli_output_path: Option<PathBuf>,
    config: &SignalSamplingConfig,
) -> Result<PathBuf> {
    let sampling_root = env::var_os(SIGNAL_SAMPLING_ROOT_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    resolve_output_path_with_root(cli_output_path, config, sampling_root.as_deref())
}

pub(crate) fn resolve_output_path_with_root(
    cli_output_path: Option<PathBuf>,
    config: &SignalSamplingConfig,
    sampling_root: Option<&Path>,
) -> Result<PathBuf> {
    if let Some(output_path) = cli_output_path {
        return Ok(output_path);
    }
    if let Some(output_path) = &config.output_path {
        let root = sampling_root.with_context(|| {
            format!(
                "spec output_path requires {SIGNAL_SAMPLING_ROOT_ENV} to be set; pass --output-path to write outside {SIGNAL_SAMPLING_ROOT_ENV}"
            )
        })?;
        return resolve_confined_spec_output_path(output_path, root);
    }

    let name = config.name.as_deref().context(
        "output_path is required in the spec or as --output-path unless name is provided",
    )?;
    sampling_output_path(name, OutputFormat::from_config(config)?, sampling_root)
}

fn resolve_confined_spec_output_path(
    spec_output_path: &str,
    sampling_root: &Path,
) -> Result<PathBuf> {
    if spec_output_path.is_empty() {
        bail!("spec output_path cannot be empty");
    }
    let candidate = Path::new(spec_output_path);
    if candidate
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        bail!(
            "spec output_path {spec_output_path:?} cannot contain '..'; pass --output-path to write outside {SIGNAL_SAMPLING_ROOT_ENV}"
        );
    }

    let resolved_root = resolve_existing_prefix(sampling_root)?;
    let resolved_candidate = resolve_existing_prefix(candidate)?;
    if !resolved_candidate.starts_with(&resolved_root) || resolved_candidate == resolved_root {
        bail!(
            "spec output_path {spec_output_path:?} must be inside {SIGNAL_SAMPLING_ROOT_ENV} ({}); pass --output-path to write elsewhere",
            resolved_root.display()
        );
    }
    Ok(resolved_candidate)
}

fn resolve_existing_prefix(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()
            .context("failed to determine current working directory")?
            .join(path)
    };
    let mut existing = abs.as_path();
    let mut missing = Vec::new();
    loop {
        match fs::canonicalize(existing) {
            Ok(mut canonical) => {
                for component in missing.into_iter().rev() {
                    canonical.push(component);
                }
                return Ok(canonical);
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    return Ok(abs);
                };
                missing.push(name.to_os_string());
                let Some(parent) = existing.parent() else {
                    return Ok(abs);
                };
                existing = parent;
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to resolve {}", existing.display()));
            }
        }
    }
}

fn sampling_output_path(
    name: &str,
    format: OutputFormat,
    sampling_root: Option<&Path>,
) -> Result<PathBuf> {
    validate_sampling_name(name)?;
    let sampling_root = sampling_root.with_context(|| {
        format!("{SIGNAL_SAMPLING_ROOT_ENV} is required when name is provided without output_path")
    })?;
    // Python's _sampling_output_path_value names the same paths.
    Ok(sampling_root.join(name).join(match format {
        OutputFormat::Csv => "samples.csv",
        OutputFormat::Npy => "samples",
    }))
}

fn validate_sampling_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('/') || name.contains('\\') {
        bail!("name must be a single directory name");
    }

    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => bail!("name must be a single directory name"),
    }
}

pub(crate) fn create_output_parent(output_path: &Path) -> Result<()> {
    if let Some(parent) = output_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
    }
    Ok(())
}

pub(crate) struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    pub(crate) fn persist(mut self, destination: &Path) -> Result<()> {
        let temp_path = self.path.as_ref().expect("temp file path present");
        fs::rename(temp_path, destination).with_context(|| {
            format!(
                "failed to move {} into place at {}",
                temp_path.display(),
                destination.display()
            )
        })?;
        self.path = None;
        Ok(())
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

/// Give every temporary file in one batch the same suffix. Exclusive creation
/// then checks destination aliases using the output filesystem's own rules.
#[derive(Clone, Copy)]
pub(crate) struct OutputBatch(u64);

impl OutputBatch {
    pub(crate) fn new() -> Self {
        Self(TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    pub(crate) fn create(&self, output: &Path) -> io::Result<(File, TempFileGuard)> {
        let name = output.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "sampling output requires a filename",
            )
        })?;
        let mut temporary = std::ffi::OsString::from(".");
        temporary.push(name);
        temporary.push(format!(".{}.{}.tmp", std::process::id(), self.0));
        let path = output.with_file_name(temporary);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        let file = options.open(&path)?;
        Ok((file, TempFileGuard { path: Some(path) }))
    }
}

pub(crate) fn create_temp_output_file(output_path: &Path) -> Result<(File, TempFileGuard)> {
    create_output_parent(output_path)?;
    create_unique(output_path, |batch| batch.create(output_path))
}

pub(crate) fn create_sample_output(path: &Path, format: OutputFormat) -> Result<SampleOutput> {
    SampleOutput::create_directory(path, format)?;
    create_unique(path, |batch| SampleOutput::create(path, format, batch))
}

fn create_unique<T>(
    output_path: &Path,
    create: impl Fn(&OutputBatch) -> io::Result<T>,
) -> Result<T> {
    for _ in 0..128 {
        match create(&OutputBatch::new()) {
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            result => {
                return result.with_context(|| {
                    format!(
                        "failed to create temporary file for {}",
                        output_path.display()
                    )
                });
            }
        }
    }
    bail!(
        "failed to create unique temporary file for {}",
        output_path.display()
    )
}

#[derive(Default)]
pub(crate) struct Args {
    pub(crate) spec_path: Option<PathBuf>,
    pub(crate) output_path: Option<PathBuf>,
    pub(crate) market_data_root: Option<PathBuf>,
    pub(crate) trace_json: bool,
    /// Overrides every spec's `output_format`.
    pub(crate) format: Option<String>,
    pub(crate) additional: Vec<(PathBuf, PathBuf)>,
    pub(crate) viewer_instruments: Vec<InstrumentId>,
    pub(crate) book_depth: usize,
    pub(crate) viewer_instrument_depths: BTreeMap<InstrumentId, usize>,
}

impl Args {
    pub(crate) fn parse<I>(mut args: I) -> Result<Self>
    where
        I: Iterator<Item = String>,
    {
        let mut parsed = Self::default();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--spec" => {
                    parsed.spec_path = Some(PathBuf::from(required_arg(&mut args, "--spec")?))
                }
                "--output-path" => {
                    parsed.output_path =
                        Some(PathBuf::from(required_arg(&mut args, "--output-path")?))
                }
                "--market-data-root" => {
                    parsed.market_data_root = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-root",
                    )?))
                }
                "--also-sample" => {
                    let spec = required_arg(&mut args, "--also-sample")?;
                    let output = required_arg(&mut args, "--also-sample")?;
                    parsed.additional.push((spec.into(), output.into()));
                }
                "--format" => {
                    let value = required_arg(&mut args, "--format")?;
                    if !matches!(value.as_str(), "csv" | "npy") {
                        bail!("--format must be csv or npy, got {value}");
                    }
                    parsed.format = Some(value);
                }
                "--trace-json" => parsed.trace_json = true,
                "--viewer-instrument" => {
                    parsed
                        .viewer_instruments
                        .push(InstrumentId::from(required_arg(
                            &mut args,
                            "--viewer-instrument",
                        )?))
                }
                "--book-depth" => {
                    let value = required_arg(&mut args, "--book-depth")?;
                    parsed.book_depth = value
                        .parse::<usize>()
                        .with_context(|| format!("invalid --book-depth {value}"))?;
                    if parsed.book_depth == 0 {
                        bail!("--book-depth must be positive");
                    }
                }
                "--viewer-instrument-depth" => {
                    let value = required_arg(&mut args, "--viewer-instrument-depth")?;
                    let (instrument, depth) = parse_viewer_instrument_depth(&value)?;
                    parsed.viewer_instrument_depths.insert(instrument, depth);
                }
                "--help" | "-h" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        if parsed.trace_json && parsed.format.is_some() {
            bail!("--format does not apply to --trace-json, which writes JSON");
        }
        if parsed.book_depth == 0 {
            parsed.book_depth = 10;
        }
        Ok(parsed)
    }

    pub(crate) fn apply_format(&self, config: &mut SignalSamplingConfig) {
        if self.format.is_some() {
            config.output_format.clone_from(&self.format);
        }
    }

    pub(crate) fn read_spec(&self) -> Result<String> {
        if let Some(path) = &self.spec_path {
            return fs::read_to_string(path)
                .with_context(|| format!("failed to read spec {}", path.display()));
        }

        let mut input = String::new();
        io::stdin()
            .read_to_string(&mut input)
            .context("failed to read spec from stdin")?;
        Ok(input)
    }
}

fn parse_viewer_instrument_depth(value: &str) -> Result<(InstrumentId, usize)> {
    let (instrument, depth) = value
        .split_once('=')
        .ok_or_else(|| anyhow!("--viewer-instrument-depth must be INSTRUMENT=DEPTH"))?;
    if instrument.is_empty() {
        bail!("--viewer-instrument-depth instrument must be non-empty");
    }
    let depth = depth
        .parse::<usize>()
        .with_context(|| format!("invalid --viewer-instrument-depth {value}"))?;
    if depth == 0 {
        bail!("--viewer-instrument-depth depth must be positive");
    }
    Ok((InstrumentId::from(instrument), depth))
}

fn required_arg<I>(args: &mut I, flag: &str) -> Result<String>
where
    I: Iterator<Item = String>,
{
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn print_usage() {
    eprintln!(
        "usage: signal_sampling [--spec <PATH>] [--output-path <PATH>] [--market-data-root <PATH>] [--format <csv|npy>] [--also-sample <SPEC> <OUTPUT>]... [--trace-json [--viewer-instrument <INSTRUMENT>]... [--book-depth <N>] [--viewer-instrument-depth <INSTRUMENT=DEPTH>]...]"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn make_temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = env::temp_dir().join(format!(
            "monte-signal-sampling-cli-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn config_with_output_path(output_path: Option<&str>) -> SignalSamplingConfig {
        let output_field = output_path
            .map(|path| {
                format!(
                    r#""output_path": {},"#,
                    serde_json::to_string(path).unwrap()
                )
            })
            .unwrap_or_default();
        let json = format!(
            r#"{{
              "samplers": [],
              "signals": [],
              "output_signals": [],
              "feeds": [],
              {output_field}
              "start_ts": 0,
              "end_ts": 1000,
              "output_format": "csv"
            }}"#
        );
        SignalSamplingConfig::from_json(&json).unwrap()
    }

    #[test]
    fn spec_output_path_requires_sampling_root() {
        let config = config_with_output_path(Some("/tmp/samples.csv"));
        let err = resolve_output_path_with_root(None, &config, None).unwrap_err();
        assert!(err.to_string().contains("SIGNAL_SAMPLING_ROOT"), "{err}");
    }

    #[test]
    fn spec_output_path_must_stay_inside_sampling_root() {
        let base = make_temp_dir("confinement");
        let root = base.join("samples_root");
        let outside = base.join("outside");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&outside).unwrap();

        let inside = root.join("run1/samples.csv");
        let config = config_with_output_path(Some(inside.to_str().unwrap()));
        let resolved = resolve_output_path_with_root(None, &config, Some(&root)).unwrap();
        assert_eq!(
            resolved,
            fs::canonicalize(&root).unwrap().join("run1/samples.csv")
        );

        let escaped_abs = outside.join("victim.csv");
        let config = config_with_output_path(Some(escaped_abs.to_str().unwrap()));
        assert!(resolve_output_path_with_root(None, &config, Some(&root)).is_err());

        let escaped_dotdot = root.join("../outside/victim.csv");
        let config = config_with_output_path(Some(escaped_dotdot.to_str().unwrap()));
        assert!(resolve_output_path_with_root(None, &config, Some(&root)).is_err());

        let root_itself = config_with_output_path(Some(root.to_str().unwrap()));
        assert!(resolve_output_path_with_root(None, &root_itself, Some(&root)).is_err());

        #[cfg(unix)]
        {
            let link = root.join("escape_link");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            let via_symlink = link.join("victim.csv");
            let config = config_with_output_path(Some(via_symlink.to_str().unwrap()));
            assert!(resolve_output_path_with_root(None, &config, Some(&root)).is_err());
        }

        // Explicit --output-path bypasses confinement.
        let cli_path = outside.join("explicit.csv");
        let config = config_with_output_path(Some(escaped_abs.to_str().unwrap()));
        assert_eq!(
            resolve_output_path_with_root(Some(cli_path.clone()), &config, None).unwrap(),
            cli_path
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn batch_uses_the_filesystems_filename_comparison() {
        let base = make_temp_dir("batch-case");
        fs::write(base.join("Probe"), "").unwrap();
        let insensitive = base.join("probe").exists();
        let batch = OutputBatch::new();
        {
            let _first = batch.create(&base.join("Bid.csv")).unwrap();
            let second = batch.create(&base.join("bid.csv"));
            if insensitive {
                assert!(matches!(second, Err(err) if err.kind() == io::ErrorKind::AlreadyExists));
            } else {
                assert!(second.is_ok());
            }
        }
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn temp_output_file_preserves_existing_file_on_drop_and_replaces_symlink_on_persist() {
        let base = make_temp_dir("atomic");
        let target = base.join("existing.csv");
        fs::write(&target, "original-content\n").unwrap();

        // Dropping the guard without persist leaves the target untouched and removes the temp file.
        {
            let (mut file, _guard) = create_temp_output_file(&target).unwrap();
            file.write_all(b"partial-write\n").unwrap();
        }
        assert_eq!(fs::read_to_string(&target).unwrap(), "original-content\n");
        let entries: Vec<_> = fs::read_dir(&base)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries.len(), 1);

        // Persisting over a symlink replaces the symlink itself without modifying its target.
        #[cfg(unix)]
        {
            let link = base.join("link.csv");
            std::os::unix::fs::symlink(&target, &link).unwrap();
            let (mut file, guard) = create_temp_output_file(&link).unwrap();
            file.write_all(b"new-content\n").unwrap();
            drop(file);
            guard.persist(&link).unwrap();

            assert!(
                !fs::symlink_metadata(&link)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert_eq!(fs::read_to_string(&link).unwrap(), "new-content\n");
            assert_eq!(fs::read_to_string(&target).unwrap(), "original-content\n");
        }

        let _ = fs::remove_dir_all(&base);
    }
}
