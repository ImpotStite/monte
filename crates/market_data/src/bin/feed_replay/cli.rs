use crate::filter::EventTypeFilter;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{NaiveDate, NaiveTime, TimeZone, Utc};
use monte_market_data::{
    recorder_common::env_var_any,
    replay::{HistoricalArchiveSource, HistoricalFeedSource},
};
use std::path::PathBuf;

#[derive(Debug)]
pub(crate) struct Args {
    pub(crate) instrument: String,
    pub(crate) date: NaiveDate,
    pub(crate) start_time: NaiveTime,
    pub(crate) stop_time: NaiveTime,
    pub(crate) event_filter: EventTypeFilter,
    pub(crate) market_data_root: PathBuf,
    pub(crate) archive_source: Option<HistoricalArchiveSource>,
    pub(crate) archive_channel: Option<String>,
    /// Print how late messages arrived instead of the updates.
    pub(crate) delays: bool,
    /// Where to also write them as `RecordedVenue` samples.
    pub(crate) latency_csv: Option<PathBuf>,
}

impl Args {
    pub(crate) fn parse<I>(mut args: I) -> Result<Self>
    where
        I: Iterator<Item = String>,
    {
        let mut instrument = None;
        let mut date = None;
        let mut start_time = None;
        let mut stop_time = None;
        let mut event_filter = EventTypeFilter::empty();
        let mut saw_event_type = false;
        let mut market_data_root = None;
        let mut archive_source = None;
        let mut archive_channel = None;
        let mut delays = false;
        let mut latency_csv = None;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--instrument" => instrument = Some(required_arg(&mut args, "--instrument")?),
                "--date" => {
                    let value = required_arg(&mut args, "--date")?;
                    date = Some(
                        NaiveDate::parse_from_str(&value, "%Y-%m-%d").with_context(|| {
                            format!("invalid --date {value}; expected YYYY-MM-DD")
                        })?,
                    );
                }
                "--start-time" => {
                    start_time = Some(parse_time(&required_arg(&mut args, "--start-time")?)?);
                }
                "--stop-time" => {
                    stop_time = Some(parse_time(&required_arg(&mut args, "--stop-time")?)?);
                }
                "--type" => {
                    saw_event_type = true;
                    let value = required_arg(&mut args, "--type")?;
                    event_filter.add_arg(&value)?;
                }
                "--market-data-root" => {
                    market_data_root = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-root",
                    )?));
                }
                "--archive-source" => {
                    let value = required_arg(&mut args, "--archive-source")?;
                    archive_source = Some(match value.as_str() {
                        "native" => HistoricalArchiveSource::Native,
                        "external" => HistoricalArchiveSource::External,
                        _ => bail!(
                            "invalid --archive-source {value:?}; expected \"native\" or \"external\""
                        ),
                    });
                }
                "--archive-channel" => {
                    let value = required_arg(&mut args, "--archive-channel")?;
                    let valid = !value.is_empty()
                        && !value.starts_with('_')
                        && !value.ends_with('_')
                        && value.bytes().all(|b| {
                            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-')
                        });
                    if !valid {
                        bail!(
                            "invalid --archive-channel {value:?}; must be a non-empty lowercase ASCII token ([a-z0-9_-]) without leading or trailing underscores"
                        );
                    }
                    archive_channel = Some(value);
                }
                "--delays" => delays = true,
                "--latency-csv" => {
                    latency_csv = Some(PathBuf::from(required_arg(&mut args, "--latency-csv")?));
                }
                "--help" | "-h" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        if matches!(archive_source, Some(HistoricalArchiveSource::Native))
            && archive_channel.is_some()
        {
            bail!("--archive-channel cannot be used with --archive-source native");
        }

        if latency_csv.is_some() && !delays {
            bail!("--latency-csv needs --delays");
        }
        if delays && saw_event_type {
            bail!("--delays covers every message, so it cannot be used with --type");
        }

        let market_data_root = market_data_root
            .or_else(|| env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"]).map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data"));

        Ok(Self {
            instrument: instrument.context("--instrument is required")?,
            date: date.context("--date is required")?,
            start_time: start_time.context("--start-time is required")?,
            stop_time: stop_time.context("--stop-time is required")?,
            event_filter: if saw_event_type {
                event_filter
            } else {
                EventTypeFilter::all()
            },
            market_data_root,
            archive_source,
            archive_channel,
            delays,
            latency_csv,
        })
    }

    pub(crate) fn feed_source(&self) -> Option<HistoricalFeedSource> {
        match (self.archive_source, &self.archive_channel) {
            (Some(HistoricalArchiveSource::Native), _) => Some(HistoricalFeedSource::native()),
            (Some(HistoricalArchiveSource::External), channel) => {
                Some(HistoricalFeedSource::external(channel.clone()))
            }
            (None, Some(channel)) => Some(HistoricalFeedSource::external(Some(channel.clone()))),
            (None, None) => None,
        }
    }

    pub(crate) fn start_stop_ns(&self) -> Result<(i64, i64)> {
        let start_ns = timestamp_ns(self.date, self.start_time)?;
        let stop_ns = timestamp_ns(self.date, self.stop_time)?;
        if start_ns >= stop_ns {
            bail!(
                "--start-time must be earlier than --stop-time on {}",
                self.date
            );
        }
        Ok((start_ns, stop_ns))
    }
}

fn print_usage() {
    eprintln!(
        "usage: feed_replay --instrument EXCHANGE.SYMBOL --date YYYY-MM-DD --start-time HH:MM[:SS[.frac]] --stop-time HH:MM[:SS[.frac]] [--type trade|trades|bbo|bbo_quantity|bbo_price|all]... [--market-data-root PATH] [--archive-source native|external] [--archive-channel CHANNEL] [--delays [--latency-csv PATH]]"
    );
    eprintln!();
    eprintln!("book output:");
    eprintln!("  Prints the Feed-owned bid and ask books after each matching update.");
    eprintln!();
    eprintln!("event type filters:");
    eprintln!("  --type can be repeated, and each value may be comma-separated.");
    eprintln!("  If no --type is provided, feed_replay prints all updates.");
    eprintln!("  If multiple filters are provided, an update is printed if it matches any filter.");
    eprintln!("  trade, trades     print trade updates.");
    eprintln!(
        "  bbo, bbo_quantity print updates where best bid/ask price or aggregate quantity changes."
    );
    eprintln!("  bbo_price         print updates where best bid/ask price changes.");
    eprintln!("  all               print every update in the requested time range.");
    eprintln!();
    eprintln!("delays:");
    eprintln!("  --delays prints, per hour, how long messages took to reach the recorder.");
    eprintln!("  --latency-csv PATH also writes them as samples for RecordedVenue.");
}

fn required_arg<I>(args: &mut I, flag: &str) -> Result<String>
where
    I: Iterator<Item = String>,
{
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn parse_time(value: &str) -> Result<NaiveTime> {
    let normalized = value.trim_end_matches('Z');
    NaiveTime::parse_from_str(normalized, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(normalized, "%H:%M"))
        .with_context(|| format!("invalid time {value}; expected HH:MM or HH:MM:SS[.frac] UTC"))
}

fn timestamp_ns(date: NaiveDate, time: NaiveTime) -> Result<i64> {
    let dt = Utc.from_utc_datetime(&date.and_time(time));
    dt.timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("timestamp out of range for {date} {time} UTC"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(extra: &[&str]) -> Args {
        let mut args = vec![
            "--instrument",
            "KURU1.MONUSDC",
            "--date",
            "2026-05-26",
            "--start-time",
            "00:00:00",
            "--stop-time",
            "00:01:00",
        ];
        args.extend_from_slice(extra);
        Args::parse(args.into_iter().map(str::to_owned)).unwrap()
    }

    #[test]
    fn args_accept_repeated_and_comma_separated_event_type_filters() {
        let args = parse_args(&["--type", "trade,bbo", "--type", "bbo_price"]);

        assert_eq!(
            args.event_filter,
            EventTypeFilter {
                all: false,
                trade: true,
                bbo_quantity: true,
                bbo_price: true,
            }
        );
    }

    #[test]
    fn a_latency_csv_needs_delays_and_delays_take_no_type() {
        let args = parse_args(&["--delays", "--latency-csv", "latency.csv"]);
        assert!(args.delays);
        assert_eq!(args.latency_csv, Some(PathBuf::from("latency.csv")));
        for (extra, message) in [
            (
                ["--latency-csv", "latency.csv"].as_slice(),
                "needs --delays",
            ),
            (["--delays", "--type", "trade"].as_slice(), "--type"),
        ] {
            let args = extra.iter().map(|&arg| arg.to_owned());
            assert!(Args::parse(args).unwrap_err().to_string().contains(message));
        }
    }

    #[test]
    fn args_parse_archive_source_and_channel_and_reject_native_with_channel() {
        let external = parse_args(&["--archive-source", "external", "--archive-channel", "bbo"]);
        assert_eq!(
            external.feed_source(),
            Some(HistoricalFeedSource::external(Some("bbo".to_owned())))
        );

        let channel_only = parse_args(&["--archive-channel", "bbo"]);
        assert_eq!(
            channel_only.feed_source(),
            Some(HistoricalFeedSource::external(Some("bbo".to_owned())))
        );

        let native = parse_args(&["--archive-source", "native"]);
        assert_eq!(native.feed_source(), Some(HistoricalFeedSource::native()));

        let err = Args::parse(
            [
                "--instrument",
                "BINANCE.BTCUSDT",
                "--date",
                "2026-05-26",
                "--start-time",
                "00:00:00",
                "--stop-time",
                "00:01:00",
                "--archive-source",
                "native",
                "--archive-channel",
                "bbo",
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("--archive-channel"));
    }
}
