//! Per-segment (`Tier B`) Tardis fallback planning, colo-to-colo latency
//! shifting, boundary folding, and provenance tracking.
//!
//! When a primary archive has missing segments (or no archive at all) for a
//! Tardis-covered venue whose recording colo is known, [`plan_replay_spans`]
//! splits `[start_ns, end_ns)` into contiguous [`ReplaySourceSpan`]s backed by
//! primary segments wherever they exist and by `trds` Tardis segments across
//! the uncovered gaps, shifted forward by
//! `get_latency_between_ns(tardis_colo, target_colo)` to simulate local
//! recording in `target_colo`.

use super::binance_book::snapshot_replay_direct;
use super::recorded_markets::market_dir_name;
use super::tardis::find_tardis_market_dir;
use crate::avro_files::{discover_avro_files, parse_avro_file_name};
use crate::level_events::{Level, LevelChange};
use crate::local_book::LocalBook;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, SecondsFormat};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{
    LevelUpdate, MarketDataPacket, MarketDataUpdatePayload, SnapshotUpdate,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Venues whose Tardis collector sits in Tokyo (or Seoul for Upbit, matching
/// Tokyo live recording latency) and require zero timestamp shift when replayed
/// into `tok`.
pub const TOKYO_TARDIS_FALLBACK_VENUES: &[&str] = &[
    "BINANCE",
    "BITGET",
    "BYBIT",
    "GATE",
    "HYPERLIQUID",
    "LIGHTER",
    "OKX",
    "UPBIT",
];

/// Known colos in the latency matrix.
pub const KNOWN_COLOS: &[&str] = &["tok", "fal", "nova", "lon"];

/// Small gaps between adjacent primary segments caused by live segment rotation
/// (waiting for the next packet after the 15-minute boundary) are bridged as
/// primary rather than spliced with Tardis.
const PRIMARY_ROTATION_TOLERANCE_NS: i64 = 5 * 1_000_000_000;

/// Minimum uncovered gap (at the start or end of a window, or between primary
/// segments) that triggers Tardis fallback when primary has at least one
/// segment in the window.
const MIN_EDGE_FALLBACK_GAP_NS: i64 = 1_000_000_000;

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplaySourceKind {
    Primary,
    TardisFallback,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplaySourceSpan {
    pub source: ReplaySourceKind,
    /// Archive colo that served this span (e.g. `"tok"` for primary, `"trds"`
    /// for Tardis fallback).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colo: Option<String>,
    /// Physical colo where the data was originally recorded (e.g. `"nova"` for
    /// Tardis Coinbase, `"lon"` for Tardis Kraken, or the primary colo).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recording_colo: Option<String>,
    pub start_ns: Timestamp,
    pub end_ns: Timestamp,
    /// Receive-timestamp shift applied to simulate `target_colo` receive time
    /// from the archive's recording colo (0 for primary or same-colo fallback).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub shift_ns: i64,
}

/// Return the physical recording colo where Tardis records `exchange`, or `None`
/// if unmeasured/unknown.
///
/// Accepts either a Tardis exchange ID (e.g. `"coinbase"`, `"binance-futures"`,
/// `"okex"`) or a canonical `monte` venue name (e.g. `"COINBASE"`, `"BINANCE"`,
/// `"OKX"`), case-insensitively.
///
/// Note: `okex-swap` is mapped to `"tok"` (Asia), though measured Tardis
/// `okex-swap` receive timestamps trail Tokyo live recordings by ~49.5 ms.
pub fn get_tardis_colo_for_exchange(exchange: &str) -> Option<&'static str> {
    match exchange.trim().to_ascii_lowercase().as_str() {
        "binance"
        | "binance-futures"
        | "bitget"
        | "bitget-futures"
        | "bybit"
        | "bybit-spot"
        | "gate"
        | "gate-io"
        | "gate-io-futures"
        | "hyperliquid"
        | "lighter"
        | "okx"
        | "okex"
        | "okex-swap"
        | "upbit" => Some("tok"),
        "coinbase" => Some("nova"),
        "kraken" | "polymarket" => Some("lon"),
        _ => None,
    }
}

/// Symmetric one-way network propagation latency in milliseconds between two
/// colos, or `None` if either colo is unknown.
///
/// Values for `tok ↔ nova` (106 ms) and `tok ↔ lon` (112 ms) come from
/// measured median BTC trade receive-time offsets between Tokyo live recordings
/// and Tardis (`coinbase` in Northern Virginia, `kraken` in London).
pub fn get_latency_between_ms(colo0: &str, colo1: &str) -> Option<i64> {
    let a = colo0.trim().to_ascii_lowercase();
    let b = colo1.trim().to_ascii_lowercase();
    if !KNOWN_COLOS.contains(&a.as_str()) || !KNOWN_COLOS.contains(&b.as_str()) {
        return None;
    }
    if a == b {
        return Some(0);
    }
    let pair = if a.as_str() < b.as_str() {
        (a.as_str(), b.as_str())
    } else {
        (b.as_str(), a.as_str())
    };
    match pair {
        ("fal", "lon") => Some(12),
        ("fal", "nova") => Some(45),
        ("fal", "tok") => Some(118),
        ("lon", "nova") => Some(36),
        ("lon", "tok") => Some(112),
        ("nova", "tok") => Some(106),
        _ => None,
    }
}

/// Symmetric one-way network propagation latency in nanoseconds between two
/// colos, or `None` if either colo is unknown.
pub fn get_latency_between_ns(colo0: &str, colo1: &str) -> Option<i64> {
    get_latency_between_ms(colo0, colo1).map(|ms| ms * 1_000_000)
}

/// Compute the receive-timestamp shift (in nanoseconds) to simulate recording
/// `instrument` in `target_colo` using Tardis's archive recorded in
/// `get_tardis_colo_for_exchange(venue)`.
///
/// Returns `None` if the instrument's venue has no known Tardis recording colo
/// or `target_colo` is unknown.
pub fn tardis_shift_ns_for_instrument(
    instrument: &InstrumentId,
    target_colo: &str,
) -> Option<i64> {
    let (venue, _) = instrument.as_str().split_once('.')?;
    let tardis_colo = get_tardis_colo_for_exchange(venue)?;
    get_latency_between_ns(tardis_colo, target_colo)
}

/// True when `instrument`'s venue is in [`TOKYO_TARDIS_FALLBACK_VENUES`] (zero
/// timestamp shift for `tok`).
pub fn allows_tardis_fallback(instrument: &InstrumentId) -> bool {
    let Some((venue, _)) = instrument.as_str().split_once('.') else {
        return false;
    };
    TOKYO_TARDIS_FALLBACK_VENUES.contains(&venue)
}

/// Shift every update's receive `timestamp` in `packet` by `shift_ns`, leaving
/// `venue_timestamp_ns` untouched.
pub fn shift_packet_timestamps(packet: MarketDataPacket, shift_ns: i64) -> MarketDataPacket {
    if shift_ns == 0 {
        return packet;
    }
    packet.map_updates(|update| {
        let shifted = (update.timestamp() as i128 + shift_ns as i128).max(0) as Timestamp;
        update.set_timestamp(shifted);
    })
}

/// Fold pre-boundary seed packets (`timestamp < boundary_ns`) from an incoming
/// source after a `Primary ↔ TardisFallback` transition into a single synthetic
/// `BookSnapshot` at `boundary_ns`, discarding pre-boundary trades, and append
/// all `timestamp >= boundary_ns` packets unchanged.
///
/// This guarantees strict timestamp monotonicity across source transitions,
/// prevents duplicate pre-boundary trades, and keeps the consumer book seeded
/// even when the transition falls on a continuous-replay chunk boundary.
pub(crate) fn fold_boundary_transition(
    instrument: &InstrumentId,
    boundary_ns: Timestamp,
    packets: Vec<MarketDataPacket>,
) -> Vec<MarketDataPacket> {
    let mut book = LocalBook::default();
    let mut saw_pre_boundary_book = false;
    let mut post = Vec::with_capacity(packets.len() + 1);
    for packet in packets {
        if packet.timestamp() < boundary_ns {
            for update in packet.updates() {
                match &update.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap)) => {
                        let bids: Vec<Level> = snap
                            .bids
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        let asks: Vec<Level> = snap
                            .asks
                            .iter()
                            .map(|l| Level {
                                price: l.price,
                                size: l.quantity(),
                            })
                            .collect();
                        book.reset(&bids, &asks);
                        saw_pre_boundary_book = true;
                    }
                    MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(u)) => {
                        book.apply(&[LevelChange {
                            side: u.side,
                            price: u.price,
                            size: u.qty_after,
                        }]);
                        saw_pre_boundary_book = true;
                    }
                    MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(multi)) => {
                        let changes: Vec<LevelChange> = multi
                            .updates
                            .iter()
                            .map(|u| LevelChange {
                                side: u.side,
                                price: u.price,
                                size: u.qty_after,
                            })
                            .collect();
                        book.apply(&changes);
                        saw_pre_boundary_book = true;
                    }
                    _ => {}
                }
            }
        } else {
            post.push(packet);
        }
    }

    let starts_with_boundary_snapshot = post.first().is_some_and(|pkt| {
        pkt.timestamp() == boundary_ns
            && pkt.updates().first().is_some_and(|u| {
                matches!(
                    u.payload,
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
                )
            })
    });
    if !saw_pre_boundary_book || starts_with_boundary_snapshot {
        return post;
    }

    let (bids, asks) = book.image();
    let boundary_snap = MarketDataPacket::new(snapshot_replay_direct(
        boundary_ns,
        instrument.clone(),
        &bids,
        &asks,
    ));
    let mut out = Vec::with_capacity(post.len() + 1);
    out.push(boundary_snap);
    out.extend(post);
    out
}

/// Coalesce contiguous/overlapping spans from the same source, colos, and shift
/// in a provenance log.
pub fn record_span(spans: &mut Vec<ReplaySourceSpan>, next: ReplaySourceSpan) {
    if next.start_ns >= next.end_ns {
        return;
    }
    if let Some(last) = spans.last_mut()
        && last.source == next.source
        && last.colo == next.colo
        && last.recording_colo == next.recording_colo
        && last.shift_ns == next.shift_ns
        && next.start_ns <= last.end_ns
        && next.end_ns >= last.start_ns
    {
        last.start_ns = last.start_ns.min(next.start_ns);
        last.end_ns = last.end_ns.max(next.end_ns);
        return;
    }
    spans.push(next);
}

/// Format a nanosecond UTC timestamp as ISO-8601 (`YYYY-MM-DDTHH:MM:SS[.fff]Z`)
/// for human-readable backfill instructions.
pub fn format_utc_iso(ts_ns: i64) -> String {
    DateTime::from_timestamp_nanos(ts_ns).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// Build an actionable archive-only error message telling the operator how to
/// backfill the missing interval into `trds`.
pub fn missing_tardis_fallback_message(
    instrument: &InstrumentId,
    start_ns: i64,
    end_ns: i64,
    fallback_root: &Path,
) -> String {
    let start_iso = format_utc_iso(start_ns);
    let end_iso = format_utc_iso(end_ns);
    format!(
        "no primary or Tardis fallback archive covers {instrument} for {start_iso}..={end_iso}.\n\
         Fallback is archive-only (it does not call the Tardis API during replay).\n\
         To populate the trds archive, run:\n\
           MARKET_DATA_RECORDED_INSTRUMENTS=<tardis-instruments.json> \\\n\
           PYTHONPATH=src python3 scripts/market_data/backfill.py run \\\n\
             --exchange tardis \\\n\
             --start {start_iso} \\\n\
             --end {end_iso} \\\n\
             --market-data-root {}",
        fallback_root.display(),
    )
}

/// Locate the primary market directory for a Tardis-covered venue under
/// `market_data_root`, or `Ok(None)` if this instrument has no primary recording.
pub(crate) fn find_primary_market_dir(
    market_data_root: &Path,
    instrument: &InstrumentId,
) -> Result<Option<PathBuf>> {
    let Some((venue, _)) = instrument.as_str().split_once('.') else {
        return Ok(None);
    };
    let subdirs: &[&str] = match venue {
        "BINANCE" => &["binance/spot/events", "binance/usdm/events"],
        "BITGET" => &["bitget/spot/events", "bitget/perp/events"],
        "BYBIT" => &["bybit/spot/events", "bybit/linear/events"],
        "COINBASE" => &["coinbase/events"],
        "GATE" => &["gate/spot/events", "gate/perp/events"],
        "HYPERLIQUID" => &["hyperliquid/events"],
        "KRAKEN" => &["kraken/events"],
        "LIGHTER" => &["lighter/perp/events", "lighter/spot/events"],
        "OKX" => &["okx/spot/events", "okx/swap/events"],
        "POLYMARKET" => &["polymarket/events"],
        "UPBIT" => &["upbit/events"],
        _ => return Ok(None),
    };
    for rel in subdirs {
        let events_dir = market_data_root.join(rel);
        if !events_dir.is_dir() {
            continue;
        }
        if let Some(dir_name) = market_dir_name(&events_dir, instrument.as_str())? {
            return Ok(Some(events_dir.join(dir_name)));
        }
    }
    Ok(None)
}

fn shift_to_tardis_ns(ts_ns: i64, shift_ns: i64) -> i64 {
    ts_ns.saturating_sub(shift_ns).max(0)
}

fn merged_intervals(
    files: &[PathBuf],
    start_i64: i64,
    end_i64: i64,
) -> Vec<(i64, i64)> {
    let mut intervals: Vec<(i64, i64)> = Vec::new();
    for path in files {
        let Some(file) = parse_avro_file_name(path) else {
            continue;
        };
        let seg_start = file.start_ns.max(start_i64);
        let seg_end = file.stop_ns.unwrap_or(end_i64).min(end_i64);
        if seg_start < seg_end {
            intervals.push((seg_start, seg_end));
        }
    }
    intervals.sort_by_key(|&(s, e)| (s, e));
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(intervals.len());
    for (s, e) in intervals {
        if let Some(last) = merged.last_mut()
            && s <= last.1.saturating_add(PRIMARY_ROTATION_TOLERANCE_NS)
        {
            last.1 = last.1.max(e);
        } else {
            merged.push((s, e));
        }
    }
    merged
}

/// The merged parts of `[start_ns, end_ns)` replayed from primary segments; the
/// rest is a gap for the fallback archive. Empty without a primary recording.
fn primary_intervals(
    primary_root: &Path,
    instrument: &InstrumentId,
    start_i64: i64,
    end_i64: i64,
    require_end_coverage: bool,
) -> Result<Vec<(i64, i64)>> {
    let Some(primary_dir) = find_primary_market_dir(primary_root, instrument)? else {
        return Ok(Vec::new());
    };
    // Look past the window, or a rotation gap at its edge has no segment on
    // the other side to bridge to. A required end must itself be recorded.
    let from = (start_i64 - PRIMARY_ROTATION_TOLERANCE_NS).max(0);
    let to = end_i64.saturating_add(if require_end_coverage {
        1
    } else {
        PRIMARY_ROTATION_TOLERANCE_NS
    });
    let mut merged: Vec<(i64, i64)> =
        merged_intervals(&discover_avro_files(&primary_dir, from, to)?, from, to)
            .into_iter()
            .map(|(start, end)| (start.max(start_i64), end.min(end_i64)))
            .filter(|(start, end)| start < end)
            .collect();
    // Absorb tiny leading/trailing edge jitter (< MIN_EDGE_FALLBACK_GAP_NS)
    // into primary so a 50ms boundary offset doesn't create a spurious splice.
    // Skip trailing absorption when require_end_coverage is true so Tardis can
    // still cover a short uncovered tail.
    if let Some(first) = merged.first_mut()
        && first.0 - start_i64 < MIN_EDGE_FALLBACK_GAP_NS
    {
        first.0 = start_i64;
    }
    if !require_end_coverage
        && let Some(last) = merged.last_mut()
        && end_i64 - last.1 < MIN_EDGE_FALLBACK_GAP_NS
    {
        last.1 = end_i64;
    }
    Ok(merged)
}

/// Whether a replay that must cover its end, as a simulation does, fills any of
/// `[start_ns, end_ns)` from the fallback archive.
pub(crate) fn has_fallback_span(
    primary_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
) -> Result<bool> {
    let start = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    Ok(primary_intervals(primary_root, instrument, start, end, true)? != [(start, end)])
}

/// Plan contiguous `(Primary | TardisFallback)` spans covering `[start_ns, end_ns)`
/// in target-colo time.
///
/// Primary segments win wherever they exist. Uncovered gaps (missing segments
/// or missing instrument archive) are assigned to `TardisFallback` with
/// `shift_ns` and verified against `fallback_root` at Tardis recording time
/// `[gap_start - shift_ns, gap_end - shift_ns)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_replay_spans(
    primary_root: &Path,
    fallback_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    shift_ns: i64,
    primary_colo: Option<&str>,
    require_end_coverage: bool,
) -> Result<(Vec<ReplaySourceSpan>, Option<PathBuf>)> {
    let start_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    let tardis_recording_colo = instrument
        .as_str()
        .split_once('.')
        .and_then(|(venue, _)| get_tardis_colo_for_exchange(venue))
        .map(str::to_owned);
    let primary_colo_owned = primary_colo.map(str::to_owned);

    let merged = primary_intervals(
        primary_root,
        instrument,
        start_i64,
        end_i64,
        require_end_coverage,
    )?;

    if merged.is_empty() {
        let tardis_dir = verify_tardis_coverage(
            fallback_root,
            instrument,
            shift_to_tardis_ns(start_i64, shift_ns),
            shift_to_tardis_ns(end_i64, shift_ns),
            None,
            require_end_coverage,
        )?;
        return Ok((
            vec![ReplaySourceSpan {
                source: ReplaySourceKind::TardisFallback,
                colo: Some("trds".to_owned()),
                recording_colo: tardis_recording_colo,
                start_ns,
                end_ns,
                shift_ns,
            }],
            Some(tardis_dir),
        ));
    }

    let mut spans = Vec::new();
    let mut cursor = start_i64;
    let mut cached_tardis_dir: Option<PathBuf> = None;

    for (p_start, p_end) in merged {
        if cursor < p_start {
            let dir = verify_tardis_coverage(
                fallback_root,
                instrument,
                shift_to_tardis_ns(cursor, shift_ns),
                shift_to_tardis_ns(p_start, shift_ns),
                cached_tardis_dir.as_deref(),
                false,
            )?;
            cached_tardis_dir = Some(dir);
            spans.push(ReplaySourceSpan {
                source: ReplaySourceKind::TardisFallback,
                colo: Some("trds".to_owned()),
                recording_colo: tardis_recording_colo.clone(),
                start_ns: cursor as Timestamp,
                end_ns: p_start as Timestamp,
                shift_ns,
            });
        }
        spans.push(ReplaySourceSpan {
            source: ReplaySourceKind::Primary,
            colo: primary_colo_owned.clone(),
            recording_colo: primary_colo_owned.clone(),
            start_ns: p_start as Timestamp,
            end_ns: p_end as Timestamp,
            shift_ns: 0,
        });
        cursor = p_end;
    }

    if cursor < end_i64 {
        let dir = verify_tardis_coverage(
            fallback_root,
            instrument,
            shift_to_tardis_ns(cursor, shift_ns),
            shift_to_tardis_ns(end_i64, shift_ns),
            cached_tardis_dir.as_deref(),
            require_end_coverage,
        )?;
        cached_tardis_dir = Some(dir);
        spans.push(ReplaySourceSpan {
            source: ReplaySourceKind::TardisFallback,
            colo: Some("trds".to_owned()),
            recording_colo: tardis_recording_colo,
            start_ns: cursor as Timestamp,
            end_ns: end_i64 as Timestamp,
            shift_ns,
        });
    }

    Ok((spans, cached_tardis_dir))
}

fn verify_tardis_coverage(
    fallback_root: &Path,
    instrument: &InstrumentId,
    gap_start: i64,
    gap_end: i64,
    cached_dir: Option<&Path>,
    require_end_coverage: bool,
) -> Result<PathBuf> {
    let tardis_dir = match cached_dir {
        Some(dir) => dir.to_path_buf(),
        None => match find_tardis_market_dir(fallback_root, instrument)? {
            Some(dir) => dir,
            None => bail!(
                "{}",
                missing_tardis_fallback_message(instrument, gap_start, gap_end, fallback_root)
            ),
        },
    };
    let files = discover_avro_files(&tardis_dir, gap_start, gap_end)?;
    let covered = merged_intervals(&files, gap_start, gap_end);
    if covered.is_empty() {
        bail!(
            "{}",
            missing_tardis_fallback_message(instrument, gap_start, gap_end, fallback_root)
        );
    }
    // Check that Tardis covers the full gap (tolerating < 1s edge jitter unless
    // strict end coverage is required).
    let leading_ok = covered[0].0 - gap_start < MIN_EDGE_FALLBACK_GAP_NS;
    let trailing_ok = if require_end_coverage {
        covered.last().is_some_and(|&(_, e)| e >= gap_end)
    } else {
        covered
            .last()
            .is_some_and(|&(_, e)| gap_end - e < MIN_EDGE_FALLBACK_GAP_NS)
    };
    if covered.len() != 1 || !leading_ok || !trailing_ok {
        bail!(
            "{}",
            missing_tardis_fallback_message(instrument, gap_start, gap_end, fallback_root)
        );
    }
    Ok(tardis_dir)
}
