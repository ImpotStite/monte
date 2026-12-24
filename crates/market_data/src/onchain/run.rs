//! Bounded and follow-mode runs of the engine, configured from the environment.
use super::engine::{Engine, EngineSettings};
use super::event_stream::{
    ChainEventStream, DEFAULT_EVENT_STREAM_READ_TIMEOUT, EVENT_STREAM_READ_TIMEOUT_SECS_ENV,
    EVENT_STREAM_URL_ENV, EventStreamEndpoint, follow_event_stream,
};
use super::files::codec_from_env;
use super::live::{LiveSink, NatsLiveSink};
use super::proposed_logs::ProposedBlock;
use super::source::{LogSource, RpcLogSource};
use super::speculative::{Speculator, Tee};
use super::{BlockRef, OnchainVenue};
use crate::evm_rpc::{EvmRpcClient, RpcLog};
use crate::live_consume::PROPOSED_CHANNEL;
use crate::monad_blocks::{BlockEvent, MonadBlockTracker, MonadHead};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::Codec;
use std::{env, future::Future, path::PathBuf, pin::Pin, time::Duration};

const SECOND_NS: i64 = 1_000_000_000;
const SNAPSHOT_SECONDS: i64 = 60;

/// Settings every on-chain writer reads the same way.
pub(crate) struct RunConfig {
    pub root: PathBuf,
    /// `None` in follow mode means start at the finalized head, for a writer
    /// whose services never set it because they resume from a checkpoint.
    pub start: Option<u64>,
    /// Inclusive; `None` follows finalized blocks indefinitely.
    pub end: Option<u64>,
    /// Optional push-based chain event stream (`ONCHAIN_EVENT_STREAM_URL`),
    /// active only in follow mode (`end.is_none()`).
    pub event_stream: Option<EventStreamEndpoint>,
    /// Maximum silent interval on the push chain event stream
    /// (`ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`, default 60 s).
    pub event_stream_read_timeout: Duration,
    segment_seconds: i64,
    batch: u64,
    codec: Codec,
    spool: Option<PathBuf>,
}

fn env_u64(name: &str) -> Result<Option<u64>> {
    env::var(name)
        .ok()
        .map(|value| {
            value
                .trim()
                .parse()
                .with_context(|| format!("invalid {name}"))
        })
        .transpose()
}

/// Read `ONCHAIN_EVENT_STREAM_URL` from the environment, treating blank values
/// as unset so operators can opt out with `ONCHAIN_EVENT_STREAM_URL=`.
fn event_stream_url_from_env() -> Option<String> {
    env::var(EVENT_STREAM_URL_ENV)
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
}

/// Read `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS` (positive integer seconds),
/// defaulting to [`DEFAULT_EVENT_STREAM_READ_TIMEOUT`] when unset or blank.
fn event_stream_read_timeout_from_env() -> Result<Duration> {
    let Some(raw) = env::var(EVENT_STREAM_READ_TIMEOUT_SECS_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return Ok(DEFAULT_EVENT_STREAM_READ_TIMEOUT);
    };
    let secs: u64 = raw
        .parse()
        .with_context(|| format!("invalid {EVENT_STREAM_READ_TIMEOUT_SECS_ENV}: {raw:?}"))?;
    ensure!(
        secs > 0,
        "{EVENT_STREAM_READ_TIMEOUT_SECS_ENV} must be positive, got 0"
    );
    Ok(Duration::from_secs(secs))
}

impl RunConfig {
    /// `MARKET_DATA_ROOT`, `START_BLOCK`, `END_BLOCK` / `FOLLOW`,
    /// `ONCHAIN_EVENT_STREAM_URL`, `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`
    /// (default 60), `SEGMENT_SECONDS` (default 900),
    /// `BATCH_BLOCKS` (default 100), `AVRO_CODEC`, and
    /// `MARKET_DATA_SEGMENT_SPOOL`.
    ///
    /// `END_BLOCK` makes the run a bounded backfill; without it the writer
    /// follows, which is what every on-chain writer meant before the engine
    /// existed. `FOLLOW` is accepted for clarity but only has to agree.
    pub(crate) fn from_env() -> Result<Self> {
        let root =
            PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
        let start = env_u64("START_BLOCK")?;
        let end = env_u64("END_BLOCK")?;
        let follow = end.is_none();
        match env::var("FOLLOW").as_deref() {
            Err(_) => {}
            Ok("true") if follow => {}
            Ok("false") if !follow => {}
            Ok("true") | Ok("false") => bail!(
                "FOLLOW contradicts END_BLOCK: END_BLOCK makes the run a bounded backfill, \
                 omitting it follows"
            ),
            Ok(other) => bail!("FOLLOW must be true or false, got {other}"),
        }
        ensure!(
            end.is_none() || start.is_some(),
            "START_BLOCK is required with END_BLOCK"
        );
        ensure!(
            !matches!((start, end), (Some(start), Some(end)) if end < start),
            "END_BLOCK precedes START_BLOCK"
        );
        for ignored in ["CONFIRMATIONS", "CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS"] {
            if env::var_os(ignored).is_some() {
                eprintln!(
                    "{ignored} is ignored: recording follows finalized blocks and snapshots every minute"
                );
            }
        }
        let event_stream = match event_stream_url_from_env() {
            Some(url) if follow => Some(EventStreamEndpoint::parse(&url)?),
            Some(_) => {
                eprintln!("{EVENT_STREAM_URL_ENV} is ignored during bounded backfill");
                None
            }
            None => None,
        };
        let event_stream_read_timeout = event_stream_read_timeout_from_env()?;
        let segment_seconds = env_u64("SEGMENT_SECONDS")?.unwrap_or(900);
        ensure!(
            segment_seconds > 0 && 86_400 % segment_seconds == 0 && segment_seconds % 60 == 0,
            "SEGMENT_SECONDS must be a whole number of minutes that divides a day"
        );
        let batch = env_u64("BATCH_BLOCKS")?.unwrap_or(100);
        ensure!(
            (1..=10_000).contains(&batch),
            "BATCH_BLOCKS must be 1..10000"
        );
        Ok(Self {
            root,
            start,
            end,
            event_stream,
            event_stream_read_timeout,
            segment_seconds: segment_seconds as i64,
            batch,
            codec: codec_from_env()?,
            spool: crate::avro_files::require_segment_spool()?,
        })
    }

    fn settings(&self, follow: bool) -> EngineSettings<'_> {
        EngineSettings {
            root: &self.root,
            segment_ns: self.segment_seconds * SECOND_NS,
            snapshot_ns: SNAPSHOT_SECONDS * SECOND_NS,
            batch: self.batch,
            codec: self.codec,
            spool: self.spool.as_deref(),
            follow,
            write_in_background: follow,
        }
    }
}

/// Read `CLICKHOUSE_URL` from the environment, treating blank values as unset
/// so operators can opt out of the mirror with `CLICKHOUSE_URL=`.
pub(crate) fn clickhouse_url_from_env() -> Option<String> {
    env::var("CLICKHOUSE_URL")
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
}

/// Run `venue` as configured: a bounded backfill, or follow-mode recording that
/// publishes to the live feed as `publisher`.
pub(crate) async fn run<V: OnchainVenue>(
    venue: V,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    #[cfg(feature = "mip16-backfill")]
    if config.end.is_some() {
        eprintln!(
            "{}: reading backfill logs and headers via MIP-16",
            venue.exchange()
        );
        let source = super::mip16::Mip16LogSource::new(rpc.clone());
        return run_with_source(venue, &source, rpc, config, publisher).await;
    }
    let source = RpcLogSource::new(rpc.clone());
    run_with_source(venue, &source, rpc, config, publisher).await
}

/// Like [`run`], but reads bounded backfill logs from ClickHouse when
/// `clickhouse_url` is set and `config.end.is_some()`.
pub(crate) async fn run_with_optional_clickhouse<V: OnchainVenue>(
    venue: V,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
    clickhouse_url: Option<&str>,
    timeout_secs: u64,
) -> Result<()> {
    let url = clickhouse_url.map(str::trim).filter(|url| !url.is_empty());
    match (url, config.end) {
        (Some(url), Some(_)) => {
            eprintln!(
                "{}: reading backfill logs from the ClickHouse mirror",
                venue.exchange()
            );
            let source = super::source::ClickHouseLogSource::new(
                crate::clickhouse::ClickHouseClient::new(url, timeout_secs)?,
                rpc.clone(),
            );
            run_with_source(venue, &source, rpc, config, publisher).await
        }
        _ => run(venue, rpc, config, publisher).await,
    }
}

/// As [`run`], but reading logs from `source`. Block headers still come from
/// `rpc`, and so does finality.
pub(crate) async fn run_with_source<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    // Claim the tree before anything is written, so a second writer on the
    // same root stops here rather than halfway through a window.
    let venue_root = config.root.join(venue.datasets().root_dir);
    match venue.archive_category() {
        Some(category) => crate::archive_lock::claim_category(&venue_root, &category)?,
        None => crate::archive_lock::claim(&venue_root)?,
    }
    // Report the mode the environment resolved to. A misspelled END_BLOCK
    // silently becomes a live run, which no amount of validation can catch,
    // so say plainly which one is starting.
    match (config.end, &config.event_stream) {
        (Some(end), _) => eprintln!(
            "{}: bounded backfill of blocks {:?}..={end}",
            venue.exchange(),
            config.start
        ),
        (None, Some(endpoint)) => eprintln!(
            "{}: following chain event stream {endpoint}, from {}",
            venue.exchange(),
            match config.start {
                Some(start) => format!("block {start} if there is no checkpoint"),
                None => "the checkpoint, else the finalized head".to_string(),
            }
        ),
        (None, None) => eprintln!(
            "{}: following finalized blocks, from {}",
            venue.exchange(),
            match config.start {
                Some(start) => format!("block {start} if there is no checkpoint"),
                None => "the checkpoint, else the finalized head".to_string(),
            }
        ),
    }
    match config.end {
        Some(end) => {
            let (finalized, _) = rpc.finalized_head().await?;
            ensure!(
                end <= finalized,
                "END_BLOCK {end} is not finalized yet (finalized: {finalized})"
            );
            let start = config
                .start
                .context("START_BLOCK is required with END_BLOCK")?;
            let settings = config.settings(false);
            let mut engine = Engine::open(venue, source, &settings, start).await?;
            let mut no_live = NoLive;
            engine
                .record_to(source, &settings, &mut no_live, end)
                .await?;
            engine.finish(source, &settings).await
        }
        None => {
            let label = venue.exchange();
            let session = label.to_ascii_lowercase();
            let mut sink = NatsLiveSink::from_env(publisher, &session, "default");
            let proposed = NatsLiveSink::from_env(
                &format!("{publisher}-proposed"),
                &format!("{session}-proposed"),
                PROPOSED_CHANNEL,
            );
            if let Some(endpoint) = &config.event_stream {
                let (rpc_finalized, _) = rpc.finalized_head().await?;
                let start = match config.start {
                    Some(start) => start,
                    None => {
                        eprintln!(
                            "{label}: no START_BLOCK; starting at finalized block {rpc_finalized}"
                        );
                        rpc_finalized
                    }
                };
                let settings = config.settings(true);
                let mut engine = Engine::open(venue, source, &settings, start).await?;
                eprintln!(
                    "{label} recording starting at block {}",
                    engine.next_block()
                );
                if engine.next_block() <= rpc_finalized {
                    engine
                        .record_to(source, &settings, &mut sink, rpc_finalized)
                        .await?;
                    let (latest_finalized, _) = rpc.finalized_head().await?;
                    if engine.next_block() <= latest_finalized {
                        engine
                            .record_to(source, &settings, &mut sink, latest_finalized)
                            .await?;
                    }
                }
                let mut stream = ChainEventStream::connect(endpoint)
                    .await?
                    .with_read_timeout(config.event_stream_read_timeout);
                return follow_event_stream(
                    &mut engine,
                    source,
                    &settings,
                    &mut stream,
                    &mut sink,
                    proposed,
                )
                .await;
            }
            let start = match config.start {
                Some(start) => start,
                None => {
                    let (finalized, _) = rpc.finalized_head().await?;
                    eprintln!("{label}: no START_BLOCK; starting at finalized block {finalized}");
                    finalized
                }
            };
            let mut tracker = MonadBlockTracker::new(rpc, label);
            follow(
                venue,
                source,
                &config.settings(true),
                start,
                &mut tracker,
                &mut sink,
                proposed,
            )
            .await
        }
    }
}

/// Record each block once it is finalized, publishing it on the `default`
/// channel, and publish each proposed block on the proposed channel as soon as
/// its receipts are in (see [`super::speculative`]). Live publishing starts
/// after the first catch-up, so a restart's re-fetch of the open window stays
/// silent.
///
/// A proposal's receipts are fetched while the loop goes on waiting for heads,
/// so a slow fetch never holds up a finalized block. Recording a finalized
/// block holds up a fetch that finishes meanwhile, by about one round trip.
async fn follow<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    settings: &EngineSettings<'_>,
    start: u64,
    tracker: &mut MonadBlockTracker,
    sink: &mut impl LiveSink,
    proposed: impl LiveSink,
) -> Result<()> {
    let label = venue.exchange();
    let mut engine = Engine::open(venue, source, settings, start).await?;
    eprintln!(
        "{label} recording starting at block {}",
        engine.next_block()
    );
    let finalized = tracker
        .finalized_after(engine.next_block().saturating_sub(1))
        .await?;
    remember_finalized_head(tracker, source);
    engine.record_to(source, settings, sink, finalized).await?;
    engine.start_live(sink);
    let mut speculator = Speculator::new(proposed, settings.snapshot_ns);
    speculator.start(&engine);
    let mut fetch: Option<(u64, ProposedBlock, Pin<Box<ProposedLogs<'_>>>)> = None;
    loop {
        // A fetch the book has moved past, or one from before a resync, would
        // only be dropped when it lands; let the right one start now.
        if let Some((generation, block, _)) = &fetch
            && (*generation != speculator.generation() || block.number <= speculator.base())
        {
            fetch = None;
        }
        if fetch.is_none()
            && let Some(block) = speculator.next_fetch()
        {
            let filters = engine.venue().log_filters();
            let generation = speculator.generation();
            let request = block.clone();
            let logs = Box::pin(async move { source.proposed_logs(&filters, &request).await });
            fetch = Some((generation, block, logs));
        }
        tokio::select! {
            event = tracker.next_event() => {
                let mut events = vec![event?];
                events.extend(tracker.ready_events()?);
                for event in events {
                    if let BlockEvent::Proposed(head) = event
                        && let Some(block) = proposed_block(&head)
                    {
                        speculator.on_proposed(block);
                    }
                }
                remember_finalized_head(tracker, source);
                let Some(finalized) = tracker.finalized().map(|head| head.number) else {
                    continue;
                };
                if finalized < engine.next_block() {
                    continue;
                }
                let mut tee = Tee::new(sink, speculator.base());
                engine.record_to(source, settings, &mut tee, finalized).await?;
                let forwarded = tee.into_forwarded();
                speculator.on_finalized(&engine, source, forwarded).await?;
            }
            logs = async { fetch.as_mut().expect("guarded").2.as_mut().await }, if fetch.is_some() => {
                let (generation, block, _) = fetch.take().expect("guarded");
                match logs {
                    Ok(Some(logs)) => speculator.apply_proposed(&mut engine, generation, block, logs),
                    Ok(None) => speculator.give_up(&block),
                    Err(error) => {
                        eprintln!(
                            "{label}: proposed block {} receipts failed: {error:#}",
                            block.number
                        );
                        speculator.give_up(&block);
                    }
                }
            }
        }
    }
}

/// A proposed block's logs on their way: see [`LogSource::proposed_logs`].
type ProposedLogs<'a> = dyn Future<Output = Result<Option<Vec<RpcLog>>>> + 'a;

/// Cache the finalized head's header, which its announcement carries, so
/// recording it does not fetch it again.
fn remember_finalized_head(tracker: &MonadBlockTracker, source: &impl LogSource) {
    if let Some(head) = tracker.finalized().and_then(announced_block) {
        source.remember_block(head);
    }
}

/// A proposal as the proposed channel needs it. `None` for one without a
/// timestamp, which a `monadNewHeads` proposal always has.
fn proposed_block(head: &MonadHead) -> Option<ProposedBlock> {
    Some(ProposedBlock {
        number: head.number,
        hash: head.hash.clone(),
        parent_hash: head.parent_hash.clone(),
        timestamp_ns: i64::try_from(head.timestamp_s)
            .ok()?
            .checked_mul(SECOND_NS)
            .filter(|ns| *ns > 0)?,
        logs_bloom: head.logs_bloom.clone(),
    })
}

/// The header a `monadNewHeads` announcement carries, so recording the block
/// does not fetch it again. `None` for a head learned over RPC (after a
/// reconnect, or when polling), which carries the hash but no timestamp.
fn announced_block(head: &MonadHead) -> Option<BlockRef> {
    if head.block_id.is_empty() || head.timestamp_s == 0 {
        return None;
    }
    Some(BlockRef {
        number: head.number,
        hash: head.hash.clone(),
        timestamp_ns: i64::try_from(head.timestamp_s)
            .ok()?
            .checked_mul(SECOND_NS)?,
    })
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &super::MarketKey,
        _: i64,
        _: i64,
        _: Vec<monte_engine::MarketDataUpdate>,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::test_env::with_env;

    /// A recorder with no spool records into a tree nothing ever registers or
    /// uploads, which looks identical to working. Refuse it rather than warn.
    #[test]
    fn an_unset_segment_spool_is_refused() {
        with_env(&env_with(&[("MARKET_DATA_SEGMENT_SPOOL", None)]), || {
            let Err(error) = RunConfig::from_env() else {
                panic!("unset spool must be refused");
            };
            assert!(
                format!("{error:#}").contains("MARKET_DATA_SEGMENT_SPOOL is required"),
                "unexpected error: {error:#}"
            );
        });
    }

    fn head(block_id: &str, timestamp_s: u64) -> MonadHead {
        MonadHead {
            number: 42,
            block_id: block_id.to_owned(),
            hash: "0x2a".to_owned(),
            parent_hash: String::new(),
            timestamp_s,
            state: crate::monad_blocks::CommitState::Finalized,
            logs_bloom: None,
        }
    }

    #[test]
    fn an_announced_head_carries_its_header() {
        assert_eq!(
            announced_block(&head("0xid", 1_700_000_000)),
            Some(BlockRef {
                number: 42,
                hash: "0x2a".to_owned(),
                timestamp_ns: 1_700_000_000 * SECOND_NS,
            })
        );
    }

    /// A head read over RPC has no timestamp; caching it would stamp the
    /// block at the epoch.
    #[test]
    fn a_head_learned_over_rpc_is_not_a_header() {
        assert_eq!(announced_block(&head("", 0)), None);
    }

    const BASE: [(&str, Option<&str>); 7] = [
        ("MARKET_DATA_ROOT", Some("/tmp/onchain-run-tests")),
        ("START_BLOCK", None),
        ("END_BLOCK", None),
        ("FOLLOW", None),
        ("ONCHAIN_EVENT_STREAM_URL", None),
        ("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
    ];

    fn env_with(overrides: &[(&str, Option<&str>)]) -> Vec<(&'static str, Option<&'static str>)> {
        let mut vars = BASE.to_vec();
        for (key, value) in overrides {
            let key: &'static str = Box::leak(key.to_string().into_boxed_str());
            let value = value.map(|v| &*Box::leak(v.to_string().into_boxed_str()));
            vars.retain(|(existing, _)| existing != &key);
            vars.push((key, value));
        }
        vars
    }

    #[test]
    fn end_block_alone_decides_the_mode_for_every_venue() {
        // No END_BLOCK means follow, which is what every on-chain writer meant
        // before the engine existed; no venue has to opt in with FOLLOW.
        with_env(&env_with(&[]), || {
            let config = RunConfig::from_env().unwrap();
            assert!(config.end.is_none());
            assert!(config.start.is_none(), "start at the finalized head");
        });
        with_env(
            &env_with(&[("START_BLOCK", Some("10")), ("END_BLOCK", Some("20"))]),
            || {
                let config = RunConfig::from_env().unwrap();
                assert_eq!((config.start, config.end), (Some(10), Some(20)));
            },
        );
        // A start block alone still selects follow mode.
        with_env(&env_with(&[("START_BLOCK", Some("10"))]), || {
            let config = RunConfig::from_env().unwrap();
            assert_eq!((config.start, config.end), (Some(10), None));
        });
    }

    #[test]
    fn follow_must_agree_with_end_block_rather_than_override_it() {
        for (follow, end) in [("false", None), ("true", Some("20"))] {
            with_env(
                &env_with(&[
                    ("FOLLOW", Some(follow)),
                    ("END_BLOCK", end),
                    ("START_BLOCK", Some("10")),
                ]),
                || {
                    let error = match RunConfig::from_env() {
                        Err(error) => error.to_string(),
                        Ok(_) => panic!("FOLLOW contradicting END_BLOCK must be rejected"),
                    };
                    assert!(error.contains("contradicts END_BLOCK"), "{error}");
                },
            );
        }
        // Agreeing is accepted, so existing services that set it keep working.
        with_env(&env_with(&[("FOLLOW", Some("true"))]), || {
            assert!(RunConfig::from_env().unwrap().end.is_none());
        });
    }

    #[test]
    fn end_block_still_requires_a_start_block() {
        with_env(&env_with(&[("END_BLOCK", Some("20"))]), || {
            let error = match RunConfig::from_env() {
                Err(error) => error.to_string(),
                Ok(_) => panic!("END_BLOCK without START_BLOCK must be rejected"),
            };
            assert!(error.contains("START_BLOCK is required"), "{error}");
        });
    }

    #[test]
    fn event_stream_url_is_optional_and_blank_is_unset() {
        with_env(&env_with(&[]), || {
            assert_eq!(RunConfig::from_env().unwrap().event_stream, None);
        });
        with_env(
            &env_with(&[("ONCHAIN_EVENT_STREAM_URL", Some("   "))]),
            || {
                assert_eq!(RunConfig::from_env().unwrap().event_stream, None);
            },
        );
        with_env(
            &env_with(&[("ONCHAIN_EVENT_STREAM_URL", Some("tcp://127.0.0.1:7172"))]),
            || {
                assert_eq!(
                    RunConfig::from_env().unwrap().event_stream,
                    Some(EventStreamEndpoint::Tcp("127.0.0.1:7172".into()))
                );
            },
        );
        with_env(
            &env_with(&[(
                "ONCHAIN_EVENT_STREAM_URL",
                Some("unix:///run/monad-exec.sock"),
            )]),
            || {
                assert_eq!(
                    RunConfig::from_env().unwrap().event_stream,
                    Some(EventStreamEndpoint::Unix(PathBuf::from(
                        "/run/monad-exec.sock"
                    )))
                );
            },
        );
    }

    #[test]
    fn event_stream_url_is_validated_in_follow_mode_and_ignored_in_backfill() {
        with_env(
            &env_with(&[("ONCHAIN_EVENT_STREAM_URL", Some("http://127.0.0.1:7172"))]),
            || {
                let error = match RunConfig::from_env() {
                    Err(error) => error.to_string(),
                    Ok(_) => panic!("invalid scheme in follow mode must be rejected"),
                };
                assert!(
                    error.contains("unsupported ONCHAIN_EVENT_STREAM_URL"),
                    "{error}"
                );
            },
        );
        with_env(
            &env_with(&[
                ("START_BLOCK", Some("10")),
                ("END_BLOCK", Some("20")),
                ("ONCHAIN_EVENT_STREAM_URL", Some("tcp://127.0.0.1:7172")),
            ]),
            || {
                let config = RunConfig::from_env().unwrap();
                assert_eq!(config.event_stream, None);
            },
        );
    }

    #[test]
    fn event_stream_read_timeout_defaults_when_unset_or_blank_and_validates_positive_secs() {
        with_env(&env_with(&[]), || {
            assert_eq!(
                RunConfig::from_env().unwrap().event_stream_read_timeout,
                DEFAULT_EVENT_STREAM_READ_TIMEOUT
            );
        });
        for blank in ["", "   "] {
            with_env(
                &env_with(&[("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", Some(blank))]),
                || {
                    assert_eq!(
                        RunConfig::from_env().unwrap().event_stream_read_timeout,
                        DEFAULT_EVENT_STREAM_READ_TIMEOUT
                    );
                },
            );
        }
        with_env(
            &env_with(&[("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", Some(" 15 "))]),
            || {
                assert_eq!(
                    RunConfig::from_env().unwrap().event_stream_read_timeout,
                    Duration::from_secs(15)
                );
            },
        );
        with_env(
            &env_with(&[("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", Some("0"))]),
            || {
                let error = match RunConfig::from_env() {
                    Err(error) => format!("{error:#}"),
                    Ok(_) => panic!("zero timeout must be rejected"),
                };
                assert!(error.contains("must be positive"), "{error}");
            },
        );
        for invalid in ["abc", "-5", "1.5"] {
            with_env(
                &env_with(&[("ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS", Some(invalid))]),
                || {
                    let error = match RunConfig::from_env() {
                        Err(error) => format!("{error:#}"),
                        Ok(_) => panic!("non-numeric timeout {invalid:?} must be rejected"),
                    };
                    assert!(
                        error.contains("invalid ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS"),
                        "{error}"
                    );
                },
            );
        }
    }
}
