//! Opt-in push-based chain event source for follow-mode on-chain recording.
//!
//! When `ONCHAIN_EVENT_STREAM_URL` is configured, follow-mode recorders read
//! versioned line-delimited JSON (`schema_version: 1`) frames over a TCP
//! (`tcp://host:port` or `host:port`) or Unix domain socket
//! (`unix:///path/to.sock`) stream instead of subscribing to `monadNewHeads`
//! and polling `eth_getBlockReceipts` / `eth_getLogs` on every block.
//!
//! Seeding, startup catch-up, missing-block gap fills, incomplete pushed blocks
//! (`logs_complete: false`), and window-boundary `OnchainVenue::verify`
//! continue to use the underlying [`LogSource`] (usually
//! [`super::source::RpcLogSource`]), preserving exact-once segment writing and
//! restart recovery. Any stream disconnect, EOF, or protocol violation fails
//! fast with an error so the host supervisor restarts the recorder cleanly.
use super::engine::{Engine, EngineSettings};
use super::live::LiveSink;
use super::proposed_logs::{self, ProposedBlock};
use super::source::{LogSource, log_position};
use super::speculative::{Speculator, Tee};
use super::{BlockRef, OnchainVenue};
use crate::evm_rpc::{RpcLog, parse_hex_u64};
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashSet},
    fmt,
    path::PathBuf,
    pin::Pin,
    task::{Context as TaskContext, Poll},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader, ReadBuf};
use tokio::net::TcpStream;

/// Environment variable selecting the push-based chain event stream.
pub(crate) const EVENT_STREAM_URL_ENV: &str = "ONCHAIN_EVENT_STREAM_URL";
/// Environment variable overriding the silent-stream read timeout in seconds.
pub(crate) const EVENT_STREAM_READ_TIMEOUT_SECS_ENV: &str =
    "ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS";
/// Default read timeout for a silent or half-open chain event stream.
pub(crate) const DEFAULT_EVENT_STREAM_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Wire protocol schema version accepted by this client.
pub(crate) const SCHEMA_VERSION: u32 = 1;

const SECOND_NS: i64 = 1_000_000_000;
/// Maximum size of a single line-delimited JSON frame (64 MiB).
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Bounded header cache matching [`super::source::RpcLogSource`].
const HEADER_CACHE_LIMIT: usize = 4_096;
/// Defense-in-depth cap on unconsumed pushed finalized-block log payloads.
const PUSHED_LOG_CACHE_LIMIT: usize = 256;
/// Defense-in-depth cap on unapplied proposed-block log payloads.
const PROPOSED_LOG_CACHE_LIMIT: usize = 256;

/// Parsed destination for [`EVENT_STREAM_URL_ENV`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum EventStreamEndpoint {
    Tcp(String),
    Unix(PathBuf),
}

impl EventStreamEndpoint {
    /// Parse `tcp://host:port`, bare `host:port`, or `unix:///path/to.sock`.
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        ensure!(
            !trimmed.is_empty(),
            "{EVENT_STREAM_URL_ENV} must not be empty"
        );
        if let Some(path) = trimmed.strip_prefix("unix://") {
            ensure!(
                !path.is_empty(),
                "{EVENT_STREAM_URL_ENV}: unix:// URL requires a socket path"
            );
            return Ok(Self::Unix(PathBuf::from(path)));
        }
        if let Some(addr) = trimmed.strip_prefix("tcp://") {
            validate_tcp_addr(addr)?;
            return Ok(Self::Tcp(addr.to_owned()));
        }
        if let Some((scheme, _)) = trimmed.split_once("://") {
            bail!(
                "unsupported {EVENT_STREAM_URL_ENV} scheme `{scheme}://`; \
                 expected tcp://host:port, host:port, or unix:///path"
            );
        }
        validate_tcp_addr(trimmed)?;
        Ok(Self::Tcp(trimmed.to_owned()))
    }
}

impl fmt::Display for EventStreamEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
        }
    }
}

fn validate_tcp_addr(addr: &str) -> Result<()> {
    ensure!(
        !addr.is_empty() && !addr.contains('/') && !addr.chars().any(char::is_whitespace),
        "{EVENT_STREAM_URL_ENV}: invalid TCP address {addr:?}; expected host:port"
    );
    let Some((host, port)) = addr.rsplit_once(':') else {
        bail!("{EVENT_STREAM_URL_ENV}: TCP address {addr:?} is missing :port");
    };
    ensure!(
        !host.is_empty(),
        "{EVENT_STREAM_URL_ENV}: TCP address {addr:?} is missing host"
    );
    if host.starts_with('[') || host.ends_with(']') {
        ensure!(
            host.starts_with('[') && host.ends_with(']') && host.len() > 2,
            "{EVENT_STREAM_URL_ENV}: invalid bracketed IPv6 host in {addr:?}"
        );
    } else if host.contains(':') {
        bail!(
            "{EVENT_STREAM_URL_ENV}: IPv6 host in {addr:?} must be enclosed in brackets, e.g. [::1]:7172"
        );
    }
    let parsed_port: u16 = port.parse().with_context(|| {
        format!("{EVENT_STREAM_URL_ENV}: invalid port {port:?} in TCP address {addr:?}")
    })?;
    ensure!(
        parsed_port > 0,
        "{EVENT_STREAM_URL_ENV}: TCP port must be non-zero in {addr:?}"
    );
    Ok(())
}

/// Validated event decoded from one wire frame on the push stream.
#[derive(Clone, Debug)]
pub(crate) enum ChainEvent {
    ProposedBlock {
        block: ProposedBlock,
        logs: Vec<RpcLog>,
        logs_complete: bool,
    },
    FinalizedBlock {
        block: BlockRef,
        parent_hash: String,
        logs: Vec<RpcLog>,
        logs_complete: bool,
    },
    AbandonedBlock {
        block_number: u64,
        block_hash: String,
    },
    Heartbeat {
        #[allow(dead_code)]
        timestamp_ns: i64,
    },
}

/// Unsigned 64-bit integer accepted as either a JSON integer or an Ethereum
/// `0x`-prefixed hex quantity string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct U64OrHex(u64);

impl<'de> Deserialize<'de> for U64OrHex {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = U64OrHex;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an unsigned 64-bit integer or 0x-prefixed hex quantity string")
            }

            fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
                Ok(U64OrHex(value))
            }

            fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                parse_hex_u64(value)
                    .map(U64OrHex)
                    .map_err(|error| E::custom(format!("invalid hex quantity {value:?}: {error}")))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Deserialize)]
struct SchemaVersionPeek {
    schema_version: Option<u32>,
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum WireFrame {
    ProposedBlock {
        schema_version: u32,
        block_number: U64OrHex,
        block_hash: String,
        parent_hash: String,
        #[serde(default)]
        timestamp_ns: Option<U64OrHex>,
        #[serde(default)]
        timestamp_sec: Option<U64OrHex>,
        #[serde(default)]
        logs_bloom: Option<String>,
        logs: Vec<RpcLog>,
        #[serde(default = "default_true")]
        logs_complete: bool,
    },
    FinalizedBlock {
        schema_version: u32,
        block_number: U64OrHex,
        block_hash: String,
        parent_hash: String,
        #[serde(default)]
        timestamp_ns: Option<U64OrHex>,
        #[serde(default)]
        timestamp_sec: Option<U64OrHex>,
        logs: Vec<RpcLog>,
        #[serde(default = "default_true")]
        logs_complete: bool,
    },
    AbandonedBlock {
        schema_version: u32,
        block_number: U64OrHex,
        block_hash: String,
    },
    Heartbeat {
        schema_version: u32,
        #[serde(default)]
        timestamp_ns: Option<U64OrHex>,
        #[serde(default)]
        timestamp_sec: Option<U64OrHex>,
    },
}

fn ensure_schema_version(version: u32) -> Result<()> {
    ensure!(
        version == SCHEMA_VERSION,
        "unsupported chain event stream schema_version {version} (expected {SCHEMA_VERSION})"
    );
    Ok(())
}

fn resolve_timestamp_ns(
    timestamp_ns: Option<U64OrHex>,
    timestamp_sec: Option<U64OrHex>,
    require_positive: bool,
) -> Result<i64> {
    let ns = match (timestamp_ns, timestamp_sec) {
        (Some(ns), Some(sec)) => {
            let ns = i64::try_from(ns.0).context("timestamp_ns overflows i64")?;
            let sec_i64 = i64::try_from(sec.0).context("timestamp_sec overflows i64")?;
            ensure!(
                ns.div_euclid(SECOND_NS) == sec_i64,
                "timestamp_ns ({ns}) disagrees with timestamp_sec ({sec_i64})"
            );
            ns
        }
        (Some(ns), None) => i64::try_from(ns.0).context("timestamp_ns overflows i64")?,
        (None, Some(sec)) => i64::try_from(sec.0)
            .context("timestamp_sec overflows i64")?
            .checked_mul(SECOND_NS)
            .context("timestamp_sec overflows nanoseconds")?,
        (None, None) => bail!("missing timestamp_ns (or timestamp_sec)"),
    };
    if require_positive {
        ensure!(ns > 0, "timestamp_ns must be positive, got {ns}");
    }
    Ok(ns)
}

fn validate_hex_bytes(value: &str, bytes: usize, label: &str) -> Result<()> {
    let hex = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .ok_or_else(|| anyhow!("{label} must be 0x-prefixed hex, got {value:?}"))?;
    ensure!(
        hex.len() == bytes * 2 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        "{label} must be a {bytes}-byte 0x-prefixed hex string, got {value:?}"
    );
    Ok(())
}

fn validate_logs(block_number: u64, block_hash: &str, logs: &mut [RpcLog]) -> Result<()> {
    let mut seen_positions = HashSet::with_capacity(logs.len());
    for (idx, log) in logs.iter_mut().enumerate() {
        let log_block = parse_hex_u64(&log.block_number).with_context(|| {
            format!("log[{idx}] has invalid blockNumber {:?}", log.block_number)
        })?;
        ensure!(
            log_block == block_number,
            "log[{idx}] blockNumber {log_block} does not match frame block_number {block_number}"
        );
        let tx_idx = parse_hex_u64(&log.transaction_index).with_context(|| {
            format!(
                "log[{idx}] has invalid transactionIndex {:?}",
                log.transaction_index
            )
        })?;
        let log_idx = parse_hex_u64(&log.log_index)
            .with_context(|| format!("log[{idx}] has invalid logIndex {:?}", log.log_index))?;
        if log.removed != Some(true) {
            ensure!(
                seen_positions.insert((tx_idx, log_idx)),
                "log[{idx}] has duplicate (transactionIndex, logIndex) ({tx_idx}, {log_idx}) in block {block_number}"
            );
        }
        ensure!(
            log.removed == Some(true) || log.address.is_some(),
            "log[{idx}].address is required for non-removed logs"
        );
        if let Some(addr) = log.address.as_deref() {
            validate_hex_bytes(addr, 20, &format!("log[{idx}].address"))?;
        }
        for (t_idx, topic) in log.topics.iter().enumerate() {
            validate_hex_bytes(topic, 32, &format!("log[{idx}].topics[{t_idx}]"))?;
        }
        match &log.block_hash {
            Some(hash) => ensure!(
                hash.eq_ignore_ascii_case(block_hash),
                "log[{idx}] blockHash {hash} does not match frame block_hash {block_hash}"
            ),
            None => log.block_hash = Some(block_hash.to_owned()),
        }
        if let Some(ts) = log.block_timestamp.as_deref() {
            parse_hex_u64(ts)
                .with_context(|| format!("log[{idx}] has invalid blockTimestamp {ts:?}"))?;
        }
    }
    Ok(())
}

/// Parse and validate one line-delimited JSON wire frame.
pub(crate) fn parse_wire_frame(line: &str) -> Result<ChainEvent> {
    let trimmed = line.trim();
    ensure!(!trimmed.is_empty(), "empty chain event stream frame");
    let frame: WireFrame = match serde_json::from_str(trimmed) {
        Ok(frame) => frame,
        Err(error) => {
            if let Ok(SchemaVersionPeek {
                schema_version: Some(version),
            }) = serde_json::from_str::<SchemaVersionPeek>(trimmed)
                && version != SCHEMA_VERSION
            {
                bail!(
                    "unsupported chain event stream schema_version {version} (expected {SCHEMA_VERSION})"
                );
            }
            return Err(error).context("invalid chain event stream JSON frame");
        }
    };
    match frame {
        WireFrame::ProposedBlock {
            schema_version,
            block_number,
            block_hash,
            parent_hash,
            timestamp_ns,
            timestamp_sec,
            logs_bloom,
            mut logs,
            logs_complete,
        } => {
            ensure_schema_version(schema_version)?;
            validate_hex_bytes(&block_hash, 32, "ProposedBlock block_hash")?;
            validate_hex_bytes(&parent_hash, 32, "ProposedBlock parent_hash")?;
            let timestamp_ns = resolve_timestamp_ns(timestamp_ns, timestamp_sec, true)
                .context("invalid ProposedBlock timestamp")?;
            validate_logs(block_number.0, &block_hash, &mut logs)
                .context("invalid ProposedBlock logs")?;
            Ok(ChainEvent::ProposedBlock {
                block: ProposedBlock {
                    number: block_number.0,
                    hash: block_hash,
                    parent_hash,
                    timestamp_ns,
                    logs_bloom,
                },
                logs,
                logs_complete,
            })
        }
        WireFrame::FinalizedBlock {
            schema_version,
            block_number,
            block_hash,
            parent_hash,
            timestamp_ns,
            timestamp_sec,
            mut logs,
            logs_complete,
        } => {
            ensure_schema_version(schema_version)?;
            validate_hex_bytes(&block_hash, 32, "FinalizedBlock block_hash")?;
            validate_hex_bytes(&parent_hash, 32, "FinalizedBlock parent_hash")?;
            let timestamp_ns = resolve_timestamp_ns(timestamp_ns, timestamp_sec, true)
                .context("invalid FinalizedBlock timestamp")?;
            validate_logs(block_number.0, &block_hash, &mut logs)
                .context("invalid FinalizedBlock logs")?;
            Ok(ChainEvent::FinalizedBlock {
                block: BlockRef {
                    number: block_number.0,
                    hash: block_hash,
                    timestamp_ns,
                },
                parent_hash,
                logs,
                logs_complete,
            })
        }
        WireFrame::AbandonedBlock {
            schema_version,
            block_number,
            block_hash,
        } => {
            ensure_schema_version(schema_version)?;
            validate_hex_bytes(&block_hash, 32, "AbandonedBlock block_hash")?;
            Ok(ChainEvent::AbandonedBlock {
                block_number: block_number.0,
                block_hash,
            })
        }
        WireFrame::Heartbeat {
            schema_version,
            timestamp_ns,
            timestamp_sec,
        } => {
            ensure_schema_version(schema_version)?;
            let timestamp_ns = resolve_timestamp_ns(timestamp_ns, timestamp_sec, false)
                .context("invalid Heartbeat timestamp")?;
            Ok(ChainEvent::Heartbeat { timestamp_ns })
        }
    }
}

/// Filter `logs` locally against `filters` (`OnchainVenue::log_filters()`),
/// dropping removed logs and sorting in canonical chain order.
///
/// Reuses [`proposed_logs::matches`] so Ethereum address and positional topic
/// filter semantics stay identical across proposed and finalized paths.
pub(crate) fn filter_logs(logs: &[RpcLog], filters: &[JsonValue]) -> Vec<RpcLog> {
    let mut selected: Vec<RpcLog> = logs
        .iter()
        .filter(|log| log.removed != Some(true))
        .filter(|log| {
            filters
                .iter()
                .any(|filter| proposed_logs::matches(filter, log))
        })
        .cloned()
        .collect();
    selected.sort_by_key(log_position);
    selected
}

/// Underlying stream transport for [`ChainEventStream`].
pub(crate) enum Transport {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

/// Asynchronous source of push-delivered chain events.
pub(crate) trait ChainEventReceiver {
    async fn next_event(&mut self) -> Result<ChainEvent>;
}

/// Line-delimited JSON reader over a TCP or Unix domain socket.
pub(crate) struct ChainEventStream<R = Transport> {
    reader: BufReader<R>,
    line_buf: Vec<u8>,
    endpoint: String,
    max_frame_bytes: usize,
    read_timeout: Duration,
}

const DEFAULT_EVENT_STREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

impl ChainEventStream<Transport> {
    /// Connect to a TCP or Unix socket chain event producer with the default
    /// connect timeout.
    pub(crate) async fn connect(endpoint: &EventStreamEndpoint) -> Result<Self> {
        Self::connect_with_timeout(endpoint, DEFAULT_EVENT_STREAM_CONNECT_TIMEOUT).await
    }

    pub(crate) async fn connect_with_timeout(
        endpoint: &EventStreamEndpoint,
        timeout: Duration,
    ) -> Result<Self> {
        let label = endpoint.to_string();
        let transport = match endpoint {
            EventStreamEndpoint::Tcp(addr) => {
                let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
                    .await
                    .map_err(|_| {
                        anyhow!("timed out after {timeout:?} connecting to chain event stream at {label}")
                    })?
                    .with_context(|| {
                        format!("failed to connect to chain event stream at {label}")
                    })?;
                let _ = stream.set_nodelay(true);
                Transport::Tcp(stream)
            }
            #[cfg(unix)]
            EventStreamEndpoint::Unix(path) => {
                let stream = tokio::time::timeout(timeout, tokio::net::UnixStream::connect(path))
                    .await
                    .map_err(|_| {
                        anyhow!("timed out after {timeout:?} connecting to chain event stream at {label}")
                    })?
                    .with_context(|| {
                        format!("failed to connect to chain event stream at {label}")
                    })?;
                Transport::Unix(stream)
            }
            #[cfg(not(unix))]
            EventStreamEndpoint::Unix(path) => {
                bail!(
                    "unix:// chain event streams ({}) are only supported on Unix platforms",
                    path.display()
                );
            }
        };
        Ok(Self::from_reader(transport, label))
    }
}

impl<R: AsyncRead + Unpin> ChainEventStream<R> {
    pub(crate) fn from_reader(reader: R, endpoint: impl Into<String>) -> Self {
        Self {
            reader: BufReader::new(reader),
            line_buf: Vec::with_capacity(4096),
            endpoint: endpoint.into(),
            max_frame_bytes: MAX_FRAME_BYTES,
            read_timeout: DEFAULT_EVENT_STREAM_READ_TIMEOUT,
        }
    }

    pub(crate) fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    /// Read and validate the next wire frame, failing fast on read timeout,
    /// EOF, transport errors, oversized frames, or invalid JSON/schema.
    pub(crate) async fn next_event(&mut self) -> Result<ChainEvent> {
        self.line_buf.clear();
        let limit = (self.max_frame_bytes + 1) as u64;
        let read = tokio::time::timeout(
            self.read_timeout,
            (&mut self.reader)
                .take(limit)
                .read_until(b'\n', &mut self.line_buf),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "chain event stream silent for {:?} ({})",
                self.read_timeout,
                self.endpoint
            )
        })?
        .with_context(|| format!("chain event stream read failed ({})", self.endpoint))?;
        if read == 0 {
            bail!("chain event stream disconnected (EOF) ({})", self.endpoint);
        }
        if self.line_buf.len() > self.max_frame_bytes && self.line_buf.last() != Some(&b'\n') {
            bail!(
                "chain event stream frame exceeds maximum size of {} bytes ({})",
                self.max_frame_bytes,
                self.endpoint
            );
        }
        if self.line_buf.last() != Some(&b'\n') {
            bail!(
                "chain event stream disconnected mid-frame (EOF before newline) ({})",
                self.endpoint
            );
        }
        let line = std::str::from_utf8(&self.line_buf).with_context(|| {
            format!(
                "chain event stream frame is not valid UTF-8 ({})",
                self.endpoint
            )
        })?;
        parse_wire_frame(line)
            .with_context(|| format!("protocol error on chain event stream ({})", self.endpoint))
    }
}

impl<R: AsyncRead + Unpin> ChainEventReceiver for ChainEventStream<R> {
    async fn next_event(&mut self) -> Result<ChainEvent> {
        ChainEventStream::next_event(self).await
    }
}

/// [`LogSource`] backed by pushed finalized blocks in memory, falling back to
/// `fallback` (typically [`super::source::RpcLogSource`]) only for missed or
/// uncached block ranges.
pub(crate) struct PushLogSource<'a, S: LogSource> {
    fallback: &'a S,
    headers: RefCell<BTreeMap<u64, BlockRef>>,
    pushed_logs: RefCell<BTreeMap<u64, Vec<RpcLog>>>,
}

impl<'a, S: LogSource> PushLogSource<'a, S> {
    pub(crate) fn new(fallback: &'a S) -> Self {
        Self {
            fallback,
            headers: RefCell::new(BTreeMap::new()),
            pushed_logs: RefCell::new(BTreeMap::new()),
        }
    }

    /// Cache a pushed finalized block's header and full unfiltered logs.
    pub(crate) fn record_finalized(&self, block: BlockRef, logs: Vec<RpcLog>) {
        let number = block.number;
        self.cache_header(block);
        let mut pushed = self.pushed_logs.borrow_mut();
        pushed.insert(number, logs);
        while pushed.len() > PUSHED_LOG_CACHE_LIMIT {
            pushed.pop_first();
        }
    }

    /// Drop raw log payloads for blocks already recorded through `through`.
    /// Block headers stay in the bounded header cache for window boundary and
    /// `Speculator::on_finalized` lookups.
    pub(crate) fn prune_logs_through(&self, through: u64) {
        let mut pushed = self.pushed_logs.borrow_mut();
        if through == u64::MAX {
            pushed.clear();
        } else {
            *pushed = pushed.split_off(&(through + 1));
        }
    }

    fn cache_header(&self, block: BlockRef) {
        let mut headers = self.headers.borrow_mut();
        headers.insert(block.number, block);
        while headers.len() > HEADER_CACHE_LIMIT {
            headers.pop_first();
        }
    }
}

impl<S: LogSource> LogSource for PushLogSource<'_, S> {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        if from > to {
            return Ok(Vec::new());
        }
        let (mut logs, missing) = {
            let pushed = self.pushed_logs.borrow();
            let missing = missing_ranges_from_map(&pushed, from, to);
            let mut cached = Vec::new();
            for (_, block_logs) in pushed.range(from..=to) {
                cached.extend(filter_logs(block_logs, filters));
            }
            (cached, missing)
        };
        if missing.is_empty() {
            return Ok(logs);
        }
        for (gap_from, gap_to) in missing {
            let expected_hashes: BTreeMap<u64, String> = {
                let headers = self.headers.borrow();
                headers
                    .range(gap_from..=gap_to)
                    .map(|(&height, block)| (height, block.hash.clone()))
                    .collect()
            };
            for (&height, expected_hash) in &expected_hashes {
                let rpc_block = self.fallback.block(height).await.with_context(|| {
                    format!(
                        "fallback RPC failed to fetch canonical header for block {height} \
                         (expected hash {expected_hash})"
                    )
                })?;
                ensure!(
                    rpc_block.number == height,
                    "fallback RPC block {height} number mismatch: RPC returned {}",
                    rpc_block.number
                );
                ensure!(
                    rpc_block.hash.eq_ignore_ascii_case(expected_hash),
                    "fallback RPC block {height} hash mismatch: RPC returned {}, \
                     expected {expected_hash}",
                    rpc_block.hash
                );
            }
            let gap_logs = self.fallback.logs(filters, gap_from, gap_to).await?;
            logs.extend(validate_fallback_gap_logs(
                gap_from,
                gap_to,
                &expected_hashes,
                gap_logs,
            )?);
        }
        logs.sort_by_key(log_position);
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        if let Some(block) = self.headers.borrow().get(&number).cloned() {
            return Ok(block);
        }
        let block = self.fallback.block(number).await?;
        self.cache_header(block.clone());
        Ok(block)
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        if from > to {
            return Ok(());
        }
        let missing = {
            let headers = self.headers.borrow();
            missing_ranges_from_map(&headers, from, to)
        };
        for (gap_from, gap_to) in missing {
            self.fallback.prefetch_blocks(gap_from, gap_to).await?;
        }
        Ok(())
    }

    fn remember_block(&self, block: BlockRef) {
        self.cache_header(block);
    }

    fn cached_block(&self, number: u64) -> Option<BlockRef> {
        self.headers
            .borrow()
            .get(&number)
            .cloned()
            .or_else(|| self.fallback.cached_block(number))
    }
}

/// Contiguous sub-ranges of `[from, to]` absent from `map`.
fn missing_ranges_from_map<V>(map: &BTreeMap<u64, V>, from: u64, to: u64) -> Vec<(u64, u64)> {
    if from > to {
        return Vec::new();
    }
    let mut ranges = Vec::new();
    let mut cursor = from;
    for (&present, _) in map.range(from..=to) {
        if present > cursor {
            ranges.push((cursor, present - 1));
        }
        if present == u64::MAX {
            return ranges;
        }
        cursor = present + 1;
    }
    if cursor <= to {
        ranges.push((cursor, to));
    }
    ranges
}

fn eq_opt_ascii_case(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
        (None, None) => true,
        _ => false,
    }
}

fn rpc_logs_equivalent(a: &RpcLog, b: &RpcLog) -> bool {
    eq_opt_ascii_case(a.address.as_deref(), b.address.as_deref())
        && a.topics.len() == b.topics.len()
        && a.topics
            .iter()
            .zip(&b.topics)
            .all(|(lhs, rhs)| lhs.eq_ignore_ascii_case(rhs))
        && a.data.eq_ignore_ascii_case(&b.data)
        && eq_opt_ascii_case(a.block_hash.as_deref(), b.block_hash.as_deref())
        && a.transaction_hash.eq_ignore_ascii_case(&b.transaction_hash)
}

/// Validate fallback RPC logs for `[gap_from, gap_to]`, checking expected
/// block hashes for remembered headers and deduplicating identical logs across
/// overlapping filters while failing fast on conflicting positions.
fn validate_fallback_gap_logs(
    gap_from: u64,
    gap_to: u64,
    expected_hashes: &BTreeMap<u64, String>,
    gap_logs: Vec<RpcLog>,
) -> Result<Vec<RpcLog>> {
    let mut kept: Vec<RpcLog> = Vec::with_capacity(gap_logs.len());
    let mut seen: BTreeMap<(u64, u64, u64), usize> = BTreeMap::new();
    for (idx, log) in gap_logs.into_iter().enumerate() {
        if log.removed == Some(true) {
            continue;
        }
        let log_block = parse_hex_u64(&log.block_number).with_context(|| {
            format!(
                "fallback RPC log[{idx}] has invalid blockNumber {:?}",
                log.block_number
            )
        })?;
        let tx_idx = parse_hex_u64(&log.transaction_index).with_context(|| {
            format!(
                "fallback RPC log[{idx}] has invalid transactionIndex {:?}",
                log.transaction_index
            )
        })?;
        let log_idx = parse_hex_u64(&log.log_index).with_context(|| {
            format!(
                "fallback RPC log[{idx}] has invalid logIndex {:?}",
                log.log_index
            )
        })?;
        ensure!(
            (gap_from..=gap_to).contains(&log_block),
            "fallback RPC log[{idx}] blockNumber {log_block} is outside requested range {gap_from}..={gap_to}"
        );
        if let Some(expected_hash) = expected_hashes.get(&log_block) {
            let actual_hash = log.block_hash.as_deref().with_context(|| {
                format!("fallback RPC log[{idx}] in block {log_block} is missing blockHash (expected {expected_hash})")
            })?;
            ensure!(
                actual_hash.eq_ignore_ascii_case(expected_hash),
                "fallback RPC log[{idx}] in block {log_block} blockHash {actual_hash} does not match expected finalized hash {expected_hash}"
            );
        }
        let pos = (log_block, tx_idx, log_idx);
        if let Some(&existing_idx) = seen.get(&pos) {
            ensure!(
                rpc_logs_equivalent(&kept[existing_idx], &log),
                "fallback RPC returned conflicting logs at block {log_block} (transactionIndex={tx_idx}, logIndex={log_idx})"
            );
            continue;
        }
        seen.insert(pos, kept.len());
        kept.push(log);
    }
    Ok(kept)
}

/// Drive `engine` and a [`Speculator`] from a push-based [`ChainEventReceiver`].
///
/// The caller is expected to have already opened `engine` and completed initial
/// silent catch-up through the finalized head. This function starts live
/// publishing on both the `default` and `.proposed` channels, then consumes
/// stream events until the stream disconnects or encounters a protocol/recording
/// error.
pub(crate) async fn follow_event_stream<V, S, R, L, P>(
    engine: &mut Engine<V>,
    fallback: &S,
    settings: &EngineSettings<'_>,
    stream: &mut R,
    sink: &mut L,
    proposed: P,
) -> Result<()>
where
    V: OnchainVenue,
    S: LogSource,
    R: ChainEventReceiver,
    L: LiveSink,
    P: LiveSink,
{
    let push_source = PushLogSource::new(fallback);
    // Keep the last finalized block header cached so a minute or segment
    // boundary crossing on the first live block needs no fallback RPC lookup.
    push_source.remember_block(engine.last_block().clone());

    engine.start_live(sink);
    let mut speculator = Speculator::new(proposed, settings.snapshot_ns);
    speculator.start(engine);

    let mut proposed_logs: BTreeMap<(u64, String), Vec<RpcLog>> = BTreeMap::new();
    loop {
        match stream.next_event().await? {
            ChainEvent::ProposedBlock {
                block,
                logs,
                logs_complete,
            } => {
                if !logs_complete || block.number <= speculator.base() {
                    continue;
                }
                let key = (block.number, block.hash.to_ascii_lowercase());
                speculator.on_proposed(block);
                proposed_logs.entry(key).or_insert(logs);
                drain_applicable_proposals(engine, &mut speculator, &mut proposed_logs);
                while proposed_logs.len() > PROPOSED_LOG_CACHE_LIMIT {
                    proposed_logs.pop_last();
                }
            }
            ChainEvent::FinalizedBlock {
                block,
                parent_hash,
                logs,
                logs_complete,
            } => {
                if block.number < engine.next_block() {
                    if let Some(existing) = push_source.cached_block(block.number) {
                        ensure!(
                            existing.hash.eq_ignore_ascii_case(&block.hash),
                            "finalized block {} hash mismatch on chain event stream: \
                             stream sent {}, already recorded {}",
                            block.number,
                            block.hash,
                            existing.hash
                        );
                    }
                    continue;
                }
                if block.number > engine.next_block() {
                    let gap_end = block.number - 1;
                    let parent = fallback.block(gap_end).await.with_context(|| {
                        format!(
                            "failed to verify parent block {gap_end} before gap-fill for finalized block {}",
                            block.number
                        )
                    })?;
                    ensure!(
                        parent_hash.eq_ignore_ascii_case(&parent.hash),
                        "finalized block {} parent_hash mismatch on chain event stream: stream sent parent {}, expected canonical block {} hash {}",
                        block.number,
                        parent_hash,
                        parent.number,
                        parent.hash
                    );
                    let mut tee = Tee::new(sink, speculator.base());
                    engine
                        .record_to(&push_source, settings, &mut tee, gap_end)
                        .await?;
                    let forwarded = tee.into_forwarded();
                    speculator
                        .on_finalized(engine, &push_source, forwarded)
                        .await?;
                    push_source.prune_logs_through(engine.last_block().number);
                }
                let last = engine.last_block();
                debug_assert_eq!(last.number + 1, block.number);
                ensure!(
                    parent_hash.eq_ignore_ascii_case(&last.hash),
                    "finalized block {} parent_hash mismatch on chain event stream: stream sent parent {}, expected canonical block {} hash {}",
                    block.number,
                    parent_hash,
                    last.number,
                    last.hash
                );
                ensure!(
                    block.timestamp_ns >= last.timestamp_ns,
                    "finalized block {} timestamp regressed relative to its parent {}",
                    block.number,
                    last.number
                );
                let finalized_number = block.number;
                if logs_complete {
                    push_source.record_finalized(block, logs);
                } else {
                    push_source.remember_block(block);
                }
                let mut tee = Tee::new(sink, speculator.base());
                engine
                    .record_to(&push_source, settings, &mut tee, finalized_number)
                    .await?;
                let forwarded = tee.into_forwarded();
                speculator
                    .on_finalized(engine, &push_source, forwarded)
                    .await?;
                push_source.prune_logs_through(engine.last_block().number);
                let base = speculator.base();
                proposed_logs.retain(|(number, _), _| *number > base);
                drain_applicable_proposals(engine, &mut speculator, &mut proposed_logs);
            }
            ChainEvent::AbandonedBlock {
                block_number,
                block_hash,
            } => {
                proposed_logs.remove(&(block_number, block_hash.to_ascii_lowercase()));
                speculator.on_abandoned(engine, block_number, &block_hash);
                drain_applicable_proposals(engine, &mut speculator, &mut proposed_logs);
            }
            ChainEvent::Heartbeat { .. } => {}
        }
    }
}

/// Apply every pending proposal extending `speculator`'s book whose pushed logs
/// are buffered locally, filtering against the venue's current `log_filters()`.
fn drain_applicable_proposals<V: OnchainVenue, P: LiveSink>(
    engine: &mut Engine<V>,
    speculator: &mut Speculator<V, P>,
    proposed_logs: &mut BTreeMap<(u64, String), Vec<RpcLog>>,
) {
    while let Some(next) = speculator.next_fetch() {
        let key = (next.number, next.hash.to_ascii_lowercase());
        let Some(raw_logs) = proposed_logs.remove(&key) else {
            speculator.give_up(&next);
            continue;
        };
        let filters = engine.venue().log_filters();
        let filtered = proposed_logs::select(raw_logs, &filters);
        let generation = speculator.generation();
        speculator.apply_proposed(engine, generation, next, filtered);
    }
}

#[cfg(test)]
#[path = "event_stream_tests.rs"]
mod tests;
