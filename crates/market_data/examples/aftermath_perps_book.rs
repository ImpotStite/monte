//! Rebuild Aftermath Perpetuals books from finalized Sui checkpoints and check
//! that every event reconciles.
//!
//! ```sh
//! cargo run -p monte-market-data --example aftermath_perps_book -- \
//!     https://fullnode.mainnet.sui.io:443 --last 2000
//! ```
//!
//! Reads checkpoints over gRPC, decodes the venue's order events, and applies
//! them to one book per market. A book that starts mid-stream cannot hold the
//! orders posted before it started, so events for those are counted apart
//! from real anomalies: an order this run saw posted that later fails to
//! reconcile. `--fixture PATH` also writes the decoded events as JSON lines.
//!
//! `--verify` then reads each market's on-chain order book object as of the
//! last checkpoint, over GraphQL, and compares its best bid and ask with the
//! rebuilt book's. A rebuilt side that is better than the chain's holds an
//! order the chain no longer does, which is an error. A side that is worse is
//! missing an order posted before the run started, which is expected.
//! Read-only: it sends no transaction.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;

use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use monte_core::Side;
use monte_market_data::aftermath_perps::book::{Anomaly, Applied, PerpsBook};
use monte_market_data::aftermath_perps::events::{
    EVENTS_MODULE, MarketId, PerpsEvent, decode_event, raw_to_f64,
};
use monte_venues::sui::chain::{CheckpointEvents, CheckpointFeed};

/// A public full node answers 429 well below this many requests at once.
const DEFAULT_IN_FLIGHT: usize = 3;
const MAX_ATTEMPTS: u32 = 8;

/// One checkpoint's events, retried with backoff while the node throttles.
async fn fetch(mut feed: CheckpointFeed, sequence: u64) -> Result<CheckpointEvents> {
    let mut delay = std::time::Duration::from_millis(250);
    for attempt in 1.. {
        match feed.events(sequence).await {
            Ok(events) => return Ok(events),
            Err(err) if attempt < MAX_ATTEMPTS => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(std::time::Duration::from_secs(8));
                let _ = err;
            }
            Err(err) => {
                return Err(err).with_context(|| format!("checkpoint {sequence}"));
            }
        }
    }
    unreachable!("the loop returns")
}

struct Args {
    endpoint: String,
    from: Option<u64>,
    count: u64,
    fixture: Option<String>,
    markets: Vec<MarketId>,
    depth: usize,
    in_flight: usize,
    verify: bool,
    graphql: String,
}

fn parse_args() -> Result<Args> {
    let mut args = std::env::args().skip(1);
    let endpoint = args.next().context(
        "usage: aftermath_perps_book GRPC_URL (--last N | --from SEQ --count N) \
         [--market 0x..]... [--fixture PATH] [--depth N] [--in-flight N] [--verify] [--graphql URL]",
    )?;
    let mut parsed = Args {
        endpoint,
        from: None,
        count: 0,
        fixture: None,
        markets: Vec::new(),
        depth: 5,
        in_flight: DEFAULT_IN_FLIGHT,
        verify: false,
        graphql: "https://graphql.mainnet.sui.io/graphql".to_owned(),
    };
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--last" | "--count" => parsed.count = value()?.parse()?,
            "--from" => parsed.from = Some(value()?.parse()?),
            "--fixture" => parsed.fixture = Some(value()?),
            "--depth" => parsed.depth = value()?.parse()?,
            "--in-flight" => parsed.in_flight = value()?.parse()?,
            "--verify" => parsed.verify = true,
            "--graphql" => parsed.graphql = value()?,
            "--market" => parsed
                .markets
                .push(MarketId::from_hex(&value()?).context("--market takes a 0x object ID")?),
            other => bail!("unknown argument {other}"),
        }
    }
    if parsed.count == 0 {
        bail!("give --last N, or --from SEQ --count N");
    }
    Ok(parsed)
}

#[derive(Default)]
struct MarketStats {
    posted: u64,
    canceled: u64,
    fills: u64,
    /// Orders a match removed without trading any of their size.
    removed_in_match: u64,
    /// Cancels and fills of orders posted before this run started.
    before_start: u64,
    anomalies: Vec<String>,
}

#[derive(Default)]
struct Run {
    books: BTreeMap<MarketId, PerpsBook>,
    stats: BTreeMap<MarketId, MarketStats>,
    /// Every order ID this run saw posted, per market.
    seen: HashMap<MarketId, HashSet<u128>>,
    /// Maker fills by side in the transaction being read, to check against
    /// the taker totals that follow them.
    pending: HashMap<MarketId, (u128, u128)>,
    taker_mismatches: Vec<String>,
    events: u64,
}

impl Run {
    fn record(&mut self, market: MarketId, applied: &Applied, place: &str) {
        let stats = self.stats.entry(market).or_default();
        let Some(anomaly) = &applied.anomaly else {
            return;
        };
        let seen = self.seen.entry(market).or_default();
        match anomaly {
            Anomaly::UnknownOrder { order_id } if !seen.contains(order_id) => {
                stats.before_start += 1;
            }
            other => stats.anomalies.push(format!("{place}: {other:?}")),
        }
    }

    fn apply(&mut self, event: &PerpsEvent, place: &str) {
        self.events += 1;
        match event {
            PerpsEvent::PostedOrder(order) => {
                let applied = self
                    .books
                    .entry(order.market)
                    .or_default()
                    .apply_posted(order);
                self.stats.entry(order.market).or_default().posted += 1;
                self.record(order.market, &applied, place);
                self.seen
                    .entry(order.market)
                    .or_default()
                    .insert(order.order_id);
            }
            PerpsEvent::CanceledOrder(order) => {
                let applied = self
                    .books
                    .entry(order.market)
                    .or_default()
                    .apply_canceled(order);
                self.stats.entry(order.market).or_default().canceled += 1;
                self.record(order.market, &applied, place);
            }
            PerpsEvent::FilledMakerOrders(makers) => {
                for fill in &makers.fills {
                    let applied = self.books.entry(fill.market).or_default().apply_fill(fill);
                    self.stats.entry(fill.market).or_default().fills += 1;
                    self.record(fill.market, &applied, place);
                    // A fill that only removed size prints no trade.
                    let Some(trade) = applied.trade else {
                        self.stats.entry(fill.market).or_default().removed_in_match += 1;
                        continue;
                    };
                    let totals = self.pending.entry(fill.market).or_default();
                    match trade.taker_side {
                        Side::Sell => totals.0 += u128::from(trade.size_raw),
                        Side::Buy => totals.1 += u128::from(trade.size_raw),
                    }
                }
            }
            PerpsEvent::FilledTakerOrder(taker) => {
                // Taker totals are 18-decimal; maker sizes are 9-decimal.
                let (sold, bought) = self.pending.remove(&taker.market).unwrap_or_default();
                let expected = (
                    taker.base_asset_delta_ask.to_f64(),
                    taker.base_asset_delta_bid.to_f64(),
                );
                let got = (sold as f64 / 1e9, bought as f64 / 1e9);
                let close = |a: f64, b: f64| (a - b).abs() <= 1e-9 * a.abs().max(1.0);
                if !close(expected.0, got.0) || !close(expected.1, got.1) {
                    self.taker_mismatches.push(format!(
                        "{place}: taker sold {} bought {}, maker fills sum to {} and {}",
                        expected.0, expected.1, got.0, got.1
                    ));
                }
            }
        }
    }
}

fn fixture_line(
    checkpoint: &CheckpointEvents,
    event: &monte_venues::sui::chain::ChainEvent,
) -> String {
    serde_json::json!({
        "checkpoint": checkpoint.sequence,
        "timestampMs": checkpoint.timestamp_ms,
        "transactionDigest": event.transaction_digest,
        "transactionIndex": event.transaction_index,
        "eventIndex": event.event_index,
        "type": event.event_type.rsplit("::").next().unwrap_or_default(),
        "contents": hex::encode(&event.contents),
    })
    .to_string()
}

/// How one side of a rebuilt book compares with the chain's best price.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TopOfBook {
    Matches,
    /// The chain has a better price: an order from before the run rests there.
    MissingEarlierOrder,
    /// The rebuilt book has a better price than the chain: it kept an order
    /// the chain dropped.
    Stale,
}

fn compare_top(side: Side, rebuilt: Option<u64>, chain: Option<u64>) -> TopOfBook {
    match (rebuilt, chain) {
        (rebuilt, chain) if rebuilt == chain => TopOfBook::Matches,
        (None, Some(_)) => TopOfBook::MissingEarlierOrder,
        (Some(_), None) => TopOfBook::Stale,
        (Some(rebuilt), Some(chain)) => {
            let rebuilt_is_better = match side {
                Side::Buy => rebuilt > chain,
                Side::Sell => rebuilt < chain,
            };
            if rebuilt_is_better {
                TopOfBook::Stale
            } else {
                TopOfBook::MissingEarlierOrder
            }
        }
        (None, None) => TopOfBook::Matches,
    }
}

/// Each market's on-chain `(best_bid, best_ask)` as of `checkpoint`.
async fn chain_tops(
    graphql: &str,
    checkpoint: u64,
    markets: &[MarketId],
) -> Result<Vec<(Option<u64>, Option<u64>)>> {
    let client = reqwest::Client::new();
    let mut tops = Vec::with_capacity(markets.len());
    for chunk in markets.chunks(20) {
        let fields: String = chunk
            .iter()
            .enumerate()
            .map(|(index, market)| {
                format!(
                    "m{index}: object(address: \"{market}\") {{ objectAt(checkpoint: {checkpoint}) \
                     {{ asMoveObject {{ contents {{ json }} }} }} }} "
                )
            })
            .collect();
        let response: serde_json::Value = client
            .post(graphql)
            .json(&serde_json::json!({ "query": format!("{{ {fields} }}") }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if let Some(errors) = response.get("errors") {
            bail!("GraphQL error reading order books: {errors}");
        }
        for index in 0..chunk.len() {
            let orderbook = &response["data"][format!("m{index}")]["objectAt"]["asMoveObject"]["contents"]
                ["json"]["orderbook"];
            if !orderbook.is_object() {
                bail!(
                    "market {} has no order book at checkpoint {checkpoint}",
                    chunk[index]
                );
            }
            let price = |field: &str| -> Result<Option<u64>> {
                match &orderbook[field] {
                    serde_json::Value::Null => Ok(None),
                    serde_json::Value::String(raw) => Ok(Some(raw.parse()?)),
                    other => bail!("unexpected {field}: {other}"),
                }
            };
            tops.push((price("best_bid_price")?, price("best_ask_price")?));
        }
    }
    Ok(tops)
}

/// Compares every rebuilt book's best bid and ask with the chain's, returning
/// how many sides were stale.
async fn verify_tops(graphql: &str, checkpoint: u64, run: &Run) -> Result<usize> {
    let markets: Vec<MarketId> = run.books.keys().copied().collect();
    let tops = chain_tops(graphql, checkpoint, &markets).await?;
    let (mut matching, mut missing, mut stale) = (0, 0, 0);
    for (market, (chain_bid, chain_ask)) in markets.iter().zip(tops) {
        let book = &run.books[market];
        for (label, side, chain) in [
            ("bid", Side::Buy, chain_bid),
            ("ask", Side::Sell, chain_ask),
        ] {
            let rebuilt = book.best(side).map(|(price, _)| price);
            match compare_top(side, rebuilt, chain) {
                TopOfBook::Matches => matching += 1,
                TopOfBook::MissingEarlierOrder => missing += 1,
                TopOfBook::Stale => {
                    stale += 1;
                    println!("! {market} best {label}: rebuilt {rebuilt:?}, chain {chain:?}");
                }
            }
        }
    }
    println!(
        "\nbest bid and ask against the chain at checkpoint {checkpoint}, {} markets: \
         {matching} sides match, {missing} rest behind an order posted before the run, {stale} stale",
        markets.len()
    );
    Ok(stale)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    let feed = CheckpointFeed::connect(&args.endpoint)?;
    let from = match args.from {
        Some(from) => from,
        None => feed.clone().latest_sequence().await? + 1 - args.count,
    };
    let to = from + args.count;
    eprintln!("reading checkpoints {from}..{to} from {}", args.endpoint);

    let mut fixture = args
        .fixture
        .as_deref()
        .map(|path| std::fs::File::create(path).map(std::io::BufWriter::new))
        .transpose()
        .context("creating the fixture file")?;
    let mut run = Run::default();
    let (mut first_ms, mut last_ms) = (0, 0);

    let mut checkpoints = stream::iter(from..to)
        .map(|sequence| fetch(feed.clone(), sequence))
        .buffered(args.in_flight.max(1));
    while let Some(checkpoint) = checkpoints.next().await {
        let checkpoint = checkpoint?;
        if first_ms == 0 {
            first_ms = checkpoint.timestamp_ms;
        }
        last_ms = checkpoint.timestamp_ms;
        let mut transaction = u64::MAX;
        for event in &checkpoint.events {
            if !event.event_type.starts_with(EVENTS_MODULE) {
                continue;
            }
            if event.transaction_index != transaction {
                transaction = event.transaction_index;
                run.pending.clear();
            }
            let place = format!(
                "checkpoint {} tx {} event {}",
                checkpoint.sequence, event.transaction_digest, event.event_index
            );
            let Some(decoded) = decode_event(&event.event_type, &event.contents)
                .with_context(|| format!("decoding {} at {place}", event.event_type))?
            else {
                continue;
            };
            let wanted =
                |market: &MarketId| args.markets.is_empty() || args.markets.contains(market);
            let market = match &decoded {
                PerpsEvent::PostedOrder(order) => Some(order.market),
                PerpsEvent::CanceledOrder(order) => Some(order.market),
                PerpsEvent::FilledMakerOrders(makers) => makers.fills.first().map(|f| f.market),
                PerpsEvent::FilledTakerOrder(taker) => Some(taker.market),
            };
            if !market.as_ref().is_some_and(wanted) {
                continue;
            }
            if let Some(file) = fixture.as_mut() {
                writeln!(file, "{}", fixture_line(&checkpoint, event))?;
            }
            run.apply(&decoded, &place);
        }
    }
    if let Some(mut file) = fixture {
        file.flush()?;
    }

    println!(
        "{} checkpoints, {:.1}s of chain time, {} book events, {} markets",
        args.count,
        (last_ms - first_ms) as f64 / 1e3,
        run.events,
        run.books.len()
    );
    let mut anomalies = run.taker_mismatches.len();
    for (market, book) in &run.books {
        let stats = &run.stats[market];
        anomalies += stats.anomalies.len();
        println!(
            "\n{market}\n  posted {} canceled {} fills {} removed-in-match {} | resting {} | before-start {} | anomalies {}",
            stats.posted,
            stats.canceled,
            stats.fills,
            stats.removed_in_match,
            book.order_count(),
            stats.before_start,
            stats.anomalies.len()
        );
        for line in stats.anomalies.iter().take(5) {
            println!("  ! {line}");
        }
        for (label, side) in [("ask", Side::Sell), ("bid", Side::Buy)] {
            let mut levels: Vec<_> = book.levels(side).take(args.depth).collect();
            if side == Side::Sell {
                levels.reverse();
            }
            for (price, size) in levels {
                println!(
                    "  {label} {:>16.6} {:>18.6}",
                    raw_to_f64(price),
                    size as f64 / 1e9
                );
            }
        }
    }
    for line in run.taker_mismatches.iter().take(10) {
        println!("! {line}");
    }
    if args.verify {
        anomalies += verify_tops(&args.graphql, to - 1, &run).await?;
    }
    println!("\ntotal anomalies: {anomalies}");
    if anomalies > 0 {
        bail!("{anomalies} events did not reconcile");
    }
    Ok(())
}
