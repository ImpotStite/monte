use super::*;
use crate::avro_files::{require_segment_spool, write_segment_spool_event};
use anyhow::{anyhow, bail};
use apache_avro::{Schema, Writer};
use monte_venues::{
    aftermath_perps::definition as af,
    atlas, based, binance, bitget, bybit, cdc, extended, gate,
    hellotrade::{self, HelloTradeNetwork},
    hyperliquid, kalshi, kucoin, lighter, okx, qfex, travix,
};
mod forward_fill;
mod history;
use reqwest::Client;
use serde_json::{Value, json};
use std::{collections::BTreeSet, env, fs, time::Duration};

const MS: u64 = 1_000_000;
// How far apart a stock's dividend and the regular Binance settlement may be.
// They were 1 to 11 ms apart through June 2026 and about a second since.
const BINANCE_DIVIDEND_MAX_DELAY: u64 = 10 * SECOND;

#[derive(Debug, Deserialize)]
struct Market {
    venue: String,
    native: String,
}

fn one_definition<T: Serialize>(response: Result<Vec<T>, String>) -> Result<Value> {
    let [definition]: [T; 1] = response
        .map_err(anyhow::Error::msg)?
        .try_into()
        .map_err(|_| anyhow!("expected exactly one funding market definition"))?;
    Ok(serde_json::to_value(definition)?)
}

impl Market {
    fn explicit(id: &str) -> Result<Self> {
        let (venue, symbol) = id.split_once('.').context("expected VENUE.SYMBOL")?;
        ensure!(is_perp_instrument(id), "expected a perpetual instrument");
        let suffix = match venue {
            "BINANCE" | "BYBIT" | "BASED" | "BITGET" => ("P", ""),
            "HELLOTRADE" | "HYPERLIQUID" if !symbol.contains('.') => ("USDCP", ""),
            "OKX" => ("USDTP", "-USDT-SWAP"),
            "GATE" => ("USDTP", "_USDT"),
            "QFEX" => ("USDP", "-USD"),
            "EXTENDED" => ("USDCP", "-USD"),
            "CDC" => ("USDP", "USD-PERP"),
            "TRAVIX" => ("USDCP", "-USDC"),
            _ => bail!("use --venue and --native for this market"),
        };
        let base = symbol
            .strip_suffix(suffix.0)
            .context("use --venue and --native for this market")?;
        Ok(Self {
            venue: venue.into(),
            native: format!("{base}{}", suffix.1),
        })
    }

    async fn definition(
        &self,
        http: &Client,
        segment: Option<&Path>,
    ) -> Result<(Value, Option<u64>)> {
        let symbol = self.native.clone();
        ensure!(
            !symbol.is_empty() && !symbol.contains('/') && symbol != "." && symbol != "..",
            "invalid native ID"
        );
        if let Some(path) = segment {
            return Ok((self.hellotrade_definition(path)?, None));
        }
        let definition = match self.venue.as_str() {
            "BINANCE" => one_definition(
                binance::fetch_definitions(
                    http,
                    binance::DEFAULT_SPOT_REST_URL,
                    binance::DEFAULT_USDM_REST_URL,
                    &[binance::MarketId {
                        category: binance::Category::Perp,
                        symbol,
                    }],
                )
                .await,
            ),
            "BYBIT" => one_definition(
                bybit::fetch_definitions(
                    http,
                    bybit::DEFAULT_REST_URL,
                    &[bybit::MarketId {
                        category: bybit::Category::Linear,
                        symbol,
                    }],
                )
                .await,
            ),
            "HELLOTRADE" => one_definition(
                hellotrade::market::fetch_definitions(
                    HelloTradeNetwork::Mainnet.market_data_url(),
                    &[symbol],
                )
                .await,
            ),
            "HYPERLIQUID" => {
                ensure!(
                    !hyperliquid::is_spot_coin(&symbol) && !hyperliquid::is_outcome_coin(&symbol),
                    "expected a perp coin"
                );
                one_definition(
                    hyperliquid::fetch_definitions(http, hyperliquid::DEFAULT_INFO_URL, &[symbol])
                        .await,
                )
            }
            "AFPERPS" => Ok(serde_json::to_value(
                crate::aftermath_perps::fetch_market_definition(
                    &env::var("SUI_GRAPHQL_URL").unwrap_or_else(|_| {
                        monte_venues::sui::chain::objects::MAINNET_GRAPHQL.into()
                    }),
                    af::DEFAULT_API_URL,
                    &symbol,
                )
                .await?,
            )?),
            "ATLAS" => one_definition(
                atlas::fetch_definitions(http, atlas::DEFAULT_API_URL, &[symbol.parse()?]).await,
            ),
            "LIGHTER" => one_definition(
                lighter::fetch_definitions(http, lighter::DEFAULT_REST_URL, &[symbol.parse()?])
                    .await,
            ),
            "OKX" => one_definition(
                okx::fetch_definitions(
                    http,
                    okx::DEFAULT_REST_URL,
                    &[okx::MarketId { inst_id: symbol }],
                )
                .await,
            ),
            "CDC" => one_definition(
                cdc::fetch_definitions(
                    http,
                    cdc::DEFAULT_REST_URL,
                    &[cdc::MarketId {
                        instrument_name: symbol,
                    }],
                )
                .await,
            ),
            "EXTENDED" => one_definition(
                extended::fetch_definitions(extended::DEFAULT_REST_URL, &[symbol]).await,
            ),
            "GATE" => one_definition(
                gate::fetch_definitions(
                    http,
                    gate::DEFAULT_REST_URL,
                    &[gate::MarketId {
                        category: gate::Category::Perp,
                        symbol,
                    }],
                )
                .await,
            ),
            "BITGET" => one_definition(
                bitget::fetch_definitions(
                    http,
                    bitget::DEFAULT_REST_URL,
                    &[bitget::MarketId {
                        category: bitget::Category::Perp,
                        symbol,
                    }],
                )
                .await,
            ),
            "KUCOIN" => one_definition(
                kucoin::fetch_definitions(
                    http,
                    kucoin::DEFAULT_REST_URL,
                    &[kucoin::MarketId {
                        category: kucoin::Category::Perp,
                        symbol,
                    }],
                )
                .await,
            ),
            "BASED" => one_definition(
                based::fetch_definitions(
                    http,
                    based::DEFAULT_MAINNET_REST_URL,
                    based::DEFAULT_MAINNET_REST_URL,
                    &[based::MarketId {
                        category: based::Category::Perp,
                        symbol,
                    }],
                )
                .await,
            ),
            "TRAVIX" => one_definition(
                travix::fetch_definitions(http, travix::DEFAULT_REST_URL, &[symbol]).await,
            ),
            "QFEX" => Ok(serde_json::to_value(
                qfex::resolve_market(http, qfex::DEFAULT_REST_URL, &symbol)
                    .await
                    .map_err(anyhow::Error::msg)?,
            )?),
            "KALSHI" => {
                let info = kalshi::KalshiRestClient::new(kalshi::DEFAULT_REST_URL, None)
                    .map_err(anyhow::Error::msg)?
                    .fetch_market(kalshi::KalshiCategory::Perp, &symbol)
                    .await
                    .map_err(anyhow::Error::msg)?;
                let hours = kalshi_interval(info.asset_class.as_deref())?;
                return Ok((serde_json::to_value(info.definition)?, Some(hours)));
            }
            _ => bail!("unsupported funding venue"),
        }?;
        Ok((definition, None))
    }

    fn parse_bounded(&self, data: &Value) -> Result<Vec<Settlement>> {
        let (list, key) = match self.venue.as_str() {
            "BYBIT" => {
                ensure!(
                    data["retCode"] == 0,
                    "Bybit funding history: {}",
                    data["retMsg"]
                );
                (&data["result"]["list"], "fundingRateTimestamp")
            }
            "BINANCE" | "BASED" => (data, "fundingTime"),
            _ => (data, "time"),
        };
        let mut rows = Vec::new();
        for value in list.as_array().context("invalid funding response")? {
            if self.venue != "HYPERLIQUID" {
                ensure!(value["symbol"] == self.native, "unexpected funding symbol")
            } else {
                ensure!(value["coin"] == self.native, "unexpected funding coin")
            }
            let ms = match &value[key] {
                Value::String(s) => s.parse()?,
                n => n.as_u64().context("missing settlement time")?,
            };
            let row = Settlement {
                timestamp_ns: ms.checked_mul(MS).context("invalid settlement time")?,
                funding_rate: value["fundingRate"]
                    .as_str()
                    .context("missing rate")?
                    .parse()?,
                reference_price: match &value["markPrice"] {
                    Value::Null => None,
                    Value::String(s) if s.is_empty() => None,
                    v => Some(v.as_str().context("invalid mark price")?.parse()?),
                },
            };
            row.validate()?;
            rows.push(row);
        }
        Ok(rows)
    }

    async fn binance_interval(&self, http: &Client) -> Result<Option<u64>> {
        let url = format!("{}/fapi/v1/fundingInfo", binance::DEFAULT_USDM_REST_URL);
        self.parse_binance_interval(&history::fetch(http.get(url)).await?)
    }

    /// The funding interval in hours, or `None` for a market Binance leaves out.
    fn parse_binance_interval(&self, data: &Value) -> Result<Option<u64>> {
        let list = data.as_array().context("invalid Binance funding info")?;
        let Some(info) = list.iter().find(|info| info["symbol"] == self.native) else {
            return Ok(None);
        };
        let hours = info["fundingIntervalHours"]
            .as_u64()
            .filter(|hours| (1..=24).contains(hours))
            .context("invalid Binance funding interval")?;
        Ok(Some(hours))
    }

    async fn bounded_history(&self, http: &Client, from: u64, to: u64) -> Result<Vec<Settlement>> {
        let mut start = from / MS;
        // Binance reused PUMPUSDT. Earlier rows belong to PumpBTC. The
        // current contract opened 2025-07-10 at 07:30 UTC (exchangeInfo).
        if self.venue == "BINANCE" && self.native == "PUMPUSDT" {
            start = start.max(1_752_132_600_000);
        }
        let mut end = (to - 1) / MS;
        let mut rows = Vec::new();
        while start <= end {
            // Binance and Hyperliquid page forwards. Bybit returns the newest
            // 200 rows first. Always request the remaining interval, even
            // after a short page, until the venue confirms it is empty.
            // Hyperliquid charges weight 20 plus one per 20 returned rows.
            // A full 500-row page costs 45 against a 1,200/minute budget.
            let pause_ms = if self.venue == "HYPERLIQUID" {
                2400
            } else {
                650
            };
            tokio::time::sleep(Duration::from_millis(pause_ms)).await;
            let request = match self.venue.as_str() {
                "BINANCE" | "BASED" | "BYBIT" => {
                    let request = if self.venue != "BYBIT" {
                        http.get(format!(
                            "{}/fapi/v1/fundingRate",
                            if self.venue == "BASED" {
                                based::DEFAULT_MAINNET_REST_URL
                            } else {
                                binance::DEFAULT_USDM_REST_URL
                            }
                        ))
                        .query(&[("limit", 1000)])
                    } else {
                        http.get(format!(
                            "{}/v5/market/funding/history",
                            bybit::DEFAULT_REST_URL
                        ))
                        .query(&[("limit", "200"), ("category", "linear")])
                    };
                    request
                        .query(&[("symbol", &self.native)])
                        .query(&[("startTime", start), ("endTime", end)])
                }
                "AFPERPS" => http
                    .post(format!(
                        "{}/api/perpetuals/market/funding-history",
                        af::DEFAULT_API_URL
                    ))
                    .json(&json!({
                        "marketId":self.native,"fromTimestamp":start,"toTimestamp":end,"limit":256
                    })),
                _ => http.post(hyperliquid::DEFAULT_INFO_URL).json(&json!({
                    "type":"fundingHistory","coin":self.native,"startTime":start,"endTime":end
                })),
            };
            let response = history::fetch(request).await?;
            let mut page = if self.venue == "AFPERPS" {
                self.decode(&response)?
            } else {
                self.parse_bounded(&response)?
            };
            if page.is_empty() {
                break;
            }
            page.sort_by_key(|r| r.timestamp_ns);
            let first = page[0].timestamp_ns / MS;
            let last = page.last().unwrap().timestamp_ns / MS;
            ensure!(
                first >= start && last <= end,
                "funding page outside requested interval"
            );
            if self.venue == "BYBIT" {
                end = first - 1;
            } else {
                start = last + 1;
            }
            rows.extend(page);
        }
        rows.sort_by_key(|r| r.timestamp_ns);
        Ok(rows)
    }
}

// A daily gap alone cannot distinguish a daily market from two missed
// crypto settlements. Fail closed if Kalshi adds an unfamiliar asset class.
fn kalshi_interval(asset_class: Option<&str>) -> Result<u64> {
    match asset_class {
        Some("Crypto") => Ok(8),
        Some("Equities" | "FX" | "Metals" | "Energy" | "Indices") => Ok(24),
        _ => bail!("unknown Kalshi funding asset class {asset_class:?}"),
    }
}

// Advance the Eastern wall clock so half-hour settlements keep their minute
// and a clock change adjusts the UTC deadline in either direction.
fn next_kalshi_settlement(last_ns: u64, hours: u64) -> Result<u64> {
    use chrono::{DateTime, TimeDelta, TimeZone};
    use chrono_tz::America::New_York;

    let last = DateTime::from_timestamp_nanos(last_ns.try_into()?).with_timezone(&New_York);
    let next = last.naive_local() + TimeDelta::hours(hours.try_into()?);
    let deadline = New_York
        .from_local_datetime(&next)
        .single()
        .with_context(|| format!("invalid or ambiguous Kalshi settlement time {next}"))?;
    Ok(deadline
        .timestamp_nanos_opt()
        .context("Kalshi deadline out of range")?
        .try_into()?)
}

// Binance's history is taken as complete. It adds hourly settlements before a
// stock's dividend and occasionally skips a regular one, so an unusual interval
// does not mean a row is missing. Only withhold days it may still be publishing.
// `published_hours` is the interval Binance lists for the market now.
fn binance_uncovered_days(
    rows: &[Settlement],
    start: u64,
    end: u64,
    published_hours: Option<u64>,
) -> Result<BTreeSet<u64>> {
    let first = rows.first().context("no funding settlements returned")?;
    ensure!(
        first.timestamp_ns < start + DAY,
        "missing initial funding history"
    );
    let slot = |row: &Settlement| (row.timestamp_ns + HOUR / 2) / HOUR;
    let mut last = first;
    // The longest interval in the past day. The hourly settlements before a
    // dividend do not mean that another is due an hour after it.
    let mut step = None;
    let past_day = slot(rows.last().unwrap()).saturating_sub(24);
    for row in &rows[1..] {
        // A stock's dividend settles next to a regular payment. A second row
        // with the same rate is more likely a repeated settlement.
        if row.timestamp_ns.saturating_sub(last.timestamp_ns) <= BINANCE_DIVIDEND_MAX_DELAY
            && row.funding_rate != last.funding_rate
        {
            continue;
        }
        let hours = slot(row).saturating_sub(slot(last));
        ensure!(
            hours > 0,
            "duplicate or unordered funding at {}",
            last.timestamp_ns
        );
        if slot(row) > past_day {
            step = step.max(Some(hours.min(8)));
        }
        last = row;
    }
    // A market that slows from hourly to 8 h owes nothing until the next 8 h
    // mark, which its past settlements cannot show. The list does not say when a
    // new schedule starts. Never shorten the interval, since a faster one may not
    // have started. If a slower one is listed early, today's snapshot can miss
    // late rates until Binance publishes them. Finished days are not affected.
    let step = step.max(published_hours).unwrap_or(8);
    let due = (slot(last) / step + 1) * step * HOUR;
    let last_day = slot(last) * HOUR / DAY * DAY;
    // A finished day is final once a later settlement shows that Binance has
    // published past its end. The current day needs every settlement due so far.
    let from = if last_day + DAY <= end {
        last_day
    } else if end > due {
        due / DAY * DAY
    } else {
        return Ok(BTreeSet::new());
    };
    Ok((from..end).step_by(DAY as usize).collect())
}

// Other venues can change cadence over time. Never extrapolate today's
// observed interval over their history.
fn uncovered_days(
    fixed_hours: Option<u64>,
    rows: &[Settlement],
    start: u64,
    end: u64,
) -> Result<BTreeSet<u64>> {
    let first = rows.first().context("no funding settlements returned")?;
    let last = rows.last().unwrap();
    let slot = |ts: u64| (ts + HOUR / 2) / HOUR;
    ensure!(
        first.timestamp_ns < start + DAY,
        "missing initial funding history"
    );
    let mut gaps = BTreeSet::new();
    let intervals = rows
        .windows(2)
        .map(|pair| slot(pair[1].timestamp_ns).saturating_sub(slot(pair[0].timestamp_ns)))
        .collect::<Vec<_>>();
    for (i, &hours) in intervals.iter().enumerate() {
        ensure!(
            hours > 0,
            "duplicate or unordered funding at {}",
            rows[i].timestamp_ns
        );
        if let Some(step) = fixed_hours {
            // Kalshi settles on US Eastern time. A clock change shifts the
            // elapsed time by one hour, even across multiple missing rates.
            let count = (hours + step / 2) / step;
            ensure!(
                count > 0 && hours.abs_diff(count * step) <= 1,
                "unexpected Kalshi funding interval of {hours} hours"
            );
            let left = slot(rows[i].timestamp_ns);
            for n in 1..count {
                gaps.insert((left + n * step) * HOUR / DAY * DAY);
            }
            continue;
        }
        let prev = i.checked_sub(1).and_then(|j| intervals.get(j)).copied();
        let next = intervals.get(i + 1).copied();
        // A longer final interval may hide a skipped settlement just before
        // midnight. Withhold the affected days until the next interval can
        // distinguish a cadence change from an isolated gap.
        let missed_step = prev.filter(|&n| n < hours && (next.is_none() || next == prev));
        if !matches!(hours, 1 | 2 | 4 | 8) || missed_step.is_some() {
            let step = missed_step.unwrap_or(1);
            let left = slot(rows[i].timestamp_ns);
            let right = slot(rows[i + 1].timestamp_ns);
            for h in (left + step..right).step_by(step as usize) {
                gaps.insert(h * HOUR / DAY * DAY);
            }
        }
    }
    let expected = match fixed_hours {
        Some(hours) => next_kalshi_settlement(last.timestamp_ns, hours)?,
        None => (slot(last.timestamp_ns) + intervals.last().copied().unwrap_or(8).min(8)) * HOUR,
    };
    if end > expected {
        let mut day = expected / DAY * DAY;
        while day < end {
            gaps.insert(day);
            day += DAY;
        }
    }
    Ok(gaps)
}

fn publish(
    dir: &Path,
    definition: &Value,
    day: u64,
    to: u64,
    rows: &[Settlement],
    spool: Option<&Path>,
) -> Result<()> {
    let closed = to == day + DAY;
    let file = path(dir, day, closed);
    let parent = file.parent().unwrap();
    fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(".funding-{}.tmp", std::process::id()));
    let schema = Schema::parse_str(include_str!("../../schemas/funding.avsc"))?;
    let mut writer = Writer::new(&schema, File::create(&tmp)?);
    writer.add_user_metadata(
        MARKET_DEFINITION_KEY.into(),
        serde_json::to_vec(definition)?,
    )?;
    writer.add_user_metadata(
        "funding_coverage".into(),
        serde_json::to_vec(&[day, to, rows.len() as u64])?,
    )?;
    for row in rows {
        writer.append_ser(row)?;
    }
    writer.into_inner()?.sync_all()?;
    ensure!(
        read(&tmp, definition["instrument"].as_str().unwrap(), day, to)? == rows,
        "funding segment verification failed"
    );
    if closed {
        fs::hard_link(&tmp, &file)?;
        fs::remove_file(&tmp)?;
        if let Some(root) = spool
            && let Err(error) = write_segment_spool_event(root, &file, day as i64, to as i64)
        {
            fs::remove_file(&file)?;
            return Err(error);
        }
        let open = path(dir, day, false);
        if open.exists() {
            fs::remove_file(open)?;
        }
    } else {
        fs::rename(tmp, file)?;
    }
    Ok(())
}

struct Job {
    http: Client,
    root: PathBuf,
    spool: Option<PathBuf>,
    now: u64,
    range: Option<(u64, u64)>,
}

impl Job {
    async fn sync(&self, market: &Market, segment: Option<&Path>) -> Result<()> {
        let (definition, fixed_hours) = market.definition(&self.http, segment).await?;
        self.sync_history(market, &definition, fixed_hours, |from, until| {
            market.history(&self.http, &definition, from, until)
        })
        .await
    }

    async fn sync_history<F: Future<Output = Result<Vec<Settlement>>>>(
        &self,
        market: &Market,
        definition: &Value,
        fixed_hours: Option<u64>,
        history: impl Fn(u64, u64) -> F,
    ) -> Result<()> {
        // Lighter recorder entries contain only a numeric ID. Both spot
        // and perpetual IDs can be above 2048, so use the resolved kind.
        if self.range.is_none() && market.venue == "LIGHTER" && definition["kind"] == "spot" {
            return Ok(());
        }
        let instrument = definition["instrument"]
            .as_str()
            .context("missing instrument")?;
        ensure!(
            is_perp_instrument(instrument),
            "expected perpetual, got {instrument}"
        );
        let dir = self
            .root
            .join(stream(&market.venue).unwrap())
            .join(&market.native);
        fs::create_dir_all(&dir)?;
        let lock = File::open(&dir)?;
        lock.try_lock()?;
        let checkpoint = dir.join(".funding-start");
        let today = self.now / DAY * DAY;
        let (mut day, stop) = if let Some((start, end)) = self.range {
            ensure!(
                start < end && end <= self.now,
                "expected a nonempty historical range"
            );
            (start / DAY * DAY, (end.div_ceil(DAY) * DAY).min(self.now))
        } else if checkpoint.exists() {
            let first = fs::read_to_string(&checkpoint)?.parse::<u64>()?;
            // Reconcile all closed days once daily, catch up after downtime
            // on every invocation by walking back to the last closed day.
            ensure!(
                first <= today && first % DAY == 0,
                "invalid first funding day"
            );
            let mut day = today;
            while day > first && !path(&dir, day - DAY, true).exists() {
                day -= DAY;
            }
            let reconciled = dir.join(".funding-reconciled");
            if fs::read_to_string(reconciled).ok() != Some(today.to_string()) {
                day = first;
            }
            (day, self.now)
        } else {
            (0, self.now)
        };
        let checked_from = day;
        let mut withheld = Vec::new();
        while day < stop {
            if path(&dir, day, true).exists() {
                read(&path(&dir, day, true), instrument, day, day + DAY)?;
                day += DAY;
                continue;
            }
            let mut to = day + DAY;
            while day != 0 && to < stop && !path(&dir, to, true).exists() {
                to += DAY;
            }
            to = if day == 0 { stop } else { to.min(stop) };
            let from = day.saturating_sub(DAY).max(MS);
            let until = (to + DAY).min(self.now);
            let rows = history(from, until).await?;
            // An expired retention window must not block later days forever.
            if day != 0
                && self.range.is_none()
                && rows.first().is_none_or(|r| r.timestamp_ns >= day + DAY)
            {
                let resume = rows
                    .first()
                    .map_or(to, |r| (r.timestamp_ns / DAY * DAY).min(to));
                withheld.extend((day..resume).step_by(DAY as usize));
                day = resume;
                continue;
            }
            let first = rows
                .first()
                .context("no historical funding rates")?
                .timestamp_ns;
            if day == 0 {
                day = first / DAY * DAY;
            }
            let mut gaps = if market.venue == "BINANCE" {
                let gaps = binance_uncovered_days(&rows, day, until, None)?;
                if until == self.now && gaps.contains(&today) {
                    // Rarely needed, and it shares a rate limit with the history.
                    match market.binance_interval(&self.http).await {
                        Ok(hours) => binance_uncovered_days(&rows, day, until, hours)?,
                        // Only today depends on it. Still publish finished days.
                        Err(error) => {
                            eprintln!(
                                "warning: could not check {instrument} funding interval: {error:#}"
                            );
                            gaps
                        }
                    }
                } else {
                    gaps
                }
            } else {
                uncovered_days(fixed_hours, &rows, day, until)?
            };
            if market.venue == "QFEX" {
                let has_rate = |hour| async move {
                    let rows = market.history(&self.http, &Value::Null, hour, hour + HOUR);
                    Ok(!rows.await?.is_empty())
                };
                gaps.extend(forward_fill::carried_days(&rows, day, to, has_rate).await?);
            }
            // A rolling history limit can cut through the first UTC day.
            // Do not attest coverage of the hours preceding the first rate.
            if first >= day
                && first / DAY == day / DAY
                && !matches!(market.venue.as_str(), "BINANCE" | "BYBIT" | "HYPERLIQUID")
            {
                let hours = fixed_hours.unwrap_or_else(|| {
                    rows.get(1)
                        .map(|r| (r.timestamp_ns - first + HOUR / 2) / HOUR)
                        .unwrap_or(1)
                        .clamp(1, 8)
                });
                if first - day >= hours * HOUR {
                    gaps.insert(day);
                }
            }
            let initial = day;
            while day < to {
                if gaps.contains(&day) {
                    withheld.push(day);
                    day += DAY;
                    continue;
                }
                let end = (day + DAY).min(to);
                let range = rows.partition_point(|r| r.timestamp_ns < day)
                    ..rows.partition_point(|r| r.timestamp_ns < end);
                let file = path(&dir, day, true);
                if file.exists() {
                    // A manual backfill or interrupted first sync may have
                    // already finalized part of this initial request.
                    ensure!(
                        read(&file, instrument, day, end)? == rows[range],
                        "archived funding disagrees with venue for {}",
                        file.display()
                    );
                } else {
                    publish(
                        &dir,
                        definition,
                        day,
                        end,
                        &rows[range],
                        self.spool.as_deref(),
                    )?;
                }
                day += DAY;
            }
            if self.range.is_none() && !checkpoint.exists() {
                let tmp = dir.join(".funding-start.tmp");
                fs::write(&tmp, initial.to_string())?;
                fs::rename(tmp, &checkpoint)?;
            }
        }
        if self.range.is_none() {
            fs::write(dir.join(".funding-reconciled"), today.to_string())?;
            // The scheduled uploader only publishes snapshots verified by this run.
            let open = path(&dir, today, false);
            let snapshot =
                (self.now > today && !withheld.contains(&today) && open.is_file()).then_some(open);
            println!(
                "{}",
                json!({
                    "instrument": instrument, "checked_from": checked_from, "through": stop,
                    "withheld": withheld, "snapshot": snapshot
                })
            );
        }
        if !withheld.is_empty() {
            ensure!(
                self.range.is_none(),
                "incomplete funding for {instrument} on UTC days starting at {withheld:?}"
            );
            eprintln!(
                "warning: withheld incomplete {instrument} funding days starting at {withheld:?}"
            );
        }
        eprintln!("finished funding sync for {instrument} through {stop}");
        Ok(())
    }
}

pub async fn run() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    // Read-only preflight for a staged simulation. No registry, spool or HTTP.
    if args.get(1).is_some_and(|arg| arg == "--check") {
        ensure!(
            args.len() >= 6,
            "usage: funding_sync --check ROOT START_NS END_NS INSTRUMENT..."
        );
        let ids: BTreeSet<_> = args[5..]
            .iter()
            .map(|id| InstrumentId::from(id.as_str()))
            .collect();
        super::load(
            Path::new(&args[2]),
            ids.iter(),
            args[3].parse()?,
            args[4].parse()?,
        )?;
        return Ok(());
    }
    let arg = |key: &str| {
        args[1..]
            .chunks_exact(2)
            .find(|pair| pair[0] == key)
            .map(|pair| pair[1].as_str())
            .with_context(|| format!("missing {key}"))
    };
    let segment = arg("--hellotrade-segment").ok().map(Path::new);
    let explicit = args.len() > 1;
    if explicit {
        let keys: Vec<_> = args[1..].iter().step_by(2).map(String::as_str).collect();
        let required = keys.len() - usize::from(segment.is_some());
        ensure!(
            args.len() == 1 + keys.len() * 2
                && keys.contains(&"--start-ns")
                && keys.contains(&"--end-ns")
                && ((required == 3 && keys.contains(&"--instrument"))
                    || (required == 4 && keys.contains(&"--venue") && keys.contains(&"--native"))),
            "usage: funding_sync [ (--instrument ID | --venue VENUE --native SYMBOL) [--hellotrade-segment PATH] --start-ns NS --end-ns NS ]"
        );
    }
    let markets: Vec<Market> = if explicit {
        vec![if let Ok(id) = arg("--instrument") {
            Market::explicit(id)?
        } else {
            Market {
                venue: arg("--venue")?.into(),
                native: arg("--native")?.into(),
            }
        }]
    } else {
        let data: Value =
            serde_json::from_slice(&fs::read(env::var("MARKET_DATA_RECORDED_INSTRUMENTS")?)?)?;
        serde_json::from_value(data["instruments"].clone())?
    };
    let job = Job {
        root: env::var("MARKET_DATA_ROOT")?.into(),
        spool: require_segment_spool()?,
        http: Client::builder()
            .user_agent("monte-funding-sync/1")
            .timeout(Duration::from_secs(45))
            .build()?,
        now: chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64,
        range: if explicit {
            Some((arg("--start-ns")?.parse()?, arg("--end-ns")?.parse()?))
        } else {
            None
        },
    };
    let mut failed = 0;
    for market in markets {
        if let Err(error) = job.sync(&market, segment).await {
            eprintln!("{market:?}: {error:#}");
            failed += 1;
        }
    }
    if failed > 0 {
        return Err(anyhow!("{failed} funding sync failures"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venue_rows_preserve_timestamps_and_optional_prices() {
        for (id, response, price) in [
            (
                "BINANCE.BTCUSDTP",
                json!([{"symbol":"BTCUSDT","fundingTime":1735689600015u64,"fundingRate":"0.0001","markPrice":"93549.66175177"}]),
                Some(93549.66175177),
            ),
            (
                "BYBIT.BTCUSDTP",
                json!({"retCode":0,"result":{"list":[{"symbol":"BTCUSDT","fundingRateTimestamp":"1735689600015","fundingRate":"0.0001"}]}}),
                None,
            ),
            (
                "HYPERLIQUID.BTCUSDCP",
                json!([{"coin":"BTC","time":1735689600015u64,"fundingRate":"0.0001"}]),
                None,
            ),
        ] {
            let rows = Market::explicit(id)
                .unwrap()
                .parse_bounded(&response)
                .unwrap();
            assert_eq!(
                rows,
                vec![Settlement {
                    timestamp_ns: 1735689600015000000,
                    funding_rate: 0.0001,
                    reference_price: price
                }]
            );
        }
        let bybit = Market::explicit("BYBIT.BTCUSDTP").unwrap();
        assert!(
            bybit
                .parse_bounded(&json!({"retCode":10006,"result":{"list":[]}}))
                .is_err()
        );
        let hl = Market::explicit("HYPERLIQUID.BTCUSDCP").unwrap();
        assert!(
            hl.parse_bounded(&json!([{"coin":"BTC","time":1,"fundingRate":"NaN"}]))
                .is_err()
        );
    }

    #[test]
    fn history_can_change_interval_but_cannot_skip_settlements() {
        let check_interval = |fixed_hours, hours: &[u64], end: u64| {
            let rows = hours
                .iter()
                .map(|h| Settlement {
                    timestamp_ns: DAY + h * HOUR + 15 * MS,
                    funding_rate: 0.0,
                    reference_price: None,
                })
                .collect::<Vec<_>>();
            uncovered_days(fixed_hours, &rows, DAY, DAY + end * HOUR + 300 * SECOND)
        };
        let check = |hours: &[u64], end| check_interval(None, hours, end);
        assert!(check(&[0, 8, 16, 20, 24, 25, 26], 26).unwrap().is_empty());
        assert!(check(&[16, 24, 32], 36).unwrap().is_empty());
        // A cached hourly response must not certify the current day until
        // the newest settlement appears.
        assert_eq!(check(&[7, 8, 9], 10).unwrap(), BTreeSet::from([DAY]));
        assert!(check(&[7, 8, 9, 10], 10).unwrap().is_empty());
        assert_eq!(check(&[0, 1, 3, 4], 4).unwrap(), BTreeSet::from([DAY]));
        // At 00:05 we cannot yet tell whether 23:00 was skipped. The next
        // settlement either confirms the gap or establishes a two-hour cadence.
        assert_eq!(check(&[21, 22, 24], 24).unwrap(), BTreeSet::from([DAY]));
        assert_eq!(check(&[21, 22, 24, 25], 25).unwrap(), BTreeSet::from([DAY]));
        assert!(check(&[21, 22, 24, 26], 26).unwrap().is_empty());
        assert_eq!(
            check(&[20, 24, 32, 36, 40], 40).unwrap(),
            BTreeSet::from([2 * DAY])
        );
        assert_eq!(check(&[0, 8, 24], 24).unwrap(), BTreeSet::from([DAY]));
        assert_eq!(check(&[0, 8, 16], 24).unwrap(), BTreeSet::from([2 * DAY]));
        assert!(check(&[0, 8, 8], 8).is_err());

        // Kalshi settles once a day or every eight hours on US Eastern time.
        // Both steps are an hour longer when daylight saving ends.
        let kalshi = |hours: &[u64], end| check_interval(Some(8), hours, end).unwrap();
        let daily = |hours: &[u64], end| check_interval(Some(24), hours, end).unwrap();
        assert!(daily(&[20, 44, 69, 93], 94).is_empty());
        assert!(kalshi(&[4, 13, 21, 29], 29).is_empty());
        assert!(!check(&[20, 44, 68], 69).unwrap().is_empty());
        // A skipped settlement still withholds its day.
        assert_eq!(daily(&[20, 44, 92], 93), BTreeSet::from([3 * DAY]));
        assert_eq!(kalshi(&[4, 12, 28, 36], 36), BTreeSet::from([DAY]));
        assert_eq!(kalshi(&[4, 28, 36, 44], 44), BTreeSet::from([DAY]));
        assert_eq!(kalshi(&[4, 27, 35], 35), BTreeSet::from([DAY]));
        assert_eq!(kalshi(&[4, 29, 37], 37), BTreeSet::from([DAY]));
        assert_eq!(kalshi(&[20, 44, 52], 52), BTreeSet::from([2 * DAY]));
    }

    #[tokio::test]
    async fn kalshi_closes_only_days_covered_by_the_market_schedule() -> Result<()> {
        assert!(kalshi_interval(None).is_err());
        assert!(kalshi_interval(Some("Unknown")).is_err());
        let root = env::temp_dir().join(format!(
            "monte-funding-{}",
            crate::avro_files::spool_event_id()?
        ));
        let mut job = Job {
            root: root.clone(),
            http: Client::new(),
            now: 0,
            range: None,
            spool: None,
        };
        // Reuse the same archive for the first three runs. The first day
        // must stay open until the venue returns both missing settlements.
        for (ticker, class, hours, now, closed) in [
            ("BTC", "Crypto", &[4, 28][..], 29, false),
            ("BTC", "Crypto", &[4, 28, 36], 37, false),
            ("BTC", "Crypto", &[4, 12, 20, 28, 36], 37, true),
            ("ETH", "Crypto", &[20, 44, 52], 53, false),
            ("XRP", "Crypto", &[4, 28, 52, 60], 61, false),
            ("AAPL", "Equities", &[20, 44], 49, true),
        ] {
            job.now = DAY + now * HOUR;
            let market = Market {
                venue: "KALSHI".into(),
                native: format!("KX{ticker}PERP"),
            };
            let definition = json!({"instrument": format!("KALSHI.PERP.{ticker}USDP")});
            job.sync_history(
                &market,
                &definition,
                Some(kalshi_interval(Some(class))?),
                |from, until| {
                    std::future::ready(Ok(hours
                        .iter()
                        .map(|h| Settlement {
                            timestamp_ns: DAY + h * HOUR,
                            funding_rate: 0.001,
                            reference_price: None,
                        })
                        .filter(|row| (from..until).contains(&row.timestamp_ns))
                        .collect()))
                },
            )
            .await?;
            let dir = root.join("kalshi/perp/funding").join(&market.native);
            for day in 1..=now / 24 {
                assert_eq!(
                    path(&dir, day * DAY, true).exists(),
                    closed,
                    "{ticker} at {now}h, day {day}"
                );
            }
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn binance_withholds_only_days_it_may_still_be_publishing() {
        let rows = |hours: &[u64]| -> Vec<Settlement> {
            hours
                .iter()
                .map(|h| Settlement {
                    timestamp_ns: DAY + h * HOUR + MS,
                    funding_rate: 0.0,
                    reference_price: Some(100.0),
                })
                .collect()
        };
        // The collector runs 20 minutes past the hour.
        let withheld_at = |rows: &[Settlement], hour: u64, published| -> Vec<u64> {
            let end = DAY + hour * HOUR + 20 * 60 * SECOND;
            binance_uncovered_days(rows, DAY, end, published)
                .unwrap()
                .into_iter()
                .map(|day| day / DAY - 1)
                .collect()
        };
        let withheld =
            |rows: &[Settlement], hour: u64| -> Vec<u64> { withheld_at(rows, hour, None) };
        // SPYUSDT paid a dividend this way at 01:00 UTC on 2026-12-18.
        let mut dividend = rows(&[0, 8, 16, 21, 22, 23, 24, 25, 32, 40, 48]);
        let mut special = dividend[7].clone();
        special.timestamp_ns += SECOND;
        special.funding_rate = -0.00326173;
        dividend.insert(8, special);
        // A market on a four-hour schedule with no settlement at 04:00.
        let skipped = rows(&[0, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44, 48]);
        for history in [&dividend, &skipped] {
            assert!(withheld(history, 48).is_empty());
        }
        // No hourly run holds back the current day around a dividend.
        for hour in 0..=48 {
            let end = DAY + hour * HOUR + 20 * 60 * SECOND;
            let published = &dividend[..dividend.partition_point(|r| r.timestamp_ns < end)];
            assert!(withheld(published, hour).is_empty(), "{hour}:20");
        }
        // The first day is final once the midnight settlement is published.
        assert_eq!(withheld(&rows(&[0, 8, 16]), 24), [0, 1]);
        assert!(withheld(&rows(&[0, 8, 16, 24]), 24).is_empty());
        // The current day waits for a settlement that is due.
        assert_eq!(withheld(&rows(&[0, 8, 16, 24]), 32), [1]);
        assert_eq!(withheld(&rows(&[0, 4]), 8), [0]);
        assert!(withheld(&rows(&[0, 4]), 7).is_empty());

        // SOXLUSDT went from hourly to 8 h after 01:00 UTC on 2026-12-29.
        let hourly: Vec<u64> = (0..=25).collect();
        let slowed = rows(&[&hourly[..], &[32, 40, 48]].concat());
        for hour in 25..=48 {
            let end = DAY + hour * HOUR + 20 * 60 * SECOND;
            let published = &slowed[..slowed.partition_point(|r| r.timestamp_ns < end)];
            assert!(
                withheld_at(published, hour, Some(8)).is_empty(),
                "{hour}:20"
            );
        }
        assert_eq!(withheld(&rows(&hourly), 26), [1]);
        // It still waits for the first settlement due on the new schedule.
        assert_eq!(withheld_at(&rows(&hourly), 32, Some(8)), [1]);
        // A faster schedule may not have started yet.
        assert!(withheld_at(&rows(&[0, 8, 16, 24]), 30, Some(4)).is_empty());
    }

    #[test]
    fn binance_interval_comes_from_the_matching_market() {
        let info = json!([
            {"symbol": "NVDAUSDT", "fundingIntervalHours": 4},
            {"symbol": "SOXLUSDT", "fundingIntervalHours": 8},
        ]);
        let interval =
            |id: &str, data: &Value| Market::explicit(id).unwrap().parse_binance_interval(data);
        assert_eq!(interval("BINANCE.SOXLUSDTP", &info).unwrap(), Some(8));
        assert_eq!(interval("BINANCE.BTCUSDTP", &info).unwrap(), None);
        for bad in [
            json!({"code": -1003}),
            json!([{"symbol": "SOXLUSDT", "fundingIntervalHours": 0}]),
            json!([{"symbol": "SOXLUSDT"}]),
        ] {
            assert!(interval("BINANCE.SOXLUSDTP", &bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn binance_dividends_are_archived_beside_the_regular_rate() -> Result<()> {
        let root = env::temp_dir().join(format!(
            "monte-funding-{}",
            crate::avro_files::spool_event_id()?
        ));
        let job = Job {
            root: root.clone(),
            http: Client::new(),
            now: 3 * DAY + HOUR,
            range: None,
            spool: None,
        };
        // AAPLUSDT paid $0.27 a share this way on 2026-08-10.
        let rows = [
            (DAY, 0.0),
            (DAY + 8 * HOUR, 0.0),
            (DAY + 16 * HOUR, 0.0),
            (2 * DAY + 2 * MS, 0.0),
            (2 * DAY + 1001 * MS, -0.00086386),
            (2 * DAY + 8 * HOUR, 0.0),
            (2 * DAY + 16 * HOUR, 0.0),
            (3 * DAY, 0.0),
        ]
        .map(|(timestamp_ns, funding_rate)| Settlement {
            timestamp_ns,
            funding_rate,
            reference_price: Some(312.55),
        });
        let sync = |native: &str, rows: Vec<Settlement>| {
            let market = Market {
                venue: "BINANCE".into(),
                native: native.into(),
            };
            let definition = json!({"instrument": "BINANCE.AAPLUSDTP"});
            let job = &job;
            async move {
                job.sync_history(&market, &definition, None, |_, _| {
                    std::future::ready(Ok(rows.clone()))
                })
                .await
            }
        };
        sync("AAPLUSDT", rows.to_vec()).await?;
        let day = path(&root.join("binance/usdm/funding/AAPLUSDT"), 2 * DAY, true);
        assert_eq!(
            read(&day, "BINANCE.AAPLUSDTP", 2 * DAY, 3 * DAY)?,
            rows[3..7]
        );
        // Only a row with another rate up to 10 s after the first can be a
        // dividend. Any other second row is still an error, and an archive
        // cannot hold two rows at one timestamp.
        let dividend = -0.00239112;
        for (delay_ms, rate, accepted) in [
            (0, dividend, false),
            (1, dividend, true),
            (8, dividend, true),
            (1001, dividend, true),
            (10_000, dividend, true),
            (10_001, dividend, false),
            (20 * 60 * 1000, dividend, false),
            (0, rows[0].funding_rate, false),
            (8, rows[0].funding_rate, false),
            (1001, rows[0].funding_rate, false),
        ] {
            let mut repeated = rows.to_vec();
            let mut second = rows[0].clone();
            second.timestamp_ns += delay_ms * MS;
            second.funding_rate = rate;
            repeated.insert(1, second);
            let result = sync(&format!("DELAY{delay_ms}_{rate}"), repeated).await;
            assert_eq!(
                result.is_ok(),
                accepted,
                "{delay_ms} ms at {rate}: {result:?}"
            );
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_binance_interval_lookup_only_withholds_today() -> Result<()> {
        // Hourly through 01:00 on the third day, so the 02:00 rate is overdue.
        let rows: Vec<_> = (24..=73)
            .map(|hour| Settlement {
                timestamp_ns: hour * HOUR,
                funding_rate: 0.0001,
                reference_price: None,
            })
            .collect();
        // A scheduled sync, then a backfill that ends before today.
        for range in [None, Some((DAY, 3 * DAY))] {
            let root = env::temp_dir().join(format!(
                "monte-funding-{}",
                crate::avro_files::spool_event_id()?
            ));
            let job = Job {
                root: root.clone(),
                // Nothing listens on this proxy, so the lookup always fails.
                http: Client::builder()
                    .proxy(reqwest::Proxy::all("http://127.0.0.1:1")?)
                    .build()?,
                now: 3 * DAY + 2 * HOUR + 20 * 60 * SECOND,
                range,
                spool: None,
            };
            let market = Market {
                venue: "BINANCE".into(),
                native: "SOXLUSDT".into(),
            };
            assert!(market.binance_interval(&job.http).await.is_err());
            let definition = json!({"instrument": "BINANCE.SOXLUSDTP"});
            job.sync_history(&market, &definition, None, |_, _| {
                std::future::ready(Ok(rows.clone()))
            })
            .await?;
            let dir = root.join("binance/usdm/funding/SOXLUSDT");
            assert!(path(&dir, DAY, true).exists(), "{range:?}");
            assert!(path(&dir, 2 * DAY, true).exists(), "{range:?}");
            assert!(!path(&dir, 3 * DAY, false).exists(), "{range:?}");
            fs::remove_dir_all(root)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn kalshi_open_snapshots_respect_eastern_settlement_deadlines() -> Result<()> {
        let root = env::temp_dir().join(format!(
            "monte-funding-{}",
            crate::avro_files::spool_event_id()?
        ));
        let utc = |time: &str| {
            time.parse::<chrono::DateTime<chrono::Utc>>()
                .unwrap()
                .timestamp_nanos_opt()
                .unwrap() as u64
        };
        for (ticker, class, last, now, publish) in [
            // Half-hour energy settlement, missing at 19:45 UTC.
            (
                "WTI",
                "Energy",
                "2026-12-21T19:30:00Z",
                "2026-12-22T19:45:00Z",
                false,
            ),
            // Spring forward shortens both daily and eight-hour intervals.
            (
                "AAPL",
                "Equities",
                "2026-03-07T21:00:00Z",
                "2026-03-08T20:05:00Z",
                false,
            ),
            (
                "BTC",
                "Crypto",
                "2026-03-08T05:00:00Z",
                "2026-03-08T12:05:00Z",
                false,
            ),
            // Fall back delays the next rate until 21:00 UTC.
            (
                "MSFT",
                "Equities",
                "2026-10-31T20:00:00Z",
                "2026-11-01T20:05:00Z",
                true,
            ),
        ] {
            let job = Job {
                root: root.clone(),
                http: Client::new(),
                now: utc(now),
                range: None,
                spool: None,
            };
            let market = Market {
                venue: "KALSHI".into(),
                native: format!("KX{ticker}PERP"),
            };
            let definition = json!({"instrument": format!("KALSHI.PERP.{ticker}USDP")});
            job.sync_history(
                &market,
                &definition,
                Some(kalshi_interval(Some(class))?),
                |_, _| {
                    std::future::ready(Ok(vec![Settlement {
                        timestamp_ns: utc(last),
                        funding_rate: 0.001,
                        reference_price: None,
                    }]))
                },
            )
            .await?;
            let dir = root.join("kalshi/perp/funding").join(&market.native);
            assert_eq!(
                path(&dir, job.now / DAY * DAY, false).exists(),
                publish,
                "{ticker}"
            );
        }
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn open_and_closed_days_have_explicit_coverage() -> Result<()> {
        let root = env::temp_dir().join(format!(
            "monte-funding-{}",
            crate::avro_files::spool_event_id()?
        ));
        let dir = root.join("binance/usdm/funding/BTCUSDT");
        let id = InstrumentId::from("BINANCE.BTCUSDTP");
        let definition = json!({"instrument":id});
        let rows = [Settlement {
            timestamp_ns: DAY + HOUR,
            funding_rate: -0.001,
            reference_price: None,
        }];
        let spool = root.join("spool");
        let load = |start, end| super::super::load(&root, std::iter::once(&id), start, end);
        publish(&dir, &definition, DAY, DAY + 2 * HOUR, &rows, Some(&spool))?;
        assert!(!spool.exists());
        let read_open =
            |end, today| super::read_day(&root, Some(&dir), id.as_str(), DAY, end, today);
        assert!(read_open(DAY + HOUR, DAY)?.is_empty());
        assert!(read_open(DAY + 3 * HOUR, DAY).is_err());
        assert!(read_open(DAY + HOUR, 2 * DAY).is_err());
        let cache = root.join(".funding-open");
        fs::create_dir_all(&cache)?;
        fs::rename(path(&dir, DAY, false), cache.join(format!("{id}.avro")))?;
        assert_eq!(read_open(DAY + 2 * HOUR, DAY)?, rows);
        assert!(read_open(DAY + HOUR, 2 * DAY).is_err());
        // Discovery caches missing market directories for a replay process.
        // Check the snapshot-only path directly before publishing a new file.
        assert!(super::read_day(&root, None, id.as_str(), DAY, DAY + HOUR, 2 * DAY).is_err());
        publish(&dir, &definition, DAY, 2 * DAY, &rows, Some(&spool))?;
        assert_eq!(fs::read_dir(spool)?.count(), 1);
        assert!(!path(&dir, DAY, false).exists());
        assert_eq!(load(DAY + HOUR, 2 * DAY)?[&(DAY + HOUR)][0].1, rows[0]);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
