//! Public histories. Convert venue units to signed fractions of base notional.
use super::*;
use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::RequestBuilder;

fn decimal(v: &Value) -> Result<f64> {
    match v {
        Value::String(s) => Ok(s.parse()?),
        _ => v.as_f64().context("expected numeric funding field"),
    }
}

fn millis(v: &Value) -> Result<u64> {
    match v {
        Value::String(s) => Ok(s.parse()?),
        _ => v.as_u64().context("missing funding timestamp"),
    }
}

fn iso(ms: u64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms as i64)
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn parse_iso(v: &Value) -> Result<u64> {
    Ok(
        DateTime::parse_from_rfc3339(v.as_str().context("missing settlement time")?)?
            .timestamp_millis()
            .try_into()?,
    )
}

fn hellotrade_page(data: &Value, market: u64, end: u64) -> Result<(u64, Vec<Settlement>)> {
    let start = parse_iso(&data["dateFrom"])?;
    let stop = parse_iso(&data["dateTo"])?;
    let rates = data["rates"]
        .as_array()
        .context("missing HelloTrade rates")?;
    ensure!(
        data["market"] == market && data["count"] == rates.len() && start < stop && stop == end,
        "invalid HelloTrade funding window"
    );
    let mut rows = Vec::with_capacity(rates.len());
    for rate in rates {
        let ts = rate["timestamp"]
            .as_u64()
            .context("missing HelloTrade timestamp")?;
        let row = Settlement {
            timestamp_ns: ts
                .checked_mul(SECOND)
                .context("invalid funding timestamp")?,
            funding_rate: decimal(&rate["fundingRate"])?,
            reference_price: Some(decimal(&rate["markPrice"])?),
        };
        row.validate()?;
        ensure!(
            (start..stop).contains(&(row.timestamp_ns / MS)),
            "HelloTrade settlement outside window"
        );
        rows.push(row);
    }
    Ok((start, rows))
}

async fn hellotrade_history(
    http: &Client,
    market: u64,
    from: u64,
    to: u64,
) -> Result<Vec<Settlement>> {
    let url = format!(
        "{}/historic/funding-rates",
        HelloTradeNetwork::Mainnet.api_url()
    );
    // HelloTrade rounds dateTo up to a UTC hour. Page by the returned
    // window boundary since settlement timestamps include a few extra seconds.
    let mut end = to.div_ceil(HOUR) * (HOUR / MS);
    let mut rows = Vec::new();
    while end > from / MS {
        let data = fetch(
            http.get(&url)
                .query(&[("market", market)])
                .query(&[("dateTo", iso(end))]),
        )
        .await?;
        let (start, batch) = hellotrade_page(&data, market, end)?;
        // An initial sync has no lower bound. Stop at the first empty 30 days.
        if batch.is_empty() && from == MS {
            break;
        }
        rows.extend(
            batch
                .into_iter()
                .filter(|r| (from..to).contains(&r.timestamp_ns)),
        );
        end = start;
        if end > from / MS {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    rows.sort_by_key(|row| row.timestamp_ns);
    Ok(rows)
}

impl Market {
    // A delisted market may still have settlements long after it disappears
    // from the live instruments channel. Require an explicit matching archive.
    pub(super) fn hellotrade_definition(&self, path: &Path) -> Result<Value> {
        use hellotrade::market::{DEFINITION_SCHEMA_VERSION, MarketDefinition, VENUE};

        ensure!(
            self.venue == VENUE,
            "--hellotrade-segment requires a HelloTrade market"
        );
        let reader = Reader::new(File::open(path)?)?;
        let definition: MarketDefinition = serde_json::from_slice(
            reader
                .user_metadata()
                .get(MARKET_DEFINITION_KEY)
                .context("missing HelloTrade market definition in segment")?,
        )?;
        let base = monte_venues::evm::market_definition::symbol_part(VENUE, &self.native)
            .map_err(anyhow::Error::msg)?;
        ensure!(
            definition.schema_version == DEFINITION_SCHEMA_VERSION
                && definition.kind == "perp"
                && definition.id >= 0
                && definition.raw_symbol == self.native
                && definition.base == self.native
                && definition.quote == "USDC"
                && definition.instrument == format!("{VENUE}.{base}USDCP"),
            "segment does not describe HelloTrade perpetual {}",
            self.native
        );
        Ok(serde_json::to_value(definition)?)
    }

    fn request(&self, http: &Client, start: u64, end: u64, page: u64) -> Result<RequestBuilder> {
        // end is exclusive. Page-number endpoints have no time filter.
        let id = &self.native;
        let seconds = end.div_ceil(1000);
        Ok(match self.venue.as_str() {
            "OKX" => http
                .get(format!(
                    "{}/api/v5/public/funding-rate-history",
                    okx::DEFAULT_REST_URL
                ))
                .query(&[("instId", id)])
                .query(&[("after", end), ("limit", 100)]),
            "BITGET" => http
                .get(format!(
                    "{}/api/v2/mix/market/history-fund-rate",
                    bitget::DEFAULT_REST_URL
                ))
                .query(&[("symbol", id.as_str()), ("productType", "USDT-FUTURES")])
                .query(&[("pageSize", 100), ("pageNo", page)]),
            "GATE" => http
                .get(format!(
                    "{}/api/v4/futures/usdt/funding_rate",
                    gate::DEFAULT_REST_URL
                ))
                .query(&[("contract", id)])
                .query(&[("limit", 1000), ("to", seconds - 1)]),
            "LIGHTER" => http
                .get(format!("{}/api/v1/fundings", lighter::DEFAULT_REST_URL))
                .query(&[("market_id", id.as_str()), ("resolution", "1h")])
                .query(&[
                    ("start_timestamp", (start / 1000).max(1)),
                    ("end_timestamp", seconds),
                    ("count_back", 500),
                ]),
            "ATLAS" => http
                .post(format!("{}/market/rpc", atlas::DEFAULT_API_URL))
                .json(
                    &json!({"jsonrpc":"2.0","id":1,"method":"atlas.getFundingRateHistory",
                    "params":{"marketId":id.parse::<u64>()?,"from":start,"to":end,"limit":500}}),
                ),
            "QFEX" => http
                .get(format!("{}/funding/{id}", qfex::DEFAULT_REST_URL))
                .query(&[
                    ("intervalMinutes", "60"),
                    ("fromISO", &iso(start)),
                    ("toISO", &iso(end)),
                ]),
            "KUCOIN" => http
                .get("https://api-futures.kucoin.com/api/v1/contract/funding-rates")
                .query(&[("symbol", id)])
                .query(&[("from", start), ("to", end - 1)]),
            "CDC" => http
                .get(format!("{}/public/get-valuations", cdc::DEFAULT_REST_URL))
                .query(&[
                    ("instrument_name", id.as_str()),
                    ("valuation_type", "funding_hist"),
                ])
                .query(&[("count", 300), ("end_ts", end - 1)]),
            "EXTENDED" => http
                .get(format!(
                    "{}/api/v1/info/{id}/funding",
                    extended::DEFAULT_REST_URL
                ))
                .query(&[("startTime", start), ("endTime", end - 1)]),
            "KALSHI" => http
                .get(format!(
                    "{}/margin/funding_rates/historical",
                    kalshi::DEFAULT_REST_URL
                ))
                .query(&[("ticker", id)])
                .query(&[("start_ts", start / 1000), ("end_ts", seconds - 1)]),
            _ => bail!("unsupported historical funding venue"),
        })
    }

    pub(super) fn decode(&self, data: &Value) -> Result<Vec<Settlement>> {
        let venue = self.venue.as_str();
        let list = match venue {
            "OKX" | "BITGET" | "KUCOIN" => {
                let expected = match venue {
                    "OKX" => "0",
                    "BITGET" => "00000",
                    _ => "200000",
                };
                ensure!(data["code"] == expected, "{venue} funding error: {data}");
                // KuCoin sends null for the page before its first settlement.
                if venue == "KUCOIN" && data.get("data") == Some(&Value::Null) {
                    return Ok(vec![]);
                }
                &data["data"]
            }
            "AFPERPS" => &data["history"],
            "GATE" => data,
            "LIGHTER" => {
                ensure!(
                    data["code"] == 200 && data["resolution"] == "1h",
                    "invalid Lighter funding response"
                );
                &data["fundings"]
            }
            "ATLAS" => &data["result"]["rows"],
            "QFEX" => {
                if data["count"] == 0 && data.get("data") == Some(&Value::Null) {
                    return Ok(vec![]);
                }
                ensure!(
                    data["data"]
                        .as_array()
                        .is_some_and(|a| data["count"] == a.len()),
                    "invalid QFEX history count"
                );
                &data["data"]
            }
            "CDC" => {
                ensure!(data["code"] == 0, "invalid CDC response");
                &data["result"]["data"]
            }
            "EXTENDED" => {
                ensure!(data["status"] == "OK", "invalid Extended response");
                &data["data"]
            }
            "TRAVIX" => {
                ensure!(data["error"]["code"] == 1, "Travix funding history failed");
                &data["items"]
            }
            "KALSHI" => &data["funding_rates"],
            _ => bail!("unsupported historical funding venue"),
        };
        let mut rows = Vec::new();
        for v in list.as_array().context("missing funding history")? {
            let seconds = |key: &str| {
                millis(&v[key])?
                    .checked_mul(1000)
                    .context("invalid epoch seconds")
            };
            let mut reference_price = None;
            let (ms, rate) = match venue {
                "OKX" => {
                    ensure!(
                        v["instId"] == self.native && v["instType"] == "SWAP",
                        "unexpected OKX swap"
                    );
                    (millis(&v["fundingTime"])?, decimal(&v["realizedRate"])?)
                }
                "BITGET" | "KUCOIN" => {
                    ensure!(v["symbol"] == self.native, "unexpected {venue} contract");
                    (
                        millis(
                            &v[if venue == "BITGET" {
                                "fundingTime"
                            } else {
                                "timepoint"
                            }],
                        )?,
                        decimal(&v["fundingRate"])?,
                    )
                }
                "GATE" => (seconds("t")?, decimal(&v["r"])?),
                "LIGHTER" => {
                    let sign = match v["direction"].as_str() {
                        Some("long") => 1.,
                        Some("short") => -1.,
                        _ => bail!("unknown funding direction"),
                    };
                    let rate = decimal(&v["rate"])? / 100.;
                    ensure!(rate >= 0., "expected unsigned Lighter rate");
                    // value is the absolute funding amount per unit of base.
                    // The amount can round to zero for low-priced assets.
                    let amount = decimal(&v["value"])?;
                    ensure!(amount.is_finite() && amount >= 0., "invalid Lighter amount");
                    if rate > 0. && amount > 0. {
                        reference_price = Some(amount / rate);
                    }
                    (seconds("timestamp")?, sign * rate)
                }
                "AFPERPS" => {
                    ensure!(
                        v["marketId"] == self.native,
                        "unexpected Aftermath clearing house"
                    );
                    // The change in the cumulative funding index is already
                    // USD per base unit. Use a unit multiplier to avoid
                    // multiplying the payment by a second market price.
                    let per_base = decimal(&v["longFundingRate"])?;
                    ensure!(
                        per_base == decimal(&v["shortFundingRate"])?,
                        "asymmetric Aftermath funding requires side-specific accounting"
                    );
                    reference_price = Some(1.);
                    (millis(&v["timestamp"])?, per_base)
                }
                "ATLAS" => {
                    ensure!(
                        v["marketId"] == self.native.parse::<u64>()?,
                        "unexpected Atlas market"
                    );
                    (millis(&v["timestamp"])?, decimal(&v["rateBps"])? / 10000.)
                }
                "QFEX" => {
                    ensure!(
                        v["symbol"] == self.native && v["intervalMinutes"] == 60,
                        "unexpected QFEX bucket"
                    );
                    (parse_iso(&v["windowStart"])?, decimal(&v["rate"])?)
                }
                "CDC" => (millis(&v["t"])?, decimal(&v["v"])?),
                "EXTENDED" => {
                    ensure!(v["m"] == self.native, "unexpected Extended market");
                    (millis(&v["T"])?, decimal(&v["f"])?)
                }
                "TRAVIX" => {
                    let oracle = decimal(&v["oracle_price"])?;
                    if oracle != 0. {
                        reference_price = Some(oracle);
                    }
                    (millis(&v["settled_at"])?, decimal(&v["funding_rate"])?)
                }
                "KALSHI" => {
                    ensure!(
                        v["market_ticker"] == self.native,
                        "unexpected Kalshi ticker"
                    );
                    // Historical mark_price is per contract. Contract sizes
                    // change over time, so prefer the replay's base-unit mark.
                    (parse_iso(&v["funding_time"])?, decimal(&v["funding_rate"])?)
                }
                _ => unreachable!(),
            };
            let row = Settlement {
                timestamp_ns: ms.checked_mul(MS).context("invalid funding timestamp")?,
                funding_rate: rate,
                reference_price,
            };
            row.validate()?;
            rows.push(row);
        }
        Ok(rows)
    }

    pub(super) async fn history(
        &self,
        http: &Client,
        definition: &Value,
        from: u64,
        to: u64,
    ) -> Result<Vec<Settlement>> {
        if matches!(
            self.venue.as_str(),
            "BINANCE" | "BYBIT" | "HYPERLIQUID" | "BASED" | "AFPERPS"
        ) {
            return self.bounded_history(http, from, to).await;
        }
        if self.venue == "HELLOTRADE" {
            let market = definition["id"]
                .as_u64()
                .context("missing HelloTrade market ID")?;
            return hellotrade_history(http, market, from, to).await;
        }
        if self.venue == "TRAVIX" {
            let pair = definition["pair_id"]
                .as_u64()
                .context("missing Travix pair ID")?;
            // Period 3 is the longest available rolling history.
            let data = fetch(
                http.get(format!(
                    "{}/api/v1/contract/pairs/{pair}/funding-rate/history",
                    travix::DEFAULT_REST_URL
                ))
                .query(&[("period", 3)]),
            )
            .await?;
            let mut rows = self.decode(&data)?;
            rows.retain(|r| (from..to).contains(&r.timestamp_ns));
            rows.sort_by_key(|r| r.timestamp_ns);
            return Ok(rows);
        }
        let start = (from / MS).max(1);
        let mut end = to.div_ceil(MS);
        let mut rows = Vec::new();
        let mut page = 0;
        while end > start {
            page += 1;
            // QFEX caps each request at 10,000 hourly buckets.
            let lower = if self.venue == "QFEX" {
                start.max(end.saturating_sub(9600 * 3600000) / 3600000 * 3600000)
            } else {
                start
            };
            tokio::time::sleep(Duration::from_millis(300)).await;
            let data = fetch(self.request(http, lower, end, page)?).await?;
            let mut batch = self.decode(&data)?;
            let Some(first) = batch.iter().map(|r| r.timestamp_ns / MS).min() else {
                break;
            };
            // Bitget only supports page numbers. Its first pages can be
            // entirely newer than a requested historical range.
            ensure!(
                first < end || (self.venue == "BITGET" && page == 1),
                "{0} funding pagination made no progress",
                self.venue
            );
            // Lighter pads short windows with earlier hours. Bitget pages
            // from the present even for a request far in the past.
            batch.retain(|row| (from..to).contains(&row.timestamp_ns));
            rows.extend(batch);
            end = first;
        }
        rows.sort_by_key(|r| r.timestamp_ns);
        // Page-number windows can move by one row if a new rate settles.
        rows.dedup();
        Ok(rows)
    }
}

pub(super) async fn fetch(request: RequestBuilder) -> Result<Value> {
    let mut retries = 0;
    loop {
        let response = request
            .try_clone()
            .context("unrepeatable funding request")?
            .send()
            .await?;
        let delay = match response.status() {
            reqwest::StatusCode::TOO_MANY_REQUESTS if retries < 3 => 60,
            reqwest::StatusCode::SERVICE_UNAVAILABLE if retries < 3 => 2,
            _ => return Ok(response.error_for_status()?.json().await?),
        };
        retries += 1;
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market(venue: &str, native: &str) -> Market {
        Market {
            venue: venue.into(),
            native: native.into(),
        }
    }

    #[test]
    fn hellotrade_backfill_requires_a_matching_archived_definition() -> Result<()> {
        use crate::replay::recorded_markets::write_segment;
        let dir = env::temp_dir().join(crate::avro_files::spool_event_id()?);
        let path = dir.join("events.avro");
        let mut definition = json!({
            "schema_version": 1, "instrument": "HELLOTRADE.QQQUSDCP", "raw_symbol": "QQQ",
            "id": 5, "kind": "perp", "base": "QQQ", "quote": "USDC",
            "price_precision": 2, "quantity_precision": 3
        });
        write_segment(&path, &definition);
        let qqq = Market::explicit("HELLOTRADE.QQQUSDCP")?;
        assert_eq!(qqq.hellotrade_definition(&path)?, definition);
        assert!(
            market("HELLOTRADE", "SPY")
                .hellotrade_definition(&path)
                .is_err()
        );
        assert!(
            market("HYPERLIQUID", "QQQ")
                .hellotrade_definition(&path)
                .is_err()
        );
        definition["id"] = json!(-1);
        write_segment(&path, &definition);
        assert!(qqq.hellotrade_definition(&path).is_err());
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn hellotrade_uses_market_settlements_and_window_cursor() -> Result<()> {
        assert_eq!(Market::explicit("HELLOTRADE.BTCUSDCP")?.native, "BTC");
        let mut data = json!({
            "market":4,"dateFrom":"2026-11-23T00:00:00Z","dateTo":"2026-12-23T00:00:00Z",
            "count":1,"rates":[{"timestamp":1797980403,"fundingRate":"-0.0000125","markPrice":"46000.5"}]
        });
        let end = parse_iso(&data["dateTo"])?;
        let (cursor, rows) = hellotrade_page(&data, 4, end)?;
        assert_eq!(cursor, end - 30 * DAY / MS);
        assert_eq!(
            rows,
            vec![Settlement {
                timestamp_ns: 1797980403 * SECOND,
                funding_rate: -0.0000125,
                reference_price: Some(46000.5),
            }]
        );
        assert!(hellotrade_page(&data, 5, end).is_err());
        assert!(hellotrade_page(&data, 4, cursor).is_err());
        data["count"] = json!(2);
        assert!(hellotrade_page(&data, 4, end).is_err());
        Ok(())
    }

    #[test]
    fn normalizes_venue_rates_without_using_predictions() -> Result<()> {
        for (venue, id, data) in [
            (
                "OKX",
                "BTC-USDT-SWAP",
                json!({"code":"0","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","fundingTime":"1735689600000","fundingRate":"0.9","realizedRate":"-0.0001"}]}),
            ),
            (
                "BITGET",
                "BTCUSDT",
                json!({"code":"00000","data":[{"symbol":"BTCUSDT","fundingTime":"1735689600000","fundingRate":"-0.0001"}]}),
            ),
            (
                "KUCOIN",
                "XBTUSDTM",
                json!({"code":"200000","data":[{"symbol":"XBTUSDTM","timepoint":1735689600000u64,"fundingRate":-0.0001}]}),
            ),
            ("GATE", "BTC_USDT", json!([{"t":1735689600,"r":"-0.0001"}])),
            (
                "CDC",
                "BTCUSD-PERP",
                json!({"code":0,"result":{"data":[{"t":1735689600000u64,"v":"-0.0001"}]}}),
            ),
            (
                "EXTENDED",
                "BTC-USD",
                json!({"status":"OK","data":[{"m":"BTC-USD","T":1735689600000u64,"f":"-0.0001"}]}),
            ),
            (
                "ATLAS",
                "4294967297",
                json!({"result":{"rows":[{"marketId":4294967297u64,"rateBps":"-1","timestamp":1735689600000u64}]}}),
            ),
            (
                "QFEX",
                "AAPL-USD",
                json!({"count":1,"data":[{"symbol":"AAPL-USD","windowStart":"2025-01-01T00:00:00Z","intervalMinutes":60,"rate":-0.0001}]}),
            ),
            (
                "KALSHI",
                "KXBTCPERP",
                json!({"funding_rates":[{"market_ticker":"KXBTCPERP","funding_time":"2025-01-01T00:00:00Z","funding_rate":-0.0001,"mark_price":"4.6"}]}),
            ),
        ] {
            assert_eq!(
                market(venue, id).decode(&data)?,
                vec![Settlement {
                    timestamp_ns: 1735689600000000000,
                    funding_rate: -0.0001,
                    reference_price: None
                }],
                "{venue}"
            );
        }
        let rows=market("TRAVIX","BTC-USDC").decode(&json!({"error":{"code":1},"items":[{"settled_at":"1735689600000","funding_rate":"0.0000125","funding_rate_8h":"0.0001","oracle_price":"45000"}]}))?;
        assert_eq!(rows[0].reference_price, Some(45000.));
        assert_eq!(rows[0].funding_rate, 0.0000125);
        Ok(())
    }

    #[test]
    fn kucoin_ends_its_history_with_a_null_page() -> Result<()> {
        let kucoin = market("KUCOIN", "XBTUSDTM");
        assert!(
            kucoin
                .decode(&json!({"code":"200000","data":null}))?
                .is_empty()
        );
        for error in [
            json!({"code":"400100","data":null}),
            json!({"code":"200000"}),
        ] {
            assert!(kucoin.decode(&error).is_err());
        }
        Ok(())
    }

    #[test]
    fn aftermath_is_already_in_quote_per_base() -> Result<()> {
        let af = market("AFPERPS", "0xaa");
        let mut data = json!({"history":[{"marketId":"0xaa","timestamp":1797465601046u64,"longFundingRate":0.34,"shortFundingRate":0.34}]});
        let rows = af.decode(&data)?;
        assert_eq!(rows[0].reference_price, Some(1.));
        assert_eq!(rows[0].funding_rate, 0.34);
        data["history"][0]["shortFundingRate"] = json!(0.2);
        assert!(af.decode(&data).is_err());
        Ok(())
    }

    #[test]
    fn lighter_payer_and_amount_rounding() -> Result<()> {
        let lighter = market("LIGHTER", "1");
        let rows = lighter.decode(&json!({"code":200,"resolution":"1h","fundings":[
            {"timestamp":1735689600,"direction":"short","rate":"0.0012","value":"0.54"},
            {"timestamp":1735693200,"direction":"long","rate":"0.0002","value":"0.00000000"}
        ]}))?;
        assert!((rows[0].funding_rate + 0.000012).abs() < 1e-15);
        assert!((rows[0].reference_price.unwrap() - 45000.).abs() < 1e-8);
        assert!(rows[1].funding_rate > 0.);
        assert_eq!(rows[1].reference_price, None);
        assert!(
            lighter
                .decode(&json!({"code":200,"resolution":"1h","fundings":[{"direction":"unknown"}]}))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn refuses_wrong_instruments_and_unsettled_values() {
        let okx = market("OKX", "BTC-USDT-SWAP");
        assert!(okx.decode(&json!({"code":"0","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","fundingTime":"1","fundingRate":"0.01","realizedRate":""}]})).is_err());
        assert!(okx.decode(&json!({"code":"0","data":[{"instId":"ETH-USDT-SWAP","instType":"SWAP","fundingTime":"1","realizedRate":"0.01"}]})).is_err());
        assert!(
            market("BITGET", "BTCUSDT")
                .decode(&json!({"code":"400","data":[]}))
                .is_err()
        );
    }

    #[test]
    fn qfex_missing_hours_must_not_repeat_a_payment() {
        let rows = [0., 0., 0.0001, 0.0001, -0.0001]
            .into_iter()
            .enumerate()
            .map(|(i, rate)| Settlement {
                timestamp_ns: DAY + (21 + i as u64) * HOUR,
                funding_rate: rate,
                reference_price: None,
            })
            .collect::<Vec<_>>();
        let mut gaps = BTreeSet::new();
        withhold_forward_fills(&rows, &mut gaps);
        assert_eq!(gaps, BTreeSet::from([2 * DAY]));
    }

    #[test]
    fn backward_page_bounds_use_venue_units() -> Result<()> {
        let http = Client::new();
        for (venue, id, expected) in [
            ("GATE", "BTC_USDT", "to=1735689599"),
            ("LIGHTER", "1", "end_timestamp=1735689600"),
            ("OKX", "BTC-USDT-SWAP", "after=1735689600000"),
            ("BITGET", "BTCUSDT", "pageNo=2"),
            ("KUCOIN", "XBTUSDTM", "to=1735689599999"),
        ] {
            let req = market(venue, id)
                .request(&http, 1, 1735689600000, 2)?
                .build()?;
            assert!(req.url().query().unwrap().split('&').any(|q| q == expected));
        }
        Ok(())
    }
}
