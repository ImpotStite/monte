//! Local OHLCV research files written by monte.market_data.candles.
//! The declared range detects truncated files, including a missing final row.

use anyhow::{Context, Result, ensure};
use monte_core::{Candle, InstrumentId};
use serde::Deserialize;
use std::io::{BufRead, Lines};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandleSeries {
    pub instrument: InstrumentId,
    pub interval_ns: u64,
    pub start_ns: u64,
    pub end_ns: u64,
}

pub struct CandleReader<R> {
    series: CandleSeries,
    lines: Lines<R>,
    next_ns: u64,
}

impl<R: BufRead> CandleReader<R> {
    pub fn new(input: R) -> Result<Self> {
        let mut lines = input.lines();
        let header = lines.next().context("missing candle header")??;
        let series: CandleSeries =
            serde_json::from_str(&header).context("invalid candle header")?;
        ensure!(
            !series.instrument.as_str().is_empty()
                && series.interval_ns > 0
                && series.start_ns < series.end_ns
                && series.start_ns.is_multiple_of(series.interval_ns)
                && series.end_ns.is_multiple_of(series.interval_ns),
            "expected an aligned, nonempty candle range"
        );
        Ok(Self {
            next_ns: series.start_ns,
            series,
            lines,
        })
    }

    pub fn series(&self) -> &CandleSeries {
        &self.series
    }

    pub fn next_candle(&mut self) -> Result<Option<Candle>> {
        let Some(line) = self.lines.next() else {
            ensure!(
                self.next_ns == self.series.end_ns,
                "missing candle at {}",
                self.next_ns
            );
            return Ok(None);
        };
        let candle: Candle = serde_json::from_str(&line?)
            .with_context(|| format!("invalid candle at {}", self.next_ns))?;
        ensure!(
            self.next_ns < self.series.end_ns && candle.start_ns == self.next_ns,
            "unexpected candle at {}, expected {} within the declared range",
            candle.start_ns,
            self.next_ns
        );
        // serde_json rejects non-finite f64s.
        ensure!(
            candle.low > 0.0
                && candle.low <= candle.open.min(candle.close)
                && candle.high >= candle.open.max(candle.close)
                && candle.volume >= 0.0,
            "invalid OHLCV at {}",
            self.next_ns
        );
        self.next_ns += self.series.interval_ns;
        Ok(Some(candle))
    }
}
