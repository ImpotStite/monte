use super::{
    event_groups::{OriginalIds, original_id},
    holder_rewards::HolderRewards,
    records::SimulationResponseRecord,
    spec::OutputSpec,
    summary::{SimulationSummary, SimulationSummaryBuilder},
};
use monte_core::{BookEvent, InstrumentId, SignalId};
use monte_execution::OrderEvent;
use monte_post_trade::{
    ActionRecord, BboRecord, FillRecord, PostTradeRecord, PostTradeResponseRecord,
    PostTradeSink, SignalRecord, SimulationCsvWriter,
};
use monte_strategy::StrategyEngine;
use anyhow::{Context, Result};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufWriter},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SimulationOutputCounts {
    pub(crate) actions: usize,
    pub(crate) action_submits: usize,
    pub(crate) action_cancels: usize,
    pub(crate) post_trade_fills: usize,
    pub(crate) responses: usize,
    pub(crate) response_fills: usize,
}

pub(crate) struct SimulationPostTradeSink {
    writer: SimulationCsvWriter<BufWriter<File>>,
    summary: SimulationSummaryBuilder,
    counts: SimulationOutputCounts,
    pub(crate) holder_rewards: Option<HolderRewards>,
    instruments_by_internal_order_id: BTreeMap<String, InstrumentId>,
    original_ids: OriginalIds,
}

impl SimulationPostTradeSink {
    /// `original_ids` gives the strategy's own ID for each signal the run
    /// renamed.
    pub(crate) fn create(
        output: &OutputSpec,
        engine: &StrategyEngine,
        original_ids: OriginalIds,
    ) -> io::Result<Self> {
        Ok(Self {
            writer: SimulationCsvWriter::create(
                output.actions_csv.as_deref(),
                output.responses_csv.as_deref(),
                output.fills_csv.as_deref(),
            )?,
            summary: SimulationSummaryBuilder::from_engine(engine),
            counts: SimulationOutputCounts::default(),
            holder_rewards: None,
            instruments_by_internal_order_id: BTreeMap::new(),
            original_ids,
        })
    }

    pub(crate) fn write_response_for_event(
        &mut self,
        event: Option<&OrderEvent>,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Result<()> {
        let Some(event) = event else {
            return Ok(());
        };
        let renamed = fill_record
            .filter(|_| !self.original_ids.is_empty())
            .map(|record| {
                let mut record = record.clone();
                self.restore_ids(&mut record.fair_value_signal_id, &mut record.top_level_signals);
                record
            });
        let fill_record = renamed.as_ref().or(fill_record);
        let Some(record) = PostTradeResponseRecord::from_order_event_with_bbo(
            event,
            fill_record,
            prod_strategy_id,
            self.response_bbo(event, books),
        ) else {
            return Ok(());
        };
        self.writer
            .write_response(&record)
            .context("failed to write simulation response row")?;
        self.record_response(&record)?;
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }

    pub(crate) fn counts(&self) -> SimulationOutputCounts {
        self.counts
    }

    pub(crate) fn summary(
        &self,
        engine: &StrategyEngine,
        ending_mark_prices: &BTreeMap<InstrumentId, f64>,
    ) -> Result<SimulationSummary> {
        self.summary
            .clone()
            .finish(engine, self.counts.actions, ending_mark_prices)
    }

    fn restore_ids(&self, fair_value: &mut SignalId, top_level: &mut [SignalRecord]) {
        original_id(&self.original_ids, fair_value);
        for signal in top_level {
            original_id(&self.original_ids, &mut signal.signal_id);
        }
    }

    fn record_action(&mut self, record: &ActionRecord) {
        self.counts.actions += 1;
        let (submits, cancels) = record.action_type.submit_and_cancel_counts();
        self.counts.action_submits += submits;
        self.counts.action_cancels += cancels;
        if let Some(internal_order_id) = record.internal_order_id.as_ref() {
            self.instruments_by_internal_order_id
                .insert(internal_order_id.to_string(), record.instrument.clone());
        }
        self.summary.record_action(record);
    }

    fn record_fill(&mut self, record: &FillRecord) {
        self.counts.post_trade_fills += 1;
        self.summary.record_fill(record);
        if let Some(rewards) = &mut self.holder_rewards {
            rewards.record_fill(record);
        }
    }

    fn record_response(&mut self, record: &SimulationResponseRecord) -> Result<()> {
        self.counts.responses += 1;
        if matches!(record, SimulationResponseRecord::Fill(_)) {
            self.counts.response_fills += 1;
        }
        self.summary.record_response(record)?;
        Ok(())
    }

    fn response_bbo(
        &self,
        event: &OrderEvent,
        books: &BTreeMap<InstrumentId, BookEvent>,
    ) -> Option<BboRecord> {
        let internal_order_id = event.internal_order_id();
        let instrument = self
            .instruments_by_internal_order_id
            .get(internal_order_id.as_str())?;
        books.get(instrument).map(BboRecord::from_book)
    }
}

impl PostTradeSink for SimulationPostTradeSink {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        match record {
            PostTradeRecord::Action(mut record) => {
                self.restore_ids(&mut record.fair_value_signal_id, &mut record.top_level_signals);
                self.record_action(&record);
                self.writer.write_action(&record)?;
            }
            PostTradeRecord::Fill(record) => {
                self.record_fill(&record);
            }
        }
        Ok(())
    }

    fn write_order_response(
        &mut self,
        _event: &OrderEvent,
        _fill_record: Option<&FillRecord>,
        _prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}
