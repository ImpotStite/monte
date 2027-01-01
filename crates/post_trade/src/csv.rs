use crate::csv_writer::{CsvFile, CsvRow, open_append_file};
use crate::{
    ActionRecord, ActionTriggerType, ActionType, BboRecord, FillRecord, PostTradeRecord,
    PostTradeSink,
};
use monte_core::{OrderType, ResponseLifecycleTimestamps, Side, TimeInForce, Timestamp};
use monte_execution::{FillLiquidity, OrderEvent};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

pub(crate) const ACTIONS_CSV_HEADER: &[&str] = &[
    "timestamp",
    "source_event_ts",
    "feed_receive_ts",
    "packet_publish_ts",
    "packet_receive_ts",
    "decision_ts",
    "worker_receive_ts",
    "send_start_ts",
    "send_done_ts",
    "receipt_poll_start_ts",
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "strategy_mode",
    "action_type",
    "trigger_type",
    "internal_order_id",
    "instrument",
    "side",
    "price",
    "quantity",
    "order_type",
    "time_in_force",
    "position_instr",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
    "post_only",
    "trigger_exchange",
    "trigger_instrument",
    "trigger_channel",
    "trigger_publisher_session_id",
    "trigger_publisher_sequence",
    "trigger_source_sequence",
];

pub(crate) const RESPONSES_CSV_HEADER: &[&str] = &[
    "timestamp",
    "answer_observed_ts",
    "venue_ts",
    "response_apply_ts",
    "latest_market_data_source_ts_seen",
    "latest_market_data_receive_ts_seen",
    "response_type",
    "response_detail",
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "internal_order_id",
    "venue_order_id",
    "fill_id",
    "transaction_hash",
    "instrument",
    "side",
    "price",
    "quantity",
    "remaining_quantity",
    "fee_quote",
    "position_instr_after_fill",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "fill_edge_bps",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
    "liquidity",
    "while_canceling",
    "time_in_force",
    "post_only",
];

#[derive(Clone, Debug)]
pub enum PostTradeResponseRecord {
    Accepted {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        venue_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Rejected {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        reject_reason: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    CancelAccepted {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    CancelRejected {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        reject_reason: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Expired {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Fill(FillRecord),
    /// A cancelled trade, with the original fill's side, price, quantity and
    /// fee.
    FillReversed {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        internal_order_id: String,
        fill_id: String,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
}

impl PostTradeResponseRecord {
    /// Picks the file this record's row belongs in, for live and simulation
    /// alike: a fill goes to the fills file and every other response,
    /// `fill_reversed` included, to the responses file.
    pub(crate) fn route<T>(&self, responses: T, fills: T) -> T {
        if matches!(self, Self::Fill(_)) {
            fills
        } else {
            responses
        }
    }

    pub fn from_order_event(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Option<Self> {
        Self::from_order_event_with_bbo(event, fill_record, prod_strategy_id, None)
    }

    pub fn from_order_event_with_bbo(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Option<Self> {
        Self::from_order_event_with_bbo_and_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            ResponseLifecycleTimestamps::default(),
        )
    }

    pub fn from_order_event_with_bbo_and_timing(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Option<Self> {
        match event {
            OrderEvent::Accepted {
                timestamp,
                internal_order_id,
                venue_order_id,
                transaction_hash,
            } => Some(Self::Accepted {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                venue_order_id: venue_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::Rejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            } => Some(Self::Rejected {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                reject_reason: reason.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash,
            } => Some(Self::CancelAccepted {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::CancelRejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            } => Some(Self::CancelRejected {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                reject_reason: reason.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash,
            } => Some(Self::Expired {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::FillReversed {
                timestamp,
                internal_order_id,
                fill_id,
                side,
                price,
                quantity,
                fee_quote,
            } => Some(Self::FillReversed {
                timestamp: *timestamp,
                prod_strategy_id,
                internal_order_id: internal_order_id.to_string(),
                fill_id: fill_id.clone(),
                side: *side,
                price: *price,
                quantity: *quantity,
                fee_quote: *fee_quote,
                bbo,
                timing,
            }),
            OrderEvent::GroupFill { .. } | OrderEvent::Filled { .. } => {
                fill_record.cloned().map(|mut record| {
                    record.response_lifecycle_timestamps = timing;
                    Self::Fill(record)
                })
            }
        }
    }
}

/// Writes a live or shadow-live run's actions, responses, and fills to their
/// own CSVs, flushing after every row. Responses and fills have the same
/// columns.
pub struct CsvPostTradeWriter<A, R> {
    actions_csv: CsvFile<A>,
    responses_csv: CsvFile<R>,
    fills_csv: CsvFile<R>,
    context: PostTradeCsvContext,
}

impl CsvPostTradeWriter<BufWriter<File>, BufWriter<File>> {
    pub fn create(
        actions_path: &Path,
        responses_path: &Path,
        fills_path: &Path,
    ) -> io::Result<Self> {
        Self::with_headers_on_disk(
            CsvFile::create(actions_path, ACTIONS_CSV_HEADER)?,
            CsvFile::create(responses_path, RESPONSES_CSV_HEADER)?,
            CsvFile::create(fills_path, RESPONSES_CSV_HEADER)?,
        )
    }

    pub fn append(
        actions_path: &Path,
        responses_path: &Path,
        fills_path: &Path,
    ) -> io::Result<Self> {
        Self::with_headers_on_disk(
            CsvFile::append(actions_path, ACTIONS_CSV_HEADER)?,
            CsvFile::append(responses_path, RESPONSES_CSV_HEADER)?,
            CsvFile::append(fills_path, RESPONSES_CSV_HEADER)?,
        )
    }

    /// Flushes the headers now, not with each file's first row: a run that has
    /// not filled, even one that is killed, leaves a fills file that says so.
    fn with_headers_on_disk(
        actions_csv: CsvFile<BufWriter<File>>,
        responses_csv: CsvFile<BufWriter<File>>,
        fills_csv: CsvFile<BufWriter<File>>,
    ) -> io::Result<Self> {
        let mut writer = Self {
            actions_csv,
            responses_csv,
            fills_csv,
            context: PostTradeCsvContext::default(),
        };
        writer.flush()?;
        Ok(writer)
    }
}

impl<A: Write, R: Write> CsvPostTradeWriter<A, R> {
    pub fn write_action(&mut self, record: &ActionRecord) -> io::Result<()> {
        self.context.record_action(record);
        self.actions_csv
            .write_row(|row| write_action_csv_row(row, record, &self.context))?;
        self.actions_csv.flush()
    }

    pub fn write_response(&mut self, record: &PostTradeResponseRecord) -> io::Result<()> {
        let csv = record.route(&mut self.responses_csv, &mut self.fills_csv);
        csv.write_row(|row| write_response_csv_row(row, record, &self.context))?;
        self.context.finish_response(record);
        csv.flush()
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.actions_csv.flush()?;
        self.responses_csv.flush()?;
        self.fills_csv.flush()
    }
}

impl<A: Write, R: Write> PostTradeSink for CsvPostTradeWriter<A, R> {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        match record {
            PostTradeRecord::Action(record) => {
                self.write_action(&record)?;
            }
            PostTradeRecord::Fill(_) => {
                self.context.fills += 1;
            }
        }
        Ok(())
    }

    fn write_order_response(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        if let Some(record) =
            PostTradeResponseRecord::from_order_event(event, fill_record, prod_strategy_id)
        {
            self.write_response(&record)?;
        }
        Ok(())
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.write_order_response_with_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            ResponseLifecycleTimestamps::default(),
        )
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        if let Some(record) = PostTradeResponseRecord::from_order_event_with_bbo_and_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            timing,
        ) {
            self.write_response(&record)?;
        }
        Ok(())
    }
}

pub struct PostTradeLogWriter<J, A, R> {
    jsonl: crate::JsonlPostTradeWriter<J>,
    csv: CsvPostTradeWriter<A, R>,
}

impl PostTradeLogWriter<BufWriter<File>, BufWriter<File>, BufWriter<File>> {
    pub fn open(
        jsonl_path: &Path,
        actions_path: &Path,
        responses_path: &Path,
        fills_path: &Path,
    ) -> io::Result<Self> {
        Ok(Self {
            jsonl: crate::JsonlPostTradeWriter::new(open_append_file(jsonl_path)?),
            csv: CsvPostTradeWriter::append(actions_path, responses_path, fills_path)?,
        })
    }
}

impl<J: Write, A: Write, R: Write> PostTradeSink for PostTradeLogWriter<J, A, R> {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        self.csv.write_record(record.clone())?;
        self.jsonl.write_record(record)
    }

    fn write_order_response(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response(event, fill_record, prod_strategy_id)
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response_with_bbo(event, fill_record, prod_strategy_id, bbo)
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response_with_timing(event, fill_record, prod_strategy_id, bbo, timing)
    }
}

pub fn write_post_trade_csv_logs(
    records: &[PostTradeRecord],
    responses: &[PostTradeResponseRecord],
    action_log_path: &Path,
    response_log_path: &Path,
) -> io::Result<(usize, usize, usize, usize)> {
    let response_fills = responses
        .iter()
        .filter(|record| matches!(record, PostTradeResponseRecord::Fill(_)))
        .count();
    let mut csv_context = PostTradeCsvContext::from_records(records);

    let mut actions_csv = CsvFile::create(action_log_path, ACTIONS_CSV_HEADER)?;
    for record in records {
        if let PostTradeRecord::Action(record) = record {
            actions_csv.write_row(|row| write_action_csv_row(row, record, &csv_context))?;
        }
    }
    actions_csv.flush()?;

    let mut responses_csv = CsvFile::create(response_log_path, RESPONSES_CSV_HEADER)?;
    for record in responses {
        responses_csv.write_row(|row| write_response_csv_row(row, record, &csv_context))?;
    }
    responses_csv.flush()?;
    csv_context.flush_counts(response_fills)
}

#[derive(Default)]
pub(crate) struct PostTradeCsvContext {
    submit_actions: BTreeMap<String, ActionRecord>,
    /// Each order's cancels the venue has not answered, oldest first. A
    /// venue answers them in order, and a strategy can send the next before
    /// the response to the last is written, as when both come of one poll.
    cancel_actions: BTreeMap<String, VecDeque<ActionRecord>>,
    submits: usize,
    cancels: usize,
    fills: usize,
}

impl PostTradeCsvContext {
    fn from_records(records: &[PostTradeRecord]) -> Self {
        let mut context = Self::default();
        for record in records {
            match record {
                PostTradeRecord::Action(action) => context.record_action(action),
                PostTradeRecord::Fill(_) => context.fills += 1,
            }
        }
        context
    }

    pub(crate) fn record_action(&mut self, action: &ActionRecord) {
        let (submits, cancels) = action.action_type.submit_and_cancel_counts();
        self.submits += submits;
        self.cancels += cancels;
        let Some(internal_order_id) = action.internal_order_id.as_ref() else {
            return;
        };
        let raw_id = internal_order_id.to_string();
        match action.action_type {
            ActionType::Submit | ActionType::IocSubmit => self.record_submit(raw_id, action),
            ActionType::Cancel => self.record_cancel(raw_id, action.clone()),
            ActionType::Modify => {
                if let Some(parent) = action.parent_internal_order_id.as_ref() {
                    self.record_replaced_parent(parent.to_string(), action);
                }
                self.record_submit(raw_id, action);
            }
        }
    }

    fn record_submit(&mut self, raw_id: String, action: &ActionRecord) {
        self.submit_actions.entry(raw_id).or_insert(action.clone());
    }

    /// The parent's cancel response describes the parent as it was submitted,
    /// not the replacement, so it keys off the parent's own submit when known.
    fn record_replaced_parent(&mut self, raw_parent_id: String, action: &ActionRecord) {
        let mut cancel = self
            .submit_actions
            .get(&raw_parent_id)
            .cloned()
            .unwrap_or_else(|| action.clone());
        cancel.timestamp = action.timestamp;
        cancel.trigger_type = action.trigger_type;
        cancel.market_data_trigger = action.market_data_trigger.clone();
        cancel.venue_order_id = action.venue_order_id.clone();
        self.record_cancel(raw_parent_id, cancel);
    }

    fn record_cancel(&mut self, raw_id: String, cancel: ActionRecord) {
        self.cancel_actions
            .entry(raw_id)
            .or_default()
            .push_back(cancel);
    }

    /// The venue answered the order's oldest unanswered cancel.
    fn finish_cancel(&mut self, internal_order_id: &str) {
        if let Some(cancels) = self.cancel_actions.get_mut(internal_order_id) {
            cancels.pop_front();
            if cancels.is_empty() {
                self.cancel_actions.remove(internal_order_id);
            }
        }
    }

    /// The CSVs write an order's nonce, the last `|` field of its ID
    /// (`strategy|actor|side|nonce`), which the order manager never reuses
    /// in a run; the JSONL records write the whole ID, so the two join on the
    /// nonce. An ID of another shape is written whole.
    fn write_internal_order_id<W: Write>(
        &self,
        row: &mut CsvRow<'_, W>,
        internal_order_id: &str,
    ) -> io::Result<()> {
        let nonce = internal_order_id
            .rsplit_once('|')
            .map_or(internal_order_id, |(_, nonce)| nonce);
        row.field_str(nonce)
    }

    fn submit_action(&self, internal_order_id: &str) -> Option<&ActionRecord> {
        self.submit_actions.get(internal_order_id)
    }

    fn cancel_action(&self, internal_order_id: &str) -> Option<&ActionRecord> {
        self.cancel_actions.get(internal_order_id)?.front()
    }

    pub(crate) fn finish_response(&mut self, record: &PostTradeResponseRecord) {
        match record {
            PostTradeResponseRecord::Accepted {
                internal_order_id: _,
                ..
            } => {}
            PostTradeResponseRecord::Rejected {
                internal_order_id, ..
            }
            | PostTradeResponseRecord::Expired {
                internal_order_id, ..
            } => {
                self.submit_actions.remove(internal_order_id);
            }
            PostTradeResponseRecord::CancelAccepted {
                internal_order_id, ..
            } => {
                self.finish_cancel(internal_order_id);
                self.submit_actions.remove(internal_order_id);
            }
            PostTradeResponseRecord::CancelRejected {
                internal_order_id, ..
            } => {
                self.finish_cancel(internal_order_id);
            }
            PostTradeResponseRecord::FillReversed { .. } => {}
            PostTradeResponseRecord::Fill(record) => {
                if record.remaining_quantity <= 0.0 {
                    self.submit_actions
                        .remove(record.internal_order_id.as_str());
                }
            }
        }
    }

    fn flush_counts(&mut self, response_fills: usize) -> io::Result<(usize, usize, usize, usize)> {
        Ok((self.submits, self.cancels, self.fills, response_fills))
    }
}

pub(crate) fn write_action_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    record: &ActionRecord,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    row.field_u64(record.timestamp)?;
    write_action_lifecycle_timestamps(row, record)?;
    row.field_display_escaped(&record.strategy_id)?;
    row.field_u64(record.prod_strategy_id)?;
    row.field_display_escaped(&record.actor_id)?;
    row.field_str(&record.actor_type)?;
    row.field_str(record.strategy_mode.as_str())?;
    row.field_str(action_type_text(record.action_type))?;
    row.field_str(trigger_type_text(record.trigger_type))?;
    if let Some(internal_order_id) = record.internal_order_id.as_ref() {
        context.write_internal_order_id(row, internal_order_id.as_str())?;
    } else {
        row.empty_field()?;
    }
    row.field_display_escaped(&record.instrument)?;
    row.field_str(record.side.as_str())?;
    row.field_option_f64(record.price)?;
    row.field_option_f64(record.quantity)?;
    row.field_option_str(record.order_type.map(OrderType::as_str))?;
    row.field_option_str(record.time_in_force.map(TimeInForce::as_str))?;
    row.field_f64(record.position_instr)?;
    row.field_display_escaped(&record.fair_value_signal_id)?;
    row.field_f64(record.fair_value)?;
    row.field_bool(record.fair_value_is_valid)?;
    row.field_option_f64(record.bbo.best_bid_price)?;
    row.field_option_f64(record.bbo.best_bid_quantity)?;
    row.field_option_f64(record.bbo.best_ask_price)?;
    row.field_option_f64(record.bbo.best_ask_quantity)?;
    write_option_bool(row, record.post_only)?;
    let trigger = record.market_data_trigger.as_deref();
    row.field_option_str(trigger.map(|t| t.exchange.as_str()))?;
    row.field_option_str(trigger.map(|t| t.instrument.as_str()))?;
    row.field_option_str(trigger.and_then(|t| t.channel.as_deref()))?;
    row.field_option_str(trigger.and_then(|t| t.publisher_session_id.as_deref()))?;
    row.field_option_u64(trigger.and_then(|t| t.publisher_sequence))?;
    row.field_option_u64(trigger.and_then(|t| t.source_sequence))
}

fn write_action_lifecycle_timestamps(
    row: &mut CsvRow<'_, impl Write>,
    record: &ActionRecord,
) -> io::Result<()> {
    let timestamps = record.lifecycle_timestamps;
    row.field_option_u64(timestamps.source_event_ts)?;
    row.field_option_u64(timestamps.feed_receive_ts)?;
    row.field_option_u64(timestamps.packet_publish_ts)?;
    row.field_option_u64(timestamps.packet_receive_ts)?;
    row.field_option_u64(timestamps.decision_ts)?;
    row.field_option_u64(timestamps.worker_receive_ts)?;
    row.field_option_u64(timestamps.send_start_ts)?;
    row.field_option_u64(timestamps.send_done_ts)?;
    row.field_option_u64(timestamps.receipt_poll_start_ts)
}

fn write_response_lifecycle_timestamps(
    row: &mut CsvRow<'_, impl Write>,
    timestamps: ResponseLifecycleTimestamps,
) -> io::Result<()> {
    row.field_option_u64(timestamps.answer_observed_ts)?;
    row.field_option_u64(timestamps.venue_ts)?;
    row.field_option_u64(timestamps.response_apply_ts)?;
    row.field_option_u64(timestamps.latest_market_data_source_ts_seen)?;
    row.field_option_u64(timestamps.latest_market_data_receive_ts_seen)
}

pub(crate) fn write_response_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    record: &PostTradeResponseRecord,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    match record {
        PostTradeResponseRecord::Accepted {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            venue_order_id,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "accepted",
            *prod_strategy_id,
            internal_order_id,
            Some(venue_order_id.as_str()),
            None,
            transaction_hash.as_deref(),
            context.submit_action(internal_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::Rejected {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            reject_reason,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "rejected",
            *prod_strategy_id,
            internal_order_id,
            None,
            Some(reject_reason.as_str()),
            transaction_hash.as_deref(),
            context.submit_action(internal_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::CancelAccepted {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            transaction_hash,
            bbo,
            timing,
        } => {
            let action = context.cancel_action(internal_order_id);
            let venue_order_id = action.and_then(|action| action.venue_order_id.as_ref());
            write_response_event_csv_row(
                row,
                *timestamp,
                *timing,
                "cancel_accepted",
                *prod_strategy_id,
                internal_order_id,
                venue_order_id.map(|venue_order_id| venue_order_id.as_str()),
                None,
                transaction_hash.as_deref(),
                action,
                bbo.as_ref(),
                context,
            )
        }
        PostTradeResponseRecord::CancelRejected {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            reject_reason,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "cancel_rejected",
            *prod_strategy_id,
            internal_order_id,
            None,
            Some(reject_reason.as_str()),
            transaction_hash.as_deref(),
            context.cancel_action(internal_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::Expired {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "expired",
            *prod_strategy_id,
            internal_order_id,
            None,
            None,
            transaction_hash.as_deref(),
            context.submit_action(internal_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::FillReversed {
            timestamp,
            prod_strategy_id,
            internal_order_id,
            fill_id,
            side,
            price,
            quantity,
            fee_quote,
            bbo,
            timing,
        } => {
            // The order's submit may be long gone, so what names the Strategy,
            // Actor and instrument is filled in only while it is known.
            let action = context.submit_action(internal_order_id);
            row.field_u64(*timestamp)?;
            write_response_lifecycle_timestamps(row, *timing)?;
            row.field_str("fill_reversed")?;
            row.empty_field()?;
            row.field_option_str(action.map(|action| action.strategy_id.as_str()))?;
            row.field_u64(*prod_strategy_id)?;
            row.field_option_str(action.map(|action| action.actor_id.as_str()))?;
            row.field_option_str(action.map(|action| action.actor_type.as_str()))?;
            context.write_internal_order_id(row, internal_order_id)?;
            row.empty_field()?;
            row.field_str(fill_id)?;
            row.empty_field()?;
            row.field_option_str(action.map(|action| action.instrument.as_str()))?;
            row.field_str(side.as_str())?;
            row.field_f64(*price)?;
            row.field_f64(*quantity)?;
            row.empty_field()?;
            row.field_f64(*fee_quote)?;
            // position_instr_after_fill through fill_edge_bps.
            for _ in 0..5 {
                row.empty_field()?;
            }
            row.field_option_f64(bbo.as_ref().and_then(|bbo| bbo.best_bid_price))?;
            row.field_option_f64(bbo.as_ref().and_then(|bbo| bbo.best_bid_quantity))?;
            row.field_option_f64(bbo.as_ref().and_then(|bbo| bbo.best_ask_price))?;
            row.field_option_f64(bbo.as_ref().and_then(|bbo| bbo.best_ask_quantity))?;
            write_order_terms(row, action)
        }
        PostTradeResponseRecord::Fill(record) => {
            row.field_u64(record.timestamp)?;
            write_response_lifecycle_timestamps(row, record.response_lifecycle_timestamps)?;
            row.field_str("fill")?;
            row.field_option_str(record.group_members.as_ref().map(|_| "ambiguous_modify"))?;
            row.field_display_escaped(&record.strategy_id)?;
            row.field_u64(record.prod_strategy_id)?;
            row.field_display_escaped(&record.actor_id)?;
            row.field_str(&record.actor_type)?;
            context.write_internal_order_id(row, record.internal_order_id.as_str())?;
            // A log from an older build has only the group's.
            let venue_order_id = record.venue_order_id.as_ref();
            let venue_order_id = venue_order_id.or(record.group_venue_order_id.as_ref());
            row.field_option_str(venue_order_id.map(|oid| oid.as_str()))?;
            row.field_str(&record.fill_id)?;
            row.field_option_str(record.transaction_hash.as_deref())?;
            row.field_display_escaped(&record.instrument)?;
            row.field_str(record.side.as_str())?;
            row.field_f64(record.price)?;
            row.field_f64(record.quantity)?;
            row.field_f64(record.remaining_quantity)?;
            row.field_f64(record.fee_quote)?;
            row.field_f64(record.position_instr_after_fill)?;
            row.field_display_escaped(&record.fair_value_signal_id)?;
            row.field_f64(record.fair_value)?;
            row.field_bool(record.fair_value_is_valid)?;
            row.field_option_f64(record.fill_edge_bps)?;
            row.field_option_f64(record.bbo.best_bid_price)?;
            row.field_option_f64(record.bbo.best_bid_quantity)?;
            row.field_option_f64(record.bbo.best_ask_price)?;
            row.field_option_f64(record.bbo.best_ask_quantity)?;
            row.field_str(match record.liquidity {
                FillLiquidity::Passive => "passive",
                FillLiquidity::Aggressive => "aggressive",
                FillLiquidity::Unknown => "unknown",
            })?;
            write_option_bool(row, record.while_canceling)?;
            row.field_option_str(record.time_in_force.map(TimeInForce::as_str))?;
            write_option_bool(row, record.post_only)
        }
    }
}

fn write_response_event_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    timestamp: Timestamp,
    timing: ResponseLifecycleTimestamps,
    response_type: &str,
    prod_strategy_id: u64,
    internal_order_id: &str,
    venue_order_id: Option<&str>,
    reject_reason: Option<&str>,
    transaction_hash: Option<&str>,
    action: Option<&ActionRecord>,
    response_bbo: Option<&BboRecord>,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    if let Some(action) = action {
        row.field_u64(timestamp)?;
        write_response_lifecycle_timestamps(row, timing)?;
        row.field_str(response_type)?;
        row.field_option_str(reject_reason)?;
        row.field_display_escaped(&action.strategy_id)?;
        row.field_u64(action.prod_strategy_id)?;
        row.field_display_escaped(&action.actor_id)?;
        row.field_str(&action.actor_type)?;
        context.write_internal_order_id(row, internal_order_id)?;
        row.field_option_str(venue_order_id)?;
        row.empty_field()?;
        row.field_option_str(transaction_hash)?;
        row.field_display_escaped(&action.instrument)?;
        row.field_str(action.side.as_str())?;
        row.field_option_f64(action.price)?;
        row.field_option_f64(action.quantity)?;
        write_response_event_remaining_quantity(row, response_type, action)?;
        row.field_str("0")?;
        row.field_f64(action.position_instr)?;
        row.field_display_escaped(&action.fair_value_signal_id)?;
        row.field_f64(action.fair_value)?;
        row.field_bool(action.fair_value_is_valid)?;
        row.empty_field()?;
        row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_bid_price))?;
        row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_bid_quantity))?;
        row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_ask_price))?;
        row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_ask_quantity))?;
        return write_order_terms(row, Some(action));
    }

    row.field_u64(timestamp)?;
    write_response_lifecycle_timestamps(row, timing)?;
    row.field_str(response_type)?;
    row.field_option_str(reject_reason)?;
    row.empty_field()?;
    row.field_u64(prod_strategy_id)?;
    row.empty_field()?;
    row.empty_field()?;
    context.write_internal_order_id(row, internal_order_id)?;
    row.field_option_str(venue_order_id)?;
    row.empty_field()?;
    row.field_option_str(transaction_hash)?;
    // instrument through fill_edge_bps: this row knows none of them.
    for _ in 0..11 {
        row.empty_field()?;
    }
    row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_bid_price))?;
    row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_bid_quantity))?;
    row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_ask_price))?;
    row.field_option_f64(response_bbo.and_then(|bbo| bbo.best_ask_quantity))?;
    write_order_terms(row, None)
}

/// The columns from `liquidity` on, for a row that is not a fill: the first
/// two describe only fills.
fn write_order_terms(
    row: &mut CsvRow<'_, impl Write>,
    action: Option<&ActionRecord>,
) -> io::Result<()> {
    row.empty_field()?;
    row.empty_field()?;
    let time_in_force = action.and_then(|action| action.time_in_force);
    row.field_option_str(time_in_force.map(TimeInForce::as_str))?;
    write_option_bool(row, action.and_then(|action| action.post_only))
}

fn write_option_bool(row: &mut CsvRow<'_, impl Write>, value: Option<bool>) -> io::Result<()> {
    match value {
        Some(value) => row.field_bool(value),
        None => row.empty_field(),
    }
}

fn write_response_event_remaining_quantity(
    row: &mut CsvRow<'_, impl Write>,
    response_type: &str,
    action: &ActionRecord,
) -> io::Result<()> {
    match response_type {
        "accepted" => row.field_option_f64(action.quantity),
        "cancel_accepted" => row.field_str("0"),
        _ => row.empty_field(),
    }
}

fn action_type_text(action_type: ActionType) -> &'static str {
    match action_type {
        ActionType::Submit => "submit",
        ActionType::Cancel => "cancel",
        ActionType::IocSubmit => "ioc_submit",
        ActionType::Modify => "modify",
    }
}

fn trigger_type_text(trigger_type: ActionTriggerType) -> &'static str {
    match trigger_type {
        ActionTriggerType::MarketData => "market_data",
        ActionTriggerType::EndOfPacket => "end_of_packet",
        ActionTriggerType::TimeClock => "time_clock",
        ActionTriggerType::ManualControl => "manual_control",
        ActionTriggerType::Shutdown => "shutdown",
        ActionTriggerType::StaleFeed => "stale_feed",
        ActionTriggerType::CrossedBook => "crossed_book",
        ActionTriggerType::UnseededFeed => "unseeded_feed",
        ActionTriggerType::FeedGap => "feed_gap",
        ActionTriggerType::Funding => "funding",
        ActionTriggerType::Yield => "yield",
        ActionTriggerType::PnlMarkResume => "pnl_mark_resume",
        ActionTriggerType::TradingHours => "trading_hours",
        ActionTriggerType::FeedHoldReleased => "feed_hold_released",
        ActionTriggerType::RateLimitBackoff => "rate_limit_backoff",
        ActionTriggerType::SubmitRejectCooldown => "submit_reject_cooldown",
        ActionTriggerType::Accepted => "accepted",
        ActionTriggerType::Rejected => "rejected",
        ActionTriggerType::CancelAccepted => "cancel_accepted",
        ActionTriggerType::CancelRejected => "cancel_rejected",
        ActionTriggerType::Fill => "fill",
        ActionTriggerType::FillReversed => "fill_reversed",
        ActionTriggerType::Expired => "expired",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BboRecord, PostTradeRecord, RecordStrategyMode};
    use monte_core::{
        ActionLifecycleTimestamps, ActorId, InstrumentId, InternalOrderId,
        ResponseLifecycleTimestamps, Side, SignalId, StrategyId, VenueOrderId,
    };

    /// A response the writer has no action for still has to fill the header's
    /// columns: a row that is one field long shifts every column after it.
    #[test]
    fn every_response_row_is_as_wide_as_the_header() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        writer
            .write_response(&PostTradeResponseRecord::CancelAccepted {
                timestamp: 1,
                prod_strategy_id: 0,
                internal_order_id: "Strategy:s|Quoter:q|buy|1".to_owned(),
                transaction_hash: Some("0xcancel".to_owned()),
                bbo: None,
                timing: ResponseLifecycleTimestamps::default(),
            })
            .unwrap();

        let reversal = OrderEvent::FillReversed {
            timestamp: 2,
            internal_order_id: "Strategy:s|Quoter:q|buy|1".into(),
            fill_id: "77".to_owned(),
            side: Side::Buy,
            price: 99.5,
            quantity: 2.0,
            fee_quote: 0.25,
        };
        // Once without the order's submit and once with it.
        writer.write_order_response(&reversal, None, 42).unwrap();
        writer.write_action(&submit_action()).unwrap();
        writer.write_order_response(&reversal, None, 42).unwrap();

        let [_, responses, _] = writer.into_strings();
        let last: Vec<&str> = responses.lines().last().unwrap().split(',').collect();
        for (column, value) in [
            ("response_type", "fill_reversed"),
            ("instrument", "KURU1.MONUSDC"),
            ("fill_id", "77"),
            ("side", "buy"),
            ("price", "99.5"),
            ("quantity", "2"),
            ("fee_quote", "0.25"),
            ("liquidity", ""),
            ("while_canceling", ""),
            ("time_in_force", "gtc"),
            ("post_only", "false"),
        ] {
            let index = RESPONSES_CSV_HEADER.iter().position(|name| *name == column);
            assert_eq!(last[index.unwrap()], value, "{column}");
        }
        for line in responses.lines() {
            assert_eq!(
                line.split(',').count(),
                RESPONSES_CSV_HEADER.len(),
                "{line}"
            );
        }
    }

    fn submit_action() -> ActionRecord {
        ActionRecord {
            timestamp: 100,
            lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            market_data_trigger: None,
            internal_order_id: Some(InternalOrderId::from("Strategy:s|Quoter:q|buy|1")),
            venue_order_id: None,
            parent_internal_order_id: None,
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            price: Some(99.98),
            quantity: Some(1000.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            post_only: Some(false),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: Some(99.0),
                best_bid_quantity: Some(10.0),
                best_ask_price: Some(101.0),
                best_ask_quantity: Some(20.0),
            },
            top_level_signals: Vec::new(),
        }
    }

    fn accepted_response(
        action: &ActionRecord,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> PostTradeResponseRecord {
        PostTradeResponseRecord::Accepted {
            timestamp: 101,
            prod_strategy_id: action.prod_strategy_id,
            internal_order_id: action.internal_order_id.as_ref().unwrap().to_string(),
            venue_order_id: "venue-1".to_owned(),
            transaction_hash: Some("0xsubmit".to_owned()),
            bbo,
            timing,
        }
    }

    #[test]
    fn streaming_csv_writer_writes_actions_and_order_responses() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = submit_action();

        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::Accepted {
                    timestamp: 101,
                    internal_order_id: action.internal_order_id.clone().unwrap(),
                    venue_order_id: VenueOrderId::from("venue-1"),
                    transaction_hash: Some("0xsubmit".to_owned()),
                },
                None,
                42,
            )
            .unwrap();
        let mut rejected_action = action.clone();
        rejected_action.timestamp = 102;
        rejected_action.post_only = Some(true);
        rejected_action.internal_order_id =
            Some(InternalOrderId::from("Strategy:s|Quoter:q|sell|2"));
        rejected_action.side = Side::Sell;
        writer
            .write_record(PostTradeRecord::Action(rejected_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::Rejected {
                    timestamp: 103,
                    internal_order_id: rejected_action.internal_order_id.clone().unwrap(),
                    reason: monte_execution::RejectReason::PostOnlyWouldCross(
                        "post_only_would_cross_resting_liquidity".to_owned(),
                    ),
                    transaction_hash: Some("0xrejected".to_owned()),
                },
                None,
                42,
            )
            .unwrap();
        let mut cancel_action = action.clone();
        cancel_action.timestamp = 104;
        cancel_action.action_type = ActionType::Cancel;
        cancel_action.trigger_type = ActionTriggerType::MarketData;
        cancel_action.venue_order_id = Some(VenueOrderId::from("venue-1"));
        writer
            .write_record(PostTradeRecord::Action(cancel_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::CancelRejected {
                    timestamp: 105,
                    internal_order_id: cancel_action.internal_order_id.clone().unwrap(),
                    reason: monte_execution::RejectReason::OrderNotLive(
                        "unknown_simulated_order".to_owned(),
                    ),
                    transaction_hash: Some("0xcancel-rejected".to_owned()),
                },
                None,
                42,
            )
            .unwrap();

        cancel_action.post_only = None;
        writer
            .write_record(PostTradeRecord::Action(cancel_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::CancelAccepted {
                    timestamp: 106,
                    internal_order_id: cancel_action.internal_order_id.clone().unwrap(),
                    transaction_hash: Some("0xcancel".to_owned()),
                },
                None,
                42,
            )
            .unwrap();

        let [actions, responses, _] = writer.into_strings();
        assert!(actions.contains("timestamp,source_event_ts,feed_receive_ts,packet_publish_ts"));
        let post_only = ACTIONS_CSV_HEADER
            .iter()
            .position(|&col| col == "post_only")
            .unwrap();
        let flags: Vec<_> = actions
            .lines()
            .map(|line| line.split(',').nth(post_only).unwrap())
            .collect();
        assert_eq!(flags, ["post_only", "false", "true", "false", ""]);
        assert!(actions.lines().skip(1).all(|line| line.ends_with(",,,,,,")));
        assert!(actions.contains("100,,,,,,,,,,Strategy:s,42,Quoter:q,Quoter,normal,submit"));
        assert!(responses.contains("timestamp,answer_observed_ts,venue_ts,response_apply_ts"));
        assert!(
            responses
                .contains("101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,,0xsubmit")
        );
        assert!(responses.contains(
            "101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,,0xsubmit,KURU1.MONUSDC,buy,99.98,1000,1000,0,0,Midpoint:fair,100,true,,,,"
        ));
        assert!(responses.contains(
            "103,,,,,,rejected,post_only_would_cross_resting_liquidity,Strategy:s,42,Quoter:q,Quoter,2,,,0xrejected"
        ));
        assert!(responses.contains(
            "105,,,,,,cancel_rejected,unknown_simulated_order,Strategy:s,42,Quoter:q,Quoter,1,,,0xcancel-rejected"
        ));
        assert!(responses.contains(
            "106,,,,,,cancel_accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,,0xcancel"
        ));
    }

    /// The CSVs name an order by its ID's nonce, as the JSONL's full ID ends,
    /// not by the order the writer first saw it: a modify can be recorded
    /// before a submit with a lower nonce, and a nonce can go unused.
    #[test]
    fn csv_rows_name_orders_by_their_id_nonce() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = |timestamp, internal_order_id: &str, side| ActionRecord {
            timestamp,
            lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            market_data_trigger: None,
            internal_order_id: Some(InternalOrderId::from(internal_order_id)),
            venue_order_id: None,
            parent_internal_order_id: None,
            instrument: InstrumentId::from("HYPERLIQUID.MONUSDCP"),
            side,
            price: Some(1.0),
            quantity: Some(10.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            post_only: Some(false),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 1.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: None,
                best_bid_quantity: None,
                best_ask_price: None,
                best_ask_quantity: None,
            },
            top_level_signals: Vec::new(),
        };
        for (timestamp, id, side) in [
            (100, "Strategy:s|Quoter:q|sell|7", Side::Sell),
            (101, "Strategy:s|Quoter:q|buy|5", Side::Buy),
        ] {
            writer
                .write_record(PostTradeRecord::Action(action(timestamp, id, side)))
                .unwrap();
            writer
                .write_order_response(
                    &OrderEvent::Accepted {
                        timestamp: timestamp + 10,
                        internal_order_id: InternalOrderId::from(id),
                        venue_order_id: VenueOrderId::from("venue"),
                        transaction_hash: None,
                    },
                    None,
                    42,
                )
                .unwrap();
        }

        let [actions, responses, _] = writer.into_strings();
        let ids = |csv: &str| {
            csv.lines()
                .skip(1)
                .map(|line| {
                    line.split(',')
                        .nth(if csv == actions { 17 } else { 12 })
                        .unwrap()
                        .to_owned()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&actions), ["7", "5"]);
        assert_eq!(ids(&responses), ["7", "5"]);
    }

    #[test]
    fn response_csv_uses_explicit_response_bbo() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = submit_action();

        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_response(&accepted_response(
                &action,
                Some(BboRecord {
                    best_bid_price: Some(98.5),
                    best_bid_quantity: Some(9.0),
                    best_ask_price: Some(100.5),
                    best_ask_quantity: Some(19.0),
                }),
                ResponseLifecycleTimestamps::default(),
            ))
            .unwrap();

        let [_, responses, _] = writer.into_strings();
        assert!(responses.contains(
            "101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,,0xsubmit,KURU1.MONUSDC,buy,99.98,1000,1000,0,0,Midpoint:fair,100,true,,98.5,9,100.5,19"
        ));
        assert!(!responses.contains("99,10,101,20"));
    }

    #[test]
    fn csv_writes_lifecycle_timestamps() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = ActionRecord {
            lifecycle_timestamps: ActionLifecycleTimestamps {
                source_event_ts: Some(1),
                feed_receive_ts: Some(2),
                packet_publish_ts: Some(3),
                packet_receive_ts: Some(4),
                decision_ts: Some(5),
                worker_receive_ts: Some(6),
                send_start_ts: Some(7),
                send_done_ts: Some(8),
                receipt_poll_start_ts: Some(9),
            },
            market_data_trigger: Some(std::sync::Arc::new(crate::MarketDataTrigger {
                exchange: "BINANCE".to_owned(),
                instrument: InstrumentId::from("BINANCE.BTCUSDTP"),
                channel: Some("bbo".into()),
                publisher_session_id: Some("session,one".to_owned()),
                publisher_sequence: Some(0),
                source_sequence: Some(u64::MAX),
            })),
            ..submit_action()
        };
        let mut json = serde_json::to_value(&action).unwrap();
        assert_eq!(json["market_data_trigger"]["publisher_sequence"], 0);
        assert_eq!(json["market_data_trigger"]["source_sequence"], u64::MAX);
        assert_eq!(
            serde_json::from_value::<ActionRecord>(json.clone()).unwrap(),
            action
        );
        json.as_object_mut().unwrap().remove("market_data_trigger");
        assert!(
            serde_json::from_value::<ActionRecord>(json)
                .unwrap()
                .market_data_trigger
                .is_none()
        );
        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_response(&accepted_response(
                &action,
                None,
                ResponseLifecycleTimestamps {
                    answer_observed_ts: Some(10),
                    venue_ts: Some(11),
                    response_apply_ts: Some(12),
                    latest_market_data_source_ts_seen: Some(13),
                    latest_market_data_receive_ts_seen: Some(14),
                },
            ))
            .unwrap();

        let [actions, responses, _] = writer.into_strings();
        assert!(actions.contains("100,1,2,3,4,5,6,7,8,9,Strategy:s"));
        assert!(actions.lines().next().unwrap().ends_with(
            "trigger_exchange,trigger_instrument,trigger_channel,trigger_publisher_session_id,trigger_publisher_sequence,trigger_source_sequence"
        ));
        assert!(
            actions
                .lines()
                .nth(1)
                .unwrap()
                .ends_with(r#",BINANCE,BINANCE.BTCUSDTP,bbo,"session,one",0,18446744073709551615"#)
        );
        assert!(responses.contains("101,10,11,12,13,14,accepted"));
    }

    /// A REST or RPC send has a start but no measured end. The empty column
    /// and JSON null read back as they were written, and the start is kept.
    #[test]
    fn a_send_without_a_done_time_round_trips() {
        let action = ActionRecord {
            lifecycle_timestamps: ActionLifecycleTimestamps {
                send_start_ts: Some(7),
                send_done_ts: None,
                ..ActionLifecycleTimestamps::default()
            },
            ..submit_action()
        };
        let line = serde_json::to_string(&PostTradeRecord::Action(action.clone())).unwrap();
        assert_eq!(
            serde_json::from_str::<PostTradeRecord>(&line).unwrap(),
            PostTradeRecord::Action(action.clone())
        );

        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        writer
            .write_record(PostTradeRecord::Action(action))
            .unwrap();
        let [actions, ..] = writer.into_strings();
        let mut lines = actions.lines();
        let header: Vec<_> = lines.next().unwrap().split(',').collect();
        let row: Vec<_> = lines.next().unwrap().split(',').collect();
        assert_eq!(header.len(), row.len());
        let column = |name| row[header.iter().position(|column| *column == name).unwrap()];
        assert_eq!(column("send_start_ts"), "7");
        assert_eq!(column("send_done_ts"), "");
    }

    impl CsvPostTradeWriter<Vec<u8>, Vec<u8>> {
        pub(crate) fn create_in_memory() -> io::Result<Self> {
            let actions_csv = CsvFile::with_header(Vec::new(), ACTIONS_CSV_HEADER)?;
            let responses_csv = CsvFile::with_header(Vec::new(), RESPONSES_CSV_HEADER)?;
            let fills_csv = CsvFile::with_header(Vec::new(), RESPONSES_CSV_HEADER)?;
            Ok(Self {
                actions_csv,
                responses_csv,
                fills_csv,
                context: PostTradeCsvContext::default(),
            })
        }

        /// The actions, responses, and fills files.
        pub(crate) fn into_strings(self) -> [String; 3] {
            [
                self.actions_csv.into_inner(),
                self.responses_csv.into_inner(),
                self.fills_csv.into_inner(),
            ]
            .map(|bytes| String::from_utf8(bytes).unwrap())
        }
    }
}
