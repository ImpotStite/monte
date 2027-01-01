//! The CSVs a strategy simulation writes: actions, responses, and fills, each
//! only when the run asks for it.

use crate::ActionRecord;
use crate::csv::{
    ACTIONS_CSV_HEADER, PostTradeCsvContext, PostTradeResponseRecord, RESPONSES_CSV_HEADER,
    write_action_csv_row, write_response_csv_row,
};
use crate::csv_writer::CsvFile;
use std::{
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

/// A batch keeps up to three files open per case, so 1 MiB each, as live
/// trading uses, would hold hundreds of megabytes.
const BUFFER_CAPACITY: usize = 64 * 1024;

/// Writes a simulation's actions, responses, and fills to whichever of the
/// three files it was given.
///
/// Fills go to the fills file, never the responses file: the responses file
/// holds every other response (accepts, rejects, cancel responses,
/// expirations, fill reversals). Both files have the same columns, so a reader of one reads
/// the other. Rows refer to each other through display order ids, which
/// every action and response advances whether or not its file is written, so
/// a row reads the same whichever files a run asks for.
pub struct SimulationCsvWriter<W> {
    actions_csv: Option<CsvFile<W>>,
    responses_csv: Option<CsvFile<W>>,
    fills_csv: Option<CsvFile<W>>,
    context: PostTradeCsvContext,
}

impl SimulationCsvWriter<BufWriter<File>> {
    /// Creates each file it is given a path for, buffered: rows reach disk on
    /// `flush` or when a buffer fills.
    pub fn create(
        actions_path: Option<&Path>,
        responses_path: Option<&Path>,
        fills_path: Option<&Path>,
    ) -> io::Result<Self> {
        let create = |path: Option<&Path>, header| {
            path.map(|path| CsvFile::create_with_capacity(path, header, BUFFER_CAPACITY))
                .transpose()
        };
        Ok(Self {
            actions_csv: create(actions_path, ACTIONS_CSV_HEADER)?,
            responses_csv: create(responses_path, RESPONSES_CSV_HEADER)?,
            fills_csv: create(fills_path, RESPONSES_CSV_HEADER)?,
            context: PostTradeCsvContext::default(),
        })
    }
}

impl<W: Write> SimulationCsvWriter<W> {
    pub fn write_action(&mut self, record: &ActionRecord) -> io::Result<()> {
        self.context.record_action(record);
        if let Some(csv) = self.actions_csv.as_mut() {
            csv.write_row(|row| write_action_csv_row(row, record, &self.context))?;
        }
        Ok(())
    }

    pub fn write_response(&mut self, record: &PostTradeResponseRecord) -> io::Result<()> {
        let csv = record.route(self.responses_csv.as_mut(), self.fills_csv.as_mut());
        if let Some(csv) = csv {
            csv.write_row(|row| write_response_csv_row(row, record, &self.context))?;
        }
        self.context.finish_response(record);
        Ok(())
    }

    pub fn flush(&mut self) -> io::Result<()> {
        for csv in [
            self.actions_csv.as_mut(),
            self.responses_csv.as_mut(),
            self.fills_csv.as_mut(),
        ]
        .into_iter()
        .flatten()
        {
            csv.flush()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ActionTriggerType, ActionType, BboRecord, CsvPostTradeWriter, FillRecord,
        RecordStrategyMode,
    };
    use monte_core::{
        ActionLifecycleTimestamps, ActorId, InstrumentId, InternalOrderId, OrderType,
        ResponseLifecycleTimestamps, Side, SignalId, StrategyId, TimeInForce,
    };
    use monte_execution::FillLiquidity;

    const ORDER_ID: &str = "Strategy:s|Quoter:q|buy|1";

    impl SimulationCsvWriter<Vec<u8>> {
        fn in_memory(actions: bool, responses: bool, fills: bool) -> Self {
            let csv = |wanted: bool, header| {
                wanted.then(|| CsvFile::with_header(Vec::new(), header).unwrap())
            };
            Self {
                actions_csv: csv(actions, ACTIONS_CSV_HEADER),
                responses_csv: csv(responses, RESPONSES_CSV_HEADER),
                fills_csv: csv(fills, RESPONSES_CSV_HEADER),
                context: PostTradeCsvContext::default(),
            }
        }

        fn into_strings(self) -> [Option<String>; 3] {
            [self.actions_csv, self.responses_csv, self.fills_csv]
                .map(|csv| csv.map(|csv| String::from_utf8(csv.into_inner()).unwrap()))
        }
    }

    fn no_bbo() -> BboRecord {
        BboRecord {
            best_bid_price: None,
            best_bid_quantity: None,
            best_ask_price: None,
            best_ask_quantity: None,
        }
    }

    fn action() -> ActionRecord {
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
            internal_order_id: Some(InternalOrderId::from(ORDER_ID)),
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
            bbo: no_bbo(),
            top_level_signals: Vec::new(),
        }
    }

    fn accepted() -> PostTradeResponseRecord {
        PostTradeResponseRecord::Accepted {
            timestamp: 101,
            prod_strategy_id: 42,
            internal_order_id: ORDER_ID.to_owned(),
            venue_order_id: "venue-1".to_owned(),
            transaction_hash: None,
            bbo: None,
            timing: ResponseLifecycleTimestamps::default(),
        }
    }

    fn fill() -> PostTradeResponseRecord {
        PostTradeResponseRecord::Fill(FillRecord {
            timestamp: 102,
            response_lifecycle_timestamps: ResponseLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            internal_order_id: InternalOrderId::from(ORDER_ID),
            group_members: None,
            venue_order_id: Some("venue-7".into()),
            group_venue_order_id: None,
            fill_id: "fill-1".to_owned(),
            transaction_hash: None,
            liquidity: FillLiquidity::Passive,
            while_canceling: Some(false),
            time_in_force: Some(TimeInForce::Gtc),
            post_only: Some(true),
            instrument: InstrumentId::from("KURU1.MONUSDC"),
            side: Side::Buy,
            price: 99.98,
            quantity: 1000.0,
            remaining_quantity: 0.0,
            fee_quote: 0.0,
            position_instr_after_fill: 1000.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            fill_edge_bps: Some(2.0),
            bbo: no_bbo(),
            top_level_signals: Vec::new(),
        })
    }

    #[test]
    fn group_fill_retains_venue_identity_without_an_action_join() {
        let PostTradeResponseRecord::Fill(mut record) = fill() else {
            unreachable!()
        };
        assert!(
            serde_json::to_value(&record)
                .unwrap()
                .get("group_members")
                .is_none()
        );
        record.internal_order_id = format!("{ORDER_ID}|group-88").into();
        record.group_members = Some(vec![ORDER_ID.into(), "other".into()].into_boxed_slice());
        // As in a log from before every fill had its order's venue ID.
        record.venue_order_id = None;
        record.group_venue_order_id = Some("88".into());
        let json = serde_json::to_value(&record).unwrap();
        assert_eq!(json["group_members"][0], ORDER_ID);
        assert_eq!(json["group_venue_order_id"], "88");
        let mut writer = SimulationCsvWriter::in_memory(false, false, true);
        writer
            .write_response(&PostTradeResponseRecord::Fill(record))
            .unwrap();
        let [_, _, Some(csv)] = writer.into_strings() else {
            unreachable!()
        };
        assert!(csv.contains(",fill,ambiguous_modify,"));
        assert!(csv.contains(",group-88,88,fill-1,"));
    }

    fn run(actions: bool, responses: bool, fills: bool) -> [Option<String>; 3] {
        let mut writer = SimulationCsvWriter::in_memory(actions, responses, fills);
        writer.write_action(&action()).unwrap();
        writer.write_response(&accepted()).unwrap();
        writer.write_response(&fill()).unwrap();
        writer.into_strings()
    }

    /// A second cancel of an order recorded before the venue answers the
    /// first, as when the answer and the decision come of one poll: each
    /// answer describes its own cancel, so neither row loses the order.
    #[test]
    fn each_cancel_response_answers_the_oldest_unanswered_cancel() {
        let mut writer = SimulationCsvWriter::in_memory(true, true, false);
        writer.write_action(&action()).unwrap();
        writer.write_response(&accepted()).unwrap();
        let cancel = |timestamp, trigger_type| ActionRecord {
            timestamp,
            action_type: ActionType::Cancel,
            trigger_type,
            ..action()
        };
        writer
            .write_action(&cancel(102, ActionTriggerType::MarketData))
            .unwrap();
        writer
            .write_action(&cancel(103, ActionTriggerType::Accepted))
            .unwrap();
        writer
            .write_response(&PostTradeResponseRecord::CancelRejected {
                timestamp: 104,
                prod_strategy_id: 42,
                internal_order_id: ORDER_ID.to_owned(),
                reject_reason: "too late".to_owned(),
                transaction_hash: None,
                bbo: None,
                timing: ResponseLifecycleTimestamps::default(),
            })
            .unwrap();
        writer
            .write_response(&PostTradeResponseRecord::CancelAccepted {
                timestamp: 105,
                prod_strategy_id: 42,
                internal_order_id: ORDER_ID.to_owned(),
                transaction_hash: None,
                bbo: None,
                timing: ResponseLifecycleTimestamps::default(),
            })
            .unwrap();

        let [_, responses, _] = writer.into_strings();
        let rows: Vec<String> = responses
            .unwrap()
            .lines()
            .skip(1)
            .map(str::to_owned)
            .collect();
        assert_eq!(rows.len(), 3);
        for row in &rows[1..] {
            assert!(
                row.contains("Strategy:s,42,Quoter:q,Quoter,1,")
                    && row.contains(",buy,99.98,1000,"),
                "{row}"
            );
        }
    }

    /// Fills go to the fills file and every other response to the responses
    /// file, and a file the run did not ask for is never written.
    #[test]
    fn each_row_goes_to_its_own_file_when_asked_for() {
        let [actions, responses, fills] = run(true, true, true);
        let rows = |csv: Option<String>| -> Vec<String> {
            csv.unwrap().lines().skip(1).map(str::to_owned).collect()
        };
        let fills = rows(fills);
        assert_eq!(rows(actions).len(), 1);
        let responses = rows(responses);
        assert_eq!(responses.len(), 1);
        assert!(responses[0].contains(",accepted,"), "{}", responses[0]);
        assert_eq!(fills.len(), 1);
        assert!(fills[0].contains(",fill,"), "{}", fills[0]);

        // A fills file alone holds the same row.
        let [no_actions, no_responses, only_fills] = run(false, false, true);
        assert_eq!((no_actions, no_responses), (None, None));
        assert_eq!(rows(only_fills), fills);
    }

    /// One order partly fills, then fills while its cancel is in flight, so the
    /// cancel is rejected and the last fill later reversed. Three more orders
    /// are rejected, cancelled, and expired.
    fn write_every_response(
        mut write_action: impl FnMut(&ActionRecord),
        mut write_response: impl FnMut(&PostTradeResponseRecord),
    ) {
        let id = |nonce: u64| format!("Strategy:s|Quoter:q|buy|{nonce}");
        let act = |nonce, action_type| ActionRecord {
            action_type,
            internal_order_id: Some(id(nonce).into()),
            ..action()
        };
        let filled = |fill_id: &str, quantity, remaining_quantity, liquidity, canceling| {
            let PostTradeResponseRecord::Fill(record) = fill() else {
                unreachable!()
            };
            PostTradeResponseRecord::Fill(FillRecord {
                internal_order_id: id(7).into(),
                fill_id: fill_id.to_owned(),
                quantity,
                remaining_quantity,
                liquidity,
                while_canceling: Some(canceling),
                ..record
            })
        };
        let timing = ResponseLifecycleTimestamps::default();

        write_action(&act(7, ActionType::Submit));
        write_response(&filled(
            "partial",
            400.0,
            600.0,
            FillLiquidity::Passive,
            false,
        ));
        write_action(&act(7, ActionType::Cancel));
        write_response(&filled("last", 600.0, 0.0, FillLiquidity::Aggressive, true));
        write_response(&PostTradeResponseRecord::CancelRejected {
            timestamp: 104,
            prod_strategy_id: 42,
            internal_order_id: id(7),
            reject_reason: "already filled".to_owned(),
            transaction_hash: None,
            bbo: None,
            timing,
        });
        write_response(&PostTradeResponseRecord::FillReversed {
            timestamp: 105,
            prod_strategy_id: 42,
            internal_order_id: id(7),
            fill_id: "last".to_owned(),
            side: Side::Buy,
            price: 99.98,
            quantity: 600.0,
            fee_quote: 0.0,
            bbo: None,
            timing,
        });
        write_action(&act(8, ActionType::Submit));
        write_response(&PostTradeResponseRecord::Rejected {
            timestamp: 106,
            prod_strategy_id: 42,
            internal_order_id: id(8),
            reject_reason: "would cross".to_owned(),
            transaction_hash: None,
            bbo: None,
            timing,
        });
        write_action(&act(9, ActionType::Submit));
        write_response(&PostTradeResponseRecord::Accepted {
            timestamp: 107,
            prod_strategy_id: 42,
            internal_order_id: id(9),
            venue_order_id: "venue-9".to_owned(),
            transaction_hash: None,
            bbo: None,
            timing,
        });
        write_action(&act(9, ActionType::Cancel));
        write_response(&PostTradeResponseRecord::CancelAccepted {
            timestamp: 108,
            prod_strategy_id: 42,
            internal_order_id: id(9),
            transaction_hash: None,
            bbo: None,
            timing,
        });
        write_action(&act(10, ActionType::Submit));
        write_response(&PostTradeResponseRecord::Expired {
            timestamp: 109,
            prod_strategy_id: 42,
            internal_order_id: id(10),
            transaction_hash: None,
            bbo: None,
            timing,
        });
    }

    #[test]
    fn live_and_simulation_write_the_same_rows_to_the_same_files() {
        let mut live = CsvPostTradeWriter::create_in_memory().unwrap();
        let mut simulation = SimulationCsvWriter::in_memory(true, true, true);
        {
            let writers = std::cell::RefCell::new((&mut live, &mut simulation));
            write_every_response(
                |action| {
                    let (live, simulation) = &mut *writers.borrow_mut();
                    live.write_action(action).unwrap();
                    simulation.write_action(action).unwrap();
                },
                |response| {
                    let (live, simulation) = &mut *writers.borrow_mut();
                    live.write_response(response).unwrap();
                    simulation.write_response(response).unwrap();
                },
            );
        }
        let live = live.into_strings();
        assert_eq!(live.clone().map(Some), simulation.into_strings());

        let [actions, responses, fills] = live;
        let columns = |csv: &str, names: [&str; 2]| -> Vec<(String, String)> {
            let mut lines = csv.lines().map(|line| line.split(',').collect::<Vec<_>>());
            let header = lines.next().unwrap();
            let [a, b] = names.map(|name| header.iter().position(|col| *col == name).unwrap());
            lines
                .map(|row| (row[a].to_owned(), row[b].to_owned()))
                .collect()
        };
        let pairs = |rows: &[(&str, &str)]| -> Vec<(String, String)> {
            rows.iter()
                .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                .collect()
        };
        // Order 7 has the same ID in all three files, before and after it fills.
        assert_eq!(
            columns(&actions, ["action_type", "internal_order_id"]),
            pairs(&[
                ("submit", "7"),
                ("cancel", "7"),
                ("submit", "8"),
                ("submit", "9"),
                ("cancel", "9"),
                ("submit", "10"),
            ])
        );
        assert_eq!(
            columns(&responses, ["response_type", "internal_order_id"]),
            pairs(&[
                ("cancel_rejected", "7"),
                ("fill_reversed", "7"),
                ("rejected", "8"),
                ("accepted", "9"),
                ("cancel_accepted", "9"),
                ("expired", "10"),
            ])
        );
        assert_eq!(
            columns(&fills, ["response_type", "internal_order_id"]),
            pairs(&[("fill", "7"), ("fill", "7")])
        );
        assert_eq!(
            columns(&fills, ["fill_id", "remaining_quantity"]),
            pairs(&[("partial", "600"), ("last", "0")])
        );
        assert_eq!(
            columns(&fills, ["venue_order_id", "liquidity"]),
            pairs(&[("venue-7", "passive"), ("venue-7", "aggressive")])
        );
        assert_eq!(
            columns(&fills, ["while_canceling", "post_only"]),
            pairs(&[("false", "true"), ("true", "true")])
        );
    }
}
