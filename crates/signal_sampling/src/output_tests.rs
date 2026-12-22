use super::*;
use monte_config::SignalSamplingConfig;
use monte_engine::{ClockTick, EventLoopHandler, MarketDataEngine};
use monte_signals::SignalRegistry;
use serde_json::json;

const SECOND: u64 = 1_000_000_000;

fn sampling(lookaheads: serde_json::Value) -> (SignalSamplingProcess, MarketDataEngine) {
    let config = SignalSamplingConfig::from_json(
        &json!({
            "signals": [{"id": "Constant:x", "type": "Constant", "value": 42}],
            "output_signals": ["Constant:x"],
            "samplers": [{"id": "ClockSampler:s", "type": "ClockSampler", "interval_ms": 1000}],
            "lookaheads": lookaheads,
            "feeds": []
        })
        .to_string(),
    )
    .unwrap();
    let engine = MarketDataEngine::from_signal_configs(
        &config.signals,
        vec![],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    (
        SignalSamplingProcess::new(&config, 0, 10 * SECOND).unwrap(),
        engine,
    )
}

#[test]
fn clock_callbacks_write_and_release_rows_during_sampling() {
    let (mut sampling, mut engine) = sampling(json!([]));
    let mut output = Vec::new();
    for second in 1..10 {
        SampleTableCsvHandler {
            market_data: &mut engine,
            signal_sampling: &mut sampling,
            writer: Some(&mut output),
        }
        .on_clock_tick(ClockTick {
            timestamp_ns: second * SECOND,
            time_clock_intervals_ns: Vec::new(),
            timer_tokens: vec![0],
        })
        .unwrap();
        assert!(sampling.rows.is_empty());
        assert_eq!(
            output.iter().filter(|byte| **byte == b'\n').count(),
            second as usize + 1
        );
    }
    sampling.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(output.iter().filter(|byte| **byte == b'\n').count(), 10);
}

#[test]
fn queued_rows_keep_the_sampler_flags_from_sample_time() {
    let (mut sampling, engine) = sampling(json!([]));
    sampling.sampler_fired_buf[0] = true;
    sampling.append_row(SECOND, &engine);
    sampling.sampler_fired_buf[0] = false;
    sampling.append_row(2 * SECOND, &engine);

    let csv = sampling.to_csv();
    assert_eq!(
        csv.lines().skip(1).collect::<Vec<_>>(),
        ["1000000000,1,42", "2000000000,0,42"]
    );
}

#[test]
fn time_lookaheads_survive_draining_and_out_of_range_cells_do_not_block() {
    let (mut sampling, engine) = sampling(json!([
        {"id": "TimeLookahead:one", "type": "TimeLookahead", "signal": "Constant:x", "seconds": 1}
    ]));
    let mut output = Vec::new();
    for second in 1..10 {
        sampling.sampler_fired_buf[0] = true;
        sampling.append_row(second * SECOND, &engine);
        sampling.fulfill_time_lookaheads_at(second * SECOND, &engine);
        sampling.write_ready_csv(&mut output, false).unwrap();
        assert_eq!(sampling.rows.len(), if second == 9 { 0 } else { 1 });
    }
    let csv = String::from_utf8(output).unwrap();
    assert_eq!(csv.lines().count(), 10);
    for line in csv.lines().skip(1).take(8) {
        assert!(line.ends_with(",42,42"), "{line}");
    }
    assert!(csv.lines().last().unwrap().ends_with(",42,"));
}

#[test]
fn unresolved_event_lookaheads_remain_blank_at_end() {
    let (mut sampling, engine) = sampling(json!([
        {"id": "TradeCountLookahead:one", "type": "TradeCountLookahead", "signal": "Constant:x",
         "instrument": "KURU1.MONUSDC", "length": 1}
    ]));
    let mut output = Vec::new();
    for second in 1..4 {
        sampling.sampler_fired_buf[0] = true;
        sampling.append_row(second * SECOND, &engine);
        sampling.write_ready_csv(&mut output, false).unwrap();
    }
    assert_eq!(sampling.rows.len(), 3);
    assert_eq!(output.iter().filter(|byte| **byte == b'\n').count(), 1);
    let expected = sampling.to_csv();
    sampling.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), expected);
    assert!(sampling.rows.is_empty());
}

#[test]
fn failed_write_propagates_without_releasing_the_row() {
    let (mut sampling, engine) = sampling(json!([]));
    sampling.write_ready_csv(&mut Vec::new(), false).unwrap();
    sampling.sampler_fired_buf[0] = true;
    sampling.append_row(SECOND, &engine);
    let mut full_writer = &mut [0_u8; 0][..];
    let error = sampling
        .write_ready_csv(&mut full_writer, false)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    assert_eq!(sampling.rows.len(), 1);
    assert_eq!(sampling.first_row_index, 0);
}

#[test]
fn clock_callback_propagates_output_errors() {
    let (mut sampling, mut engine) = sampling(json!([]));
    let mut full_writer = &mut [0_u8; 0][..];
    let error = SampleTableCsvHandler {
        market_data: &mut engine,
        signal_sampling: &mut sampling,
        writer: Some(&mut full_writer),
    }
    .on_clock_tick(ClockTick {
        timestamp_ns: SECOND,
        time_clock_intervals_ns: Vec::new(),
        timer_tokens: vec![0],
    })
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::WriteZero
    );
    assert_eq!(sampling.rows.len(), 1);
}

#[test]
fn empty_sampling_writes_exactly_one_header() {
    let (mut sampling, _) = sampling(json!([]));
    let expected = sampling.to_csv();
    let mut output = Vec::new();
    sampling.write_ready_csv(&mut output, false).unwrap();
    sampling.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), expected);
    assert_eq!(expected.lines().count(), 1);
}

#[test]
fn csv_header_escapes_special_characters() {
    let (mut sampling, _) = sampling(json!([]));
    sampling.columns = vec![
        "timestamp".to_owned(),
        "col,with,comma".to_owned(),
        "col\"quote\"".to_owned(),
        "col\ninjected".to_owned(),
    ];
    let mut output = Vec::new();
    sampling.write_csv_header_to(&mut output).unwrap();
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "timestamp,\"col,with,comma\",\"col\"\"quote\"\"\",\"col\ninjected\"\n"
    );
}

#[test]
fn lookahead_cells_write_in_column_order_across_empty_and_quoted_cells() {
    let row = SampleRow {
        csv_buffer: "100,1,42\"a,b\"300".into(),
        prefix_len: 8,
        lookahead_values: vec![13..16, 0..0, 8..13],
        pending_lookaheads: 0,
    };
    let mut line = Vec::new();
    row.write_csv_line_to(&mut line).unwrap();
    assert_eq!(line, b"100,1,42,300,,\"a,b\"\n");
}

#[test]
fn recycled_rows_clear_fulfilled_cells_before_an_unresolved_lookahead() {
    let (mut sampling, engine) = sampling(json!([
        {"id": "TimeLookahead:one", "type": "TimeLookahead", "signal": "Constant:x", "seconds": 1}
    ]));
    let mut output = Vec::new();
    sampling.append_row(SECOND, &engine);
    sampling.fulfill_time_lookaheads_at(2 * SECOND, &engine);
    sampling.write_ready_csv(&mut output, false).unwrap();
    assert_eq!(sampling.spare_rows.len(), 1);
    sampling.append_row(3 * SECOND, &engine);
    assert!(sampling.spare_rows.is_empty());
    sampling.write_ready_csv(&mut output, true).unwrap();
    let csv = String::from_utf8(output).unwrap();
    assert_eq!(
        csv.lines().skip(1).collect::<Vec<_>>(),
        ["1000000000,0,42,42", "3000000000,0,42,"]
    );
}
