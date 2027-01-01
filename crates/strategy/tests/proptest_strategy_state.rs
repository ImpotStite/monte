//! Property tests for `StrategyState` risk, drawdown, and mode invariants:
//! - `Stopped` is absorbing across arbitrary mark/trading-hours/resume events.
//! - Non-finite (`NaN`/`±Inf`) PnL marks never corrupt `high_water_mark` and
//!   immediately pause active modes.
//! - `high_water_mark` is monotonically non-decreasing once initialized, and
//!   `drawdown >= 0.0` whenever finite.

use monte_actors::StrategyMode;
use monte_strategy::{DrawdownParams, StrategyState};
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum MarkInput {
    Finite {
        fv: f64,
        pos_val: f64,
        start_val: f64,
        dt_ns: u64,
    },
    NonFinite {
        which: u8,
        kind: u8,
        dt_ns: u64,
    },
    InvalidMarks,
}

fn non_finite(kind: u8) -> f64 {
    match kind % 3 {
        0 => f64::NAN,
        1 => f64::INFINITY,
        _ => f64::NEG_INFINITY,
    }
}

fn mark_input_strategy() -> impl Strategy<Value = MarkInput> {
    prop_oneof![
        6 => (-10_000.0f64..10_000.0, -5_000.0f64..5_000.0, -5_000.0f64..5_000.0, 1u64..10_000_000_000)
            .prop_map(|(fv, pos_val, start_val, dt_ns)| MarkInput::Finite { fv, pos_val, start_val, dt_ns }),
        2 => (0u8..3, 0u8..3, 1u64..10_000_000_000)
            .prop_map(|(which, kind, dt_ns)| MarkInput::NonFinite { which, kind, dt_ns }),
        1 => Just(MarkInput::InvalidMarks),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn stopped_is_absorbing_and_nan_never_poisons_drawdown(
        drawdown_reduce in 50.0f64..500.0,
        drawdown_shutdown in 500.0f64..2000.0,
        resume_delay_ns in 0u64..5_000_000_000,
        ops in prop::collection::vec(mark_input_strategy(), 1..=60),
    ) {
        let mut state = StrategyState::waiting_for_initial_fair_value(DrawdownParams {
            drawdown_reduce,
            drawdown_shutdown,
            pnl_mark_resume_delay_ns: resume_delay_ns,
        });
        let mut ts: u64 = 1_000_000_000;
        let mut was_stopped = false;
        let mut prev_hwm: Option<f64> = None;

        for op in ops {
            match op {
                MarkInput::Finite { fv, pos_val, start_val, dt_ns } => {
                    ts = ts.saturating_add(dt_ns);
                    if let Some(metrics) = state.mark_to_position_value_at(fv, pos_val, start_val, ts) {
                        prop_assert!(metrics.pnl.is_finite());
                        prop_assert!(metrics.high_water_mark.is_finite());
                        prop_assert!(metrics.drawdown.is_finite());
                        prop_assert!(metrics.drawdown >= 0.0, "negative drawdown: {}", metrics.drawdown);
                        if let Some(prev) = prev_hwm {
                            prop_assert!(
                                metrics.high_water_mark >= prev,
                                "high_water_mark decreased: {} -> {}",
                                prev,
                                metrics.high_water_mark
                            );
                        }
                        prev_hwm = Some(metrics.high_water_mark);
                    }
                }
                MarkInput::NonFinite { which, kind, dt_ns } => {
                    ts = ts.saturating_add(dt_ns);
                    let bad = non_finite(kind);
                    let (fv, pos_val, start_val) = match which % 3 {
                        0 => (bad, 100.0, 100.0),
                        1 => (100.0, bad, 100.0),
                        _ => (100.0, 100.0, bad),
                    };
                    let mode_before = state.mode;
                    let metrics = state.mark_to_position_value_at(fv, pos_val, start_val, ts);
                    prop_assert!(metrics.is_none(), "non-finite mark must return None");
                    // Active modes must pause; Stopped must stay Stopped.
                    match mode_before {
                        StrategyMode::Normal => prop_assert_eq!(state.mode, StrategyMode::NormalPaused),
                        StrategyMode::ReducePosition => prop_assert_eq!(state.mode, StrategyMode::ReducePositionPaused),
                        StrategyMode::Stopped => prop_assert_eq!(state.mode, StrategyMode::Stopped),
                        _ => {}
                    }
                }
                MarkInput::InvalidMarks => {
                    state.mark_invalid_pnl_marks();
                }
            }

            if was_stopped {
                prop_assert_eq!(
                    state.mode,
                    StrategyMode::Stopped,
                    "Stopped mode must be absorbing without explicit operator reset"
                );
            }
            if state.mode == StrategyMode::Stopped {
                was_stopped = true;
            }
        }
    }
}
