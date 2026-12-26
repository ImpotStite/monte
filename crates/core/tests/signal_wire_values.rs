// Standalone integration test verifying `SignalOutputValue` wire decoding
// preserves full `i128` precision and adjacent `f64` values without relying
// on workspace-unified `serde_json/arbitrary_precision` or `float_roundtrip`.
use monte_core::signal_envelope::SignalOutputValue;

fn round_trip(value: SignalOutputValue) {
    let wire = serde_json::to_vec(&value).unwrap();
    let received: SignalOutputValue = serde_json::from_slice(&wire).unwrap();
    assert_eq!(received, value);
}

#[test]
fn integer_above_u64_keeps_every_digit() {
    round_trip(SignalOutputValue::Integer(i128::from(u64::MAX) + 2));
}

#[test]
fn integer_below_i64_keeps_every_digit() {
    round_trip(SignalOutputValue::Integer(i128::from(i64::MIN) - 1));
}

#[test]
fn adjacent_float_values_remain_distinct() {
    round_trip(SignalOutputValue::Number(101.0_f64.next_up()));
}
