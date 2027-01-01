//! Recorded order latency, replayed in place of a fixed value.

use monte_core::Timestamp;
use std::{error::Error, fmt};

/// One leg of an order's trip to the venue and back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatencyLeg {
    /// A post-only submit, from the strategy sending it to the venue
    /// stamping it.
    AloSubmit,
    /// Any other submit, including an IOC.
    NonAloSubmit,
    Cancel,
    /// Any response, from the venue stamping it to the strategy receiving it.
    Response,
}

impl LatencyLeg {
    pub const ALL: [Self; 4] = [
        Self::AloSubmit,
        Self::NonAloSubmit,
        Self::Cancel,
        Self::Response,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::AloSubmit => "alo_submit",
            Self::NonAloSubmit => "non_alo_submit",
            Self::Cancel => "cancel",
            Self::Response => "response",
        }
    }
}

/// When a message departed, and how long it took to arrive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencySample {
    pub departed: Timestamp,
    pub latency_ns: Timestamp,
}

/// Recorded latency for each [`LatencyLeg`] that has samples. The simulator's
/// fixed latency times the others.
///
/// Each leg is one curve from departure to arrival that never falls, so a
/// message never overtakes an earlier one of its leg, even when latency drops
/// faster than time passes. The curve depends only on the samples, so every
/// case of a batch sees the same latency at the same time.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LatencyTrace {
    curves: [Vec<Knot>; LatencyLeg::ALL.len()],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Knot {
    departed: Timestamp,
    arrived: Timestamp,
    latency_ns: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatencyTraceError {
    leg: LatencyLeg,
    index: usize,
}

impl fmt::Display for LatencyTraceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "latency_model.{} must be sorted by time; sample {} is earlier than the one before it",
            self.leg.name(),
            self.index
        )
    }
}

impl Error for LatencyTraceError {}

impl LatencyTrace {
    /// Replace the samples of `leg`, given in departure order. No samples
    /// leaves the leg on the fixed latency.
    pub fn with_leg(
        mut self,
        leg: LatencyLeg,
        samples: impl IntoIterator<Item = LatencySample>,
    ) -> Result<Self, LatencyTraceError> {
        let mut curve: Vec<Knot> = Vec::new();
        for (index, sample) in samples.into_iter().enumerate() {
            let mut arrived = sample.departed.saturating_add(sample.latency_ns);
            if let Some(last) = curve.last_mut() {
                if sample.departed < last.departed {
                    return Err(LatencyTraceError { leg, index });
                }
                arrived = arrived.max(last.arrived);
                if sample.departed == last.departed {
                    last.arrived = arrived;
                    last.latency_ns = last.latency_ns.max(sample.latency_ns);
                    continue;
                }
            }
            curve.push(Knot {
                departed: sample.departed,
                arrived,
                latency_ns: sample.latency_ns,
            });
        }
        self.curves[leg as usize] = curve;
        Ok(self)
    }

    /// The first and last sample times of `leg`, or `None` without samples.
    pub fn span(&self, leg: LatencyLeg) -> Option<(Timestamp, Timestamp)> {
        let curve = &self.curves[leg as usize];
        Some((curve.first()?.departed, curve.last()?.departed))
    }

    /// Whether `leg` has a sample from `start` through `end`.
    pub fn covers(&self, leg: LatencyLeg, start: Timestamp, end: Timestamp) -> bool {
        let curve = &self.curves[leg as usize];
        let first = curve.partition_point(|knot| knot.departed < start);
        curve.get(first).is_some_and(|knot| knot.departed <= end)
    }

    /// When a message of `leg` departing at `departed` arrives, or `None`
    /// without samples. Between samples the recorded latency is interpolated.
    /// Outside them the nearest sample's latency holds. Either way the message
    /// waits for any earlier one of its leg.
    pub(crate) fn arrival(&self, leg: LatencyLeg, departed: Timestamp) -> Option<Timestamp> {
        let curve = &self.curves[leg as usize];
        let next = curve.partition_point(|knot| knot.departed <= departed);
        if next == 0 {
            return curve
                .first()
                .map(|first| departed.saturating_add(first.latency_ns));
        }
        let before = curve[next - 1];
        let Some(after) = curve.get(next) else {
            return Some(
                departed
                    .saturating_add(before.latency_ns)
                    .max(before.arrived),
            );
        };
        // `before` is the last knot at or before `departed`, so the gap to
        // the next one is never zero. The product can exceed 64 bits.
        let elapsed = u128::from(departed - before.departed);
        let gap = u128::from(after.departed - before.departed);
        let from = u128::from(before.departed.saturating_add(before.latency_ns));
        let to = u128::from(after.departed.saturating_add(after.latency_ns));
        let raw = (from * (gap - elapsed) + to * elapsed) / gap;
        Some((raw as Timestamp).max(before.arrived))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace(leg: LatencyLeg, samples: &[(Timestamp, Timestamp)]) -> LatencyTrace {
        LatencyTrace::default()
            .with_leg(
                leg,
                samples.iter().map(|&(departed, latency_ns)| LatencySample {
                    departed,
                    latency_ns,
                }),
            )
            .unwrap()
    }

    #[test]
    fn interpolates_between_samples_and_holds_the_nearest_outside_them() {
        let trace = trace(LatencyLeg::Cancel, &[(100, 10), (200, 30)]);
        let latency = |at| trace.arrival(LatencyLeg::Cancel, at).unwrap() - at;
        assert_eq!(
            [0, 100, 150, 175, 200, 1_000].map(latency),
            [10, 10, 20, 25, 30, 30]
        );
        assert_eq!(trace.arrival(LatencyLeg::AloSubmit, 150), None);
    }

    #[test]
    fn a_message_never_overtakes_an_earlier_one_when_latency_drops() {
        // Sent 10 ns after a 100 ns spike, at a recorded 5 ns.
        let trace = trace(
            LatencyLeg::Response,
            &[(0, 5), (50, 100), (60, 5), (300, 5)],
        );
        let arrival = |at| trace.arrival(LatencyLeg::Response, at).unwrap();
        assert_eq!((arrival(50), arrival(60)), (150, 150));
        assert!((0..400).all(|at| arrival(at) <= arrival(at + 1) && arrival(at) >= at));
        assert_eq!(arrival(300), 305);
    }

    #[test]
    fn a_gap_after_a_spike_recovers_once_the_spike_arrives() {
        let trace = trace(LatencyLeg::Cancel, &[(0, 5), (50, 100), (60, 5), (300, 5)]);
        let latency = |at| trace.arrival(LatencyLeg::Cancel, at).unwrap() - at;
        // The spike's message arrives at 150, and later ones wait for it.
        assert_eq!([60, 100, 145].map(latency), [90, 50, 5]);
        assert_eq!([146, 160, 200, 250, 300].map(latency), [5; 5]);
    }

    #[test]
    fn tail_recovers_to_last_sample_latency_after_a_clamped_spike() {
        let trace = trace(LatencyLeg::Response, &[(50, 100), (60, 5)]);
        let arrival = |at| trace.arrival(LatencyLeg::Response, at).unwrap();
        assert_eq!(arrival(50), 150);
        assert_eq!(arrival(60), 150);
        assert_eq!(arrival(100), 150);
        assert_eq!(arrival(150), 155);
        assert_eq!(arrival(1_000), 1_005);
        assert!((0..400).all(|at| arrival(at) <= arrival(at + 1) && arrival(at) >= at));
    }

    #[test]
    fn samples_sent_together_take_the_latest_arrival() {
        let trace = trace(LatencyLeg::AloSubmit, &[(10, 7), (10, 3), (20, 7)]);
        assert_eq!(trace.arrival(LatencyLeg::AloSubmit, 10), Some(17));
        assert_eq!(trace.arrival(LatencyLeg::AloSubmit, 15), Some(22));
    }

    #[test]
    fn wide_gaps_do_not_overflow() {
        let end = Timestamp::MAX / 2;
        let trace = trace(LatencyLeg::Cancel, &[(0, 0), (end, end)]);
        assert_eq!(
            trace.arrival(LatencyLeg::Cancel, end / 2),
            Some(end / 2 * 2)
        );
    }

    #[test]
    fn rejects_unsorted_samples_and_reports_coverage() {
        let unsorted = [(20, 1), (10, 1)].map(|(departed, latency_ns)| LatencySample {
            departed,
            latency_ns,
        });
        let error = LatencyTrace::default()
            .with_leg(LatencyLeg::Cancel, unsorted)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("latency_model.cancel must be sorted by time; sample 1")
        );

        let trace = trace(LatencyLeg::Cancel, &[(10, 1), (50, 1)]);
        assert_eq!(trace.span(LatencyLeg::Cancel), Some((10, 50)));
        assert_eq!(trace.span(LatencyLeg::Response), None);
        assert!(trace.covers(LatencyLeg::Cancel, 50, 90));
        assert!(!trace.covers(LatencyLeg::Cancel, 11, 49));
        assert!(!trace.covers(LatencyLeg::Cancel, 51, 90));
    }
}
