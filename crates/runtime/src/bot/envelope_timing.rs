//! How long the live loop spends on each envelope, from the moment it is read
//! off NATS through the parse, the strategy cycles it sets off, and the venue
//! work that follows them. Every
//! envelope is timed, not only those that produce actions, so the status line
//! shows the time a backlog builds from, not only `decision_ts` on action
//! records.
//!
//! Durations go into a log-scale histogram of eight buckets per doubling, so a
//! reported quantile is the upper edge of its bucket, at most 12.5% above the
//! true value, and never above the window's exact maximum. Each status line
//! reports the window since the previous one and starts a new window.
//!
//! An envelope's own time stops when its venue work is done. What the loop
//! does next before it reads again -- printing status, control commands,
//! venue events and the strategy cycles their fills set off, clock events --
//! also keeps the next message waiting, so [`BusyStretch`] times every
//! stretch between reads, whatever began it.

use monte_core::InstrumentId;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// Buckets per doubling of the duration, as a power of two.
const SUB_BUCKET_BITS: u32 = 3;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;
/// Enough doublings for any `u64` nanosecond count.
const BUCKETS: usize = 64 * SUB_BUCKETS;
const SLOW_NS: u64 = 1_000_000;
const VERY_SLOW_NS: u64 = 10_000_000;

pub(super) struct EnvelopeTimings {
    counts: Box<[u32; BUCKETS]>,
    count: u64,
    max_ns: u64,
    max_instrument: Option<String>,
    over_1ms: u64,
    over_10ms: u64,
}

impl Default for EnvelopeTimings {
    fn default() -> Self {
        Self {
            counts: Box::new([0; BUCKETS]),
            count: 0,
            max_ns: 0,
            max_instrument: None,
            over_1ms: 0,
            over_10ms: 0,
        }
    }
}

impl EnvelopeTimings {
    /// Count one envelope for `instrument` that took `elapsed`.
    pub(super) fn record(&mut self, elapsed: Duration, instrument: &str) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let bucket = &mut self.counts[bucket_index(ns)];
        *bucket = bucket.saturating_add(1);
        self.count += 1;
        if ns >= SLOW_NS {
            self.over_1ms += 1;
        }
        if ns >= VERY_SLOW_NS {
            self.over_10ms += 1;
        }
        if ns > self.max_ns || self.max_instrument.is_none() {
            self.max_ns = ns;
            self.max_instrument = Some(instrument.to_owned());
        }
    }

    /// Count one envelope's delivery: from the recorder's publish at
    /// `published_ns` to the loop reading it at `received_ns`. That is the
    /// NATS or shared-memory hop plus however long the loop took to wake or to finish the
    /// envelope before. Wall clocks, so it holds only on the recorder's host.
    pub(super) fn record_delivery(&mut self, published_ns: Option<u64>, received_ns: u64) {
        if let Some(published_ns) = published_ns {
            let elapsed = Duration::from_nanos(received_ns.saturating_sub(published_ns));
            self.record(elapsed, "");
        }
    }

    /// The window's delivery fields for the status line, then start a new
    /// window. `path` starts each field's name.
    pub(super) fn take_delivery_fields(&mut self, path: &str) -> String {
        let fields = if self.count == 0 {
            format!("{path}_timed=0")
        } else {
            format!(
                "{path}_timed={} {path}_p50_us={} {path}_p90_us={} {path}_p99_us={} {path}_max_us={}",
                self.count,
                micros(self.quantile_ns(0.50)),
                micros(self.quantile_ns(0.90)),
                micros(self.quantile_ns(0.99)),
                micros(self.max_ns),
            )
        };
        *self = Self::default();
        fields
    }

    /// The window's fields for the status line, then start a new window.
    pub(super) fn take_status_fields(&mut self) -> String {
        let mut fields = format!("envelopes_timed={}", self.count);
        if self.count > 0 {
            let _ = write!(
                fields,
                " envelope_p50_us={} envelope_p90_us={} envelope_p99_us={} envelope_max_us={} envelope_max_instrument={} envelopes_over_1ms={} envelopes_over_10ms={}",
                micros(self.quantile_ns(0.50)),
                micros(self.quantile_ns(0.90)),
                micros(self.quantile_ns(0.99)),
                micros(self.max_ns),
                self.max_instrument.as_deref().unwrap_or(""),
                self.over_1ms,
                self.over_10ms,
            );
        }
        *self = Self::default();
        fields
    }

    /// The window's busy fields for the status line, then start a new window.
    pub(super) fn take_busy_fields(&mut self) -> String {
        let mut fields = format!("busy_timed={}", self.count);
        if self.count > 0 {
            let _ = write!(
                fields,
                " busy_p50_us={} busy_p90_us={} busy_p99_us={} busy_max_us={} busy_max_cause={} busy_over_1ms={} busy_over_10ms={}",
                micros(self.quantile_ns(0.50)),
                micros(self.quantile_ns(0.90)),
                micros(self.quantile_ns(0.99)),
                micros(self.max_ns),
                self.max_instrument.as_deref().unwrap_or(""),
                self.over_1ms,
                self.over_10ms,
            );
        }
        *self = Self::default();
        fields
    }

    /// The upper edge of the bucket holding quantile `q`, capped at the
    /// window's maximum.
    fn quantile_ns(&self, q: f64) -> u64 {
        // The rank of the quantile, 1-based: the smallest count that covers
        // at least `q` of the window.
        let rank = ((q * self.count as f64).ceil() as u64).clamp(1, self.count);
        let mut seen = 0u64;
        for (index, &count) in self.counts.iter().enumerate() {
            seen += u64::from(count);
            if seen >= rank {
                return bucket_upper_ns(index).min(self.max_ns);
            }
        }
        self.max_ns
    }
}

/// Durations below `SUB_BUCKETS` ns each get their own bucket; above, each
/// doubling splits into `SUB_BUCKETS` equal buckets.
fn bucket_index(ns: u64) -> usize {
    if ns < SUB_BUCKETS as u64 {
        return ns as usize;
    }
    let octave = 63 - ns.leading_zeros();
    let shift = octave - SUB_BUCKET_BITS;
    let sub = (ns >> shift) as usize & (SUB_BUCKETS - 1);
    (octave - SUB_BUCKET_BITS + 1) as usize * SUB_BUCKETS + sub
}

/// The largest duration `bucket_index` puts in bucket `index`.
fn bucket_upper_ns(index: usize) -> u64 {
    if index < SUB_BUCKETS {
        return index as u64;
    }
    let shift = (index / SUB_BUCKETS - 1) as u32;
    let sub = (index % SUB_BUCKETS) as u64;
    let lower = (SUB_BUCKETS as u64 + sub) << shift;
    lower.saturating_add((1u64 << shift) - 1)
}

/// What began a stretch of the loop between reads.
pub(super) enum BusyCause {
    /// An envelope for this instrument.
    Envelope(InstrumentId),
    Heartbeat,
    BadEnvelope,
    /// The read timed out with no message, to run whatever had come due.
    Timeout,
    /// The wait ended for a venue thread's news, with no message.
    Venue,
    /// A direct connection came, went, or lost messages.
    DirectConnection,
}

/// One stretch of the live loop between reads: from a read returning,
/// with a message or on a timeout, until the loop starts the next read.
/// Nothing is read meanwhile, so a message that arrives waits all of it.
#[derive(Default)]
pub(super) struct BusyStretch {
    open: Option<(Instant, BusyCause, bool)>,
}

impl BusyStretch {
    /// A read returned at `at`. Any stretch still open ends there.
    pub(super) fn begin(&mut self, at: Instant, cause: BusyCause, timings: &mut EnvelopeTimings) {
        self.finish_at(at, timings);
        self.open = Some((at, cause, false));
    }

    /// Name what began the open stretch, once the message is parsed.
    pub(super) fn set_cause(&mut self, cause: BusyCause) {
        if let Some((_, open_cause, _)) = &mut self.open {
            *open_cause = cause;
        }
    }

    /// A clock event ran in the open stretch.
    pub(super) fn ran_clock_event(&mut self) {
        if let Some((_, _, clock)) = &mut self.open {
            *clock = true;
        }
    }

    /// The loop is about to read: close the open stretch, if any.
    pub(super) fn finish(&mut self, timings: &mut EnvelopeTimings) {
        self.finish_at(Instant::now(), timings);
    }

    fn finish_at(&mut self, at: Instant, timings: &mut EnvelopeTimings) {
        let Some((started, cause, clock)) = self.open.take() else {
            return;
        };
        let elapsed = at.saturating_duration_since(started);
        let cause = match &cause {
            BusyCause::Envelope(instrument) => instrument.as_str(),
            BusyCause::Heartbeat => "heartbeat",
            BusyCause::BadEnvelope => "bad_envelope",
            BusyCause::Timeout => "timeout",
            BusyCause::Venue => "venue",
            BusyCause::DirectConnection => "direct_connection",
        };
        if clock {
            timings.record(elapsed, &format!("{cause}+clock"));
        } else {
            timings.record(elapsed, cause);
        }
    }
}

fn micros(ns: u64) -> u64 {
    ns.div_ceil(1_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_duration_falls_in_a_bucket_whose_edges_hold_it() {
        for ns in (0..10_000u64).chain([12_345, 999_999, 1_000_000, 47_000_000, u64::MAX]) {
            let index = bucket_index(ns);
            assert!(ns <= bucket_upper_ns(index), "{ns} above its bucket");
            if index > 0 {
                assert!(ns > bucket_upper_ns(index - 1), "{ns} below its bucket");
            }
        }
    }

    #[test]
    fn quantiles_are_within_an_eighth_of_the_true_value() {
        let mut timings = EnvelopeTimings::default();
        // 1..=1000 µs, one envelope each.
        for us in 1..=1_000u64 {
            timings.record(Duration::from_micros(us), "COINBASE.BTCUSD");
        }
        for (q, exact_us) in [(0.50, 500.0), (0.90, 900.0), (0.99, 990.0)] {
            let reported_us = timings.quantile_ns(q) as f64 / 1_000.0;
            assert!(
                reported_us >= exact_us && reported_us <= exact_us * 1.125,
                "q={q}: {reported_us} for {exact_us}"
            );
        }
    }

    #[test]
    fn status_fields_name_the_slowest_envelope_and_start_a_new_window() {
        let mut timings = EnvelopeTimings::default();
        timings.record(Duration::from_micros(40), "OKX.BTCUSDTP");
        timings.record(Duration::from_millis(21), "BINANCE.BTCUSDTP");
        timings.record(Duration::from_micros(1_500), "OKX.BTCUSDT");

        let fields = timings.take_status_fields();
        assert!(fields.starts_with("envelopes_timed=3 "), "{fields}");
        // The middle envelope's bucket edge, a little above its 1.5 ms.
        let p50_us = micros(bucket_upper_ns(bucket_index(1_500_000)));
        assert!(
            fields.contains(&format!("envelope_p50_us={p50_us} ")),
            "{fields}"
        );
        assert!(fields.contains("envelope_max_us=21000 "), "{fields}");
        assert!(
            fields.contains("envelope_max_instrument=BINANCE.BTCUSDTP "),
            "{fields}"
        );
        assert!(fields.contains("envelopes_over_1ms=2 "), "{fields}");
        assert!(fields.ends_with("envelopes_over_10ms=1"), "{fields}");

        assert_eq!(timings.take_status_fields(), "envelopes_timed=0");
    }

    #[test]
    fn a_busy_stretch_runs_from_one_read_to_the_next_and_names_its_cause() {
        let mut timings = EnvelopeTimings::default();
        let mut stretch = BusyStretch::default();
        // Nothing is open before the first read.
        stretch.finish(&mut timings);
        assert_eq!(timings.count, 0);

        let read = Instant::now();
        stretch.begin(read, BusyCause::Timeout, &mut timings);
        stretch.set_cause(BusyCause::Envelope(InstrumentId::from("OKX.BTCUSDT")));
        stretch.ran_clock_event();
        // A read that returns with a stretch still open ends it there.
        stretch.begin(
            read + Duration::from_millis(3),
            BusyCause::Timeout,
            &mut timings,
        );
        stretch.begin(
            read + Duration::from_millis(4),
            BusyCause::Heartbeat,
            &mut timings,
        );

        let fields = timings.take_busy_fields();
        assert!(fields.starts_with("busy_timed=2 "), "{fields}");
        assert!(fields.contains(" busy_max_us=3000 "), "{fields}");
        assert!(
            fields.contains(" busy_max_cause=OKX.BTCUSDT+clock "),
            "{fields}"
        );
        assert!(
            fields.ends_with(" busy_over_1ms=2 busy_over_10ms=0"),
            "{fields}"
        );
        assert_eq!(timings.take_busy_fields(), "busy_timed=0");
    }

    #[test]
    fn delivery_fields_skip_envelopes_without_a_publish_time() {
        let mut deliveries = EnvelopeTimings::default();
        deliveries.record_delivery(Some(1_000_000), 1_130_000);
        deliveries.record_delivery(None, 1_130_000);
        // A publish stamped after the read, from clock skew, counts as zero.
        deliveries.record_delivery(Some(2_000_000), 1_000_000);

        let fields = deliveries.take_delivery_fields("delivery");
        assert!(fields.starts_with("delivery_timed=2 "), "{fields}");
        assert!(fields.ends_with(" delivery_max_us=130"), "{fields}");
        assert_eq!(
            deliveries.take_delivery_fields("delivery"),
            "delivery_timed=0"
        );
    }
}
