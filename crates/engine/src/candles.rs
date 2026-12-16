//! Candle replay has one event per completed interval. Each close and its
//! clock pulse form a single packet, so PreviousPacket advances only once.

use monte_core::{Candle, InstrumentId};
use monte_signals::SignalGraph;

pub fn sample_candle<T>(
    graph: &mut SignalGraph,
    instrument: &InstrumentId,
    interval_ns: u64,
    candle: &Candle,
    sample: impl FnOnce(&SignalGraph) -> T,
) -> T {
    let end_ns = candle.start_ns + interval_ns;
    graph.set_now_ns(end_ns);
    graph.on_candle(instrument, candle);
    graph.on_time_clock(end_ns, &[interval_ns]);
    graph.on_before_end_of_packet();
    let result = sample(graph);
    graph.on_after_candle();
    result
}
