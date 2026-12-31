# Performance Optimization Workflow

## Offline (`signal_sampling` and `strategy_simulation`)

- When optimizing offline performance, the user will usually name one or more
  target signal sampling or simulation fixtures.
- Measure the named target fixtures before changing code using **both**
  callgrind instruction counts (`valgrind --tool=callgrind` +
  `callgrind_annotate` on a release binary, which removes wall-clock noise and
  shows exact per-function instruction cost) **and** wall-clock timing paired
  with the built-in `--features profiling` counters (`MONTE_PROFILE=1` /
  `--profile`); see `docs/core-workflow/profiling.md`. Record the baseline
  instruction counts, wall time, and profile breakdown.
- Make the optimization, then rerun both callgrind instruction counts and
  wall-clock/profile timing on the same target fixtures with the same command,
  data, and build mode. The `perf` Cargo profile rebuilds faster while you
  compare ideas, but take the numbers you report from `release`.
- If the change improves performance, run all signal sampling and simulation
  tests and ensure none broke before committing:
  `PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'`
  and `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- Commit the optimization only after the before/after comparison is positive
  and the fixture suites pass.

## Live Tick-to-Trade

- Start from production's incremental hop timestamps in `actions.csv`,
  `responses.csv`, and `fills.csv` (`docs/core-workflow/post-trade-analysis.md#latency-timestamps`),
  computing p50, p90, p99, and max per hop to locate where latency actually
  concentrates before changing code:
  - `feed_receive_ts` -> `packet_publish_ts`: recorder parsing, normalization,
    and batching.
  - `packet_publish_ts` -> `packet_receive_ts`: NATS delivery and socket read.
  - `packet_receive_ts` -> `decision_ts`: envelope decode, feed/signal update,
    and Actor decision.
  - `decision_ts` -> `worker_receive_ts`: handoff to the venue worker, and its
    wakeup or whatever it was busy with.
  - `worker_receive_ts` -> `send_start_ts`: venue worker queueing,
    serialization, and signing.
  - `send_start_ts` -> `send_done_ts`: writing the request, our own cost of
    sending. `send_done_ts` is empty on REST and RPC sends, which can't measure
    it.
  - `send_done_ts` -> `answer_observed_ts`: the network and the venue, with
    `receipt_poll_start_ts` in between where receipts are polled. Without
    `send_done_ts`, use `send_start_ts` -> `answer_observed_ts`.
  - `answer_observed_ts` -> `response_apply_ts`: handing the answer to the
    strategy.
  - Don't mix older and newer files: `send_done_ts` used to be the response
    time on REST and RPC venues, and on KURU2 through Relay. See
    [Older Files](../core-workflow/post-trade-analysis.md#older-files).
- Cross-check with the live status line's per-window `envelope_*`,
  `delivery_*`, and `busy_*` percentiles
  (`docs/architecture/prod-strategy-architecture.md#envelope-timing`) to spot
  tail spikes and head-of-line blocking that averages hide.
- After deploying, re-measure the same hops to confirm the target hop improved
  without regressing another.
