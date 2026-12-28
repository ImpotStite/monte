# Simulator Invariants

Use this checklist for every venue enabled in strategy simulation and every
change to how the exchange simulator fills orders, or to how a batch (several
Strategies simulated in one run) replays data. Link the tests in the change
description and explain any venue-specific exceptions.

## Which checks apply?

- **New venue using an existing queue model.** Run the venue integration
  checks below. Cite shared tests for unchanged behavior such as FIFO and
  liquidity conservation. Add coverage only where the venue exercises a
  different assumption or the shared tests leave a gap.
- **New queue model.** Run the venue integration checks and every applicable
  check in the remaining sections. Add dedicated regression tests, randomized
  event sequences with reproducible seeds, and an end-to-end simulation test
  on recorded market data.
- **Change to an existing fill rule.** Test the affected invariants and
  check for regressions on other venues that use the rule. If the change
  also enables a venue, run its integration checks too.
- **Change to replay, clocks, deadlines, feed state or anything else batch
  cases share.** Run the [batch checks](#does-each-batch-case-match-its-solo-run).

## Venue integration checks

Start with the [Simulator Fill Model](../concepts/simulator-fill-model/README.md)
and [Execution And Simulator Semantics](../concepts/execution-and-simulator-semantics.md).
Use recorded packets to establish venue behavior. For level venues, follow
[Level Venue Measurements](../concepts/simulator-fill-model/level-venue-measurements.md)
to establish how trades and book updates are ordered.

- [ ] Verify that the instrument selects the intended queue model. Compare
  the configured clock, snapshot and recovery rules, depth limits and trade
  ordering with the recorded feed.
- [ ] Replay recorded packets through the exchange simulator. Trace an IOC
  to visible depth and, where supported, a passive fill to a recorded trade.
  Check order restrictions, prices, quantities and fees against venue rules.
- [ ] For each feed behavior the shared tests do not cover, exercise the
  relevant checks below. For example, if snapshots truncate depth, check
  what happens when a resting order's level leaves the snapshot and returns.

## Does each batch case match its solo run?

**Invariant:** simulating Strategies A and B in one batch gives each the same
result as simulating it alone with the same run settings, including
`instruments`. The summary and every CSV must match byte for byte. A batch may
refuse cases that cannot share a run, but must never change their results.

A batch shares one replay and one Signal graph, so a peer (another case in the
batch) can leak into a case through more than fills. Comparing PnL alone misses
this: an order can move by milliseconds and leave PnL unchanged.

- [ ] Run `PYTHONPATH=src python3 -m unittest tests.test_batch_case_isolation`.
  For new shared state, add a test there with a peer that exercises it.
- [ ] Run `python3 scripts/simulation/fuzz_batch_isolation.py --batches 200`,
  which takes a few minutes. It makes the same comparison on random Strategies,
  and is not part of CI. It finds only leaks that its Strategies can show, so
  extend it when you add a Signal or a kind of shared state it does not cover.
- [ ] Make the peer different. Two copies of one Strategy need the same things
  from the shared state, so they can agree with each other and both be wrong.
  Vary the feeds read, `TimeClock` intervals, trading hours, latency and
  subscription type (book, trade or scalar).
- [ ] Include a Signal that changes with time alone, such as `TimeLag`. It
  exposes a case that runs when only a peer should.
- [ ] On a mismatch, find the first differing row in `actions.csv` or
  `states.csv`. Its timestamp usually matches the packet, clock tick or
  deadline that leaked.

How a batch keeps the invariant: cases are grouped by the feeds they read and
the `TimeClock` intervals they use, and each packet or clock tick runs only the
groups that would have seen it alone. The groups still share one replay and
every Signal that changes only with its inputs. Signals that react to every
event, such as `TimeLag`, are computed once per group. For example, with one
case reading Coinbase and another Binance, a Binance packet neither runs the
first case nor makes its `TimeLag` take a sample.

Within a group, a case also sits out an event that could not change anything for
it. For example, a Quoter whose bid and ask would both stay where they are does
not run when its valuation ticks. `idle_cases.rs` decides this for each case.

- [ ] When something other than a packet or clock tick can change what a case
  would do next, such as an order event, call `IdleCases::disturb` for that case,
  or `disturb_all` if it can affect every case.
- [ ] When changing how a Quoter decides to reprice, change `Quoter::hold_range`
  to match. It must never cover a fair value at which the Quoter would act.
- [ ] Let nothing a group reads depend on an event it does not take. State that
  every packet or tick updates belongs to the group (`CaseGroup`), not to the
  shared engine.
- [ ] A Signal that events other than its inputs can change must return `true`
  from `sees_every_event`. The default covers Signals that subscribe to time or
  to the end of every packet.
- [ ] Refuse cases that need different values of something the batch keeps once.
  For example, only book updates show that a Kalshi feed is current, unless a
  Strategy reads only its scalars, so a batch refuses to mix the two.

## Can the same liquidity fill twice?

Drive the real book builder and exchange simulator together. Run each row
independently on both sides. Start with 100 units at the best price, take
60 with an IOC, then send a second IOC large enough to exhaust the eligible
depth. Set its limit to isolate the levels under test.

| Before the second IOC | Expected fill |
| --- | --- |
| No update, or an identical image of the same liquidity | 40 |
| Only the opposite side changes | 40 |
| The same 100 units reprice with time or an index update | 40 across the repriced levels |
| Those 100 units split or merge with 20 untouched units | 60 across the resulting levels |
| The venue adds 50 units to the original 100 | 90 |
| A real market event replaces the level with 100 entirely fresh units | 100, even if the new price is close to the old price |

- [ ] Repeat with all 100 units consumed and several consecutive refreshes.
  A quiet market must never refill the order just because the clock advanced.
- [ ] Test a small real price move alongside a clock refresh of similar size.
  Identify what distinguishes the events in the feed. Document any ambiguity
  and the model's approximation.
- [ ] Sweep several levels. Check each execution price, total quantity,
  remaining depth and IOC expiry. No fill may breach the limit or match
  another simulated order.

## Do passive fills respect priority?

- [ ] Place two orders behind known depth. Trade less than, exactly, then
  more than the queue ahead in separate runs. Check FIFO at equal prices,
  best price first on a trade through, and total fills bounded by the print.
- [ ] Where book updates can fill resting orders without a trade print,
  move a one-unit ask through a resting two-unit simulated bid. Keep the
  real book uncrossed. Verify one unit fills at the bid price. Repeat the
  same book image, then send a buy IOC limited to that ask. Neither should
  fill another unit.
- [ ] Replay a trade and its corresponding depth reduction in each ordering
  the venue publishes. Count the reduction once. Check cancels ahead and
  behind, and a level leaving and reentering a depth-limited snapshot.
- [ ] If prices share a bucket, check two distinct prices within it. Only
  marketable orders fill. A clock refresh alone must preserve priority.
- [ ] On IOC-only venues, check that passive and post-only orders are rejected.

## Is the book valid when the order becomes visible?

- [ ] Start before the first snapshot. Distinguish a valid empty seed from
  a lost book. After loss, send a partial update and an IOC, then recover
  using the feed's [recovery rules](../architecture/feed-validity.md).
  Verify stale depth cannot fill and fresh depth becomes usable.
- [ ] Compare continuous replay with replay split at a snapshot boundary.
  Include an event already in the snapshot and the first event after it.
  Check book state, trade counts and fills for duplicates or omissions.
- [ ] Exercise requests just before, at and after a market update, including
  equal timestamps and nonzero latency. Check the selected matching clock,
  cancel and replace races, and rejection of unsupported clock settings.
- [ ] For expiring markets, advance through maturity without a final packet.
  Include an order sent before expiry that becomes visible at expiry.
  Neither it nor a late snapshot may cause a post-expiry fill.

## Do prices, quantities and costs agree?

- [ ] Check tick and size boundaries, minimum notional, post-only behavior
  and supported order actions against the venue rules.
- [ ] For a drawn curve, compare cumulative quantity and cost at each level
  with a direct quote for the same size, allowing for documented rounding.
  Exercise zero fees, tiny trades, extreme rates and the last tradable
  interval. Check finite positive levels, correct ordering, venue price
  bounds and a usable book wherever the curve still supports a trade.
- [ ] Reconcile fills with position, cash flows, maker or taker fees and
  configured gas. Check fee overrides and fees embedded in curve prices.

## Regression evidence

- [ ] Keep a deterministic regression for each failure. For randomized
  coverage, retain the seed and a small reproducer. Run the relevant Rust
  tests and the simulation tests with
  `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- [ ] Inspect changed actions, responses, states and results. Trace the
  first differing fill to its input packet or request. Repeat with identical
  inputs and check that other batch cases cannot consume this case's depth.
- [ ] When the same failure could affect another venue, run the reproducer
  against its queue model or explain which feed or matching rule prevents it.
