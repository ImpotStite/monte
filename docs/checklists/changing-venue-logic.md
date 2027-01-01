# Changing Venue Logic

Follow this when changing or reviewing code specific to an exchange (a
**venue**): its market data parser, its order entry adapter, or the order
tracking that venues share. To add a venue, start with
[New Market Data Sources](new-market-data-source.md) or
[New Trading Venues](new-trading-venue.md); these rules apply there too.

Monte supports many venues, and each has its quirks. Handling every quirk
someone can imagine, one adapter at a time, would leave code that nobody can
reason about. So:

1. Change venue logic for what venues are known to do, not for what they might do.
2. Put general behavior in shared code, and keep only real differences in the
   adapter.

## What evidence a change needs

Ask what the change assumes:

| The change assumes | Evidence it needs |
| --- | --- |
| **The venue does X**, such as sending a status, reusing an ID, or applying requests out of order | The venue's docs or contract source saying so, or an observation of it: a recording, a captured message, or a test against the venue |
| **The network fails**: a lost reply, a disconnect, a timeout, or two connections delivering out of order | None that it happens. Expect it on every venue and tolerate it. Show the path through our code and what goes wrong |
| **Our code mishandles a valid input** | A test that fails without the change, using an input the venue is known to send |

A change can rest on more than one. "The reply is lost, and the venue then reuses
the order ID" needs no evidence for the first half, but does for the second.

- **A fake venue is not evidence of what the venue does.** It sends whatever we
  wrote. A test against one shows only how our code responds.
- **Do not merge a change that rests on a guess about the venue.** Look for the
  evidence below. If there is none, leave the code alone and say what would
  settle the question.
- **If the docs and an observation disagree, follow the observation.** Record it,
  with its date, on the venue's page.

### Market data: check the recordings

Most claims about market data can be settled by looking. If someone says a
message can arrive out of order, count how often it does.

- State what you searched: the venue, instruments, dates, and number of messages.
  "Never seen" means little without them.
- Include the times when the case would occur. Reconnects, volatile periods, and
  format changes are easily missed in a quiet hour.
- Check the raw messages if the parser could have dropped or altered the case.
- If it never occurs in a suitable sample, do not add handling for it.

For a parser change, also follow the
[signal sampling test rules](../../AGENTS.md#signal-and-venue-parser-changes).

### Order entry: cite the docs or a real observation

Order entry is harder to check, because a case may appear only after long trading
on the real venue. Accept a change backed by one of these:

- **The venue's docs or contract source** saying that in case X, it does Y. Link
  the exact section.
- **A bug report from real trading,** with the messages involved. Remove keys and
  account details, and do not identify the strategy.
- **Public order or trade history,** where the venue offers it. For example,
  [#1247](https://github.com/monad-xyz/monte/pull/1247) found 329 partly filled
  immediate-or-cancel orders (IOCs) across 48 Hyperliquid accounts, and every one
  ended as `filled` with a remaining size.
- **A test on testnet or with a minimum-size order.** Testnet can differ from
  mainnet, so say which you used.

### When the venue does something unknown

Rejecting guesses is safe only if real surprises are caught. When a message leaves
an order's state, our fills, or our position unclear:

- Do not guess. Reconcile through the existing recovery, or cancel open orders and
  stop.
- Log the raw message, without credentials, so the first occurrence is a usable
  bug report.

An occasional unnecessary stop costs less than recovery code nobody has seen work.
A surprise that affects none of these should be logged, not stop the strategy.

## Keep venue logic modular

| Layer | What belongs there |
| --- | --- |
| Order state machine (`crates/execution`) | Rules true of any order on any venue. Never branch on a venue's name |
| Venue capabilities (`monte_core::venue_capabilities`) | Differences that the strategy or simulator must know about, such as whether a cancel can precede the ack |
| Shared venue code (`RecoveryManager`, `live_session`, `evm::live`) | Behavior that a group of venues has in common |
| Adapter (`crates/venues/src/<venue>`) | The venue's own messages and quirks, translated into the shared `OrderEvent`s |

Before fixing a bug:

1. **Name the general problem.** "A late `open` update arrives for an IOC that
   partly filled" is one case. "An update can arrive after its order has ended" is
   the problem.
2. **Fix it in the lowest layer where the rule is true.** If it holds for every
   venue, that is shared code. If it is one venue's quirk, keep it in that adapter.
3. **Check the other venues for the same problem.** Share the mechanism, but not
   the assumption: a venue needs its own evidence before it opts in to behavior
   seen elsewhere.
4. **On the second fix for the same problem, stop patching.** Find the rule that
   covers both cases and replace the first fix with it.

For example, [#907](https://github.com/monad-xyz/monte/pull/907) made Hyperliquid
ignore late `open` updates for fully filled orders. Two days later,
[#942](https://github.com/monad-xyz/monte/pull/942) extended it to partly filled
IOCs. Asking first how an order can end, and whether a late update can follow each
ending, would have covered both.

### The order state machine

Venues rarely document how their order states behave in full, so what the venue
actually does is the only authority. Read
[Order States](../concepts/order-management.md#order-states) before changing it.

- **Translate in the adapter first.** Most surprises are an unusual way of reporting
  an ordinary event, and need no new state.
- **Add a state or transition only for something true of orders in general,** and
  describe it without naming a venue. `PendingFill`, for an order that is off the
  book with fills still to be reported, is a good example.
- **Update the transition table and diagram** in the same PR, and run the
  simulation fixtures: live trading and simulation share the state machine.

## Core invariants

Every order entry adapter must keep these true. Aim for the simplest design that
does:

- **Every order is accounted for.** We know whether each order we sent is open,
  filled, canceled or rejected, or we are finding out. Until we know, it counts as
  one that could still fill, and is never sent again.
- **Every fill counts once,** on the right order, so our position matches the
  account's.
- **Cancels get out,** including while submits are slow or rate limited.
- **A stop leaves nothing behind.** Shutdown cancels our open orders, and the next
  startup clears any that remain.
- **The main thread never waits** on the network.

Keep them with as few mechanisms as possible. Simple does not mean skipping a check
on position, cancels or recovery. This applies to anyone writing or reviewing an
adapter, including AI agents.

## Avoid over-engineering

- **Look at other adapters first.** Before adding a mechanism, see how two or three
  similar venues solve the problem, and use the shared code: `UntimedRequests`,
  `RecoveryManager` and `live_session`. If you do it differently, say what about the
  venue requires it.
- **Fix shared problems in shared code.** If other venues have the same flaw, do not
  work around it in one adapter. Fix the shared helper in its own PR, or note the
  flaw and move on.
- **A bug you can reproduce is not always worth fixing.** A fake server can produce
  any order of events. Ask what has to go wrong at once, how likely that is on the
  live venue, and what happens if it does. Once the claim has the
  [evidence it needs](#what-evidence-a-change-needs), decide by the consequence:

  | If it happens | Do |
  | --- | --- |
  | We trade on a wrong position, orders rest unnoticed, or cancels are blocked | Handle it, even if it is rare, with the simplest fix that works. That can be to reconnect or stop |
  | It is rare, and already ends in recovery or a clean stop | Usually leave it |
  | Only latency records or logs are wrong | Add no state to the adapter for it |

- **Let recovery do its job.** For a rare case, reconnecting and checking orders,
  fills and position is often cheaper than new state that avoids a reconnect. But
  recovery refuses new requests, including cancels, so normal trading must not
  trigger it.
- **Prefer the smallest fix.** Change a condition or add a timeout before adding a
  struct, map or queue. If the fix is much larger than the problem, reconsider it.

For example, [#1440](https://github.com/monad-xyz/monte/pull/1440) made Travix send
orders concurrently. After its review, an earlier draft of the fixes that was never
pushed added about 210 lines of production code: a deadline for each order, stored
copies of trades that matched no order, and a ticket system to keep request timings
in order. The final version (commit `59bda1a8`) added about 25, and removed almost as
many:

- one clock for missing fills, which fills on other orders cannot restart;
- a 2-second timeout on each read of trades;
- no reconnect for a trade that is only waiting for its submit's reply.

The stored trades mattered only if 100 or more newer trades arrived before one
submit was answered, and the strategy would most likely have stopped anyway. The
timing problem affected only latency records, and Based and Coinbase match timings
the same way.

## Reviewing

- **Sort each finding by what it assumes,** using the
  [evidence table](#what-evidence-a-change-needs). If it rests on a guess about the
  venue, look for the evidence yourself, or raise it as a question. Do not ask for
  code to handle it.
- **Give each finding's likelihood and consequence,** and say whether `main` already
  has it. "Real, but not worth fixing" is a valid conclusion.
- **Ask for the general fix** when a change adds a special case beside an existing
  one.

## PR description

- **Evidence:** what the change assumes about the venue, with the link, messages, or
  data searched. For a network failure, give the path and its consequence. Say what
  remains unverified.
- **General problem:** the kind of bug this is, and why the fix belongs in the layer
  you chose.
- **Other venues:** which you checked for the same problem, and what you found.
