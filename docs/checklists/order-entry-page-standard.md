# Order Entry Page Standard

Follow this layout for a venue's page in `docs/venues/order-entry/`, so readers
find the same facts in the same place on every venue. For the rest of the work of
adding a venue, see [New Trading Venues](new-trading-venue.md). The page is the
only place for details specific to the venue; see
[Where venue details go](new-market-data-source.md#where-venue-details-go).

Write for a software engineer who knows crypto but not high-frequency trading:

- Open with a short paragraph: what the venue is, how orders reach it, and where
  its answers come from.
- Say what happens in plain words first, then the API field, error code or setting
  in parentheses.
- Start each **Watch out** bullet with what can go wrong or what to do, not with
  the mechanism.
- Keep a table cell to two short sentences. Move anything longer to a bullet list
  below the table.
- [Reading a venue page](../venues/order-entry/README.md#reading-a-venue-page)
  defines the terms every page shares. Link any others to the
  [Trading Primer](../trading-primer.md) or the [Glossary](../glossary.md), or
  explain them where they first appear.
- Do not explain crypto basics, such as perpetuals, stablecoins, gas, nonces, receipts
  or EIP-712. Do explain trading behavior, such as why a late cancel costs money, and
  anything specific to this venue or to a non-EVM chain.

Use [Binance Order Entry](../venues/order-entry/binance.md) as the model.
Start with `# <Venue> Order Entry` and the opening paragraph described above.

Follow with a two-column **At a Glance** table with these rows, in order.
Distinguish products where their behavior differs, and mark unsupported
capabilities.

| Row | What to document |
| --- | --- |
| **Products & IDs** | Supported products and an instrument ID example for each. |
| **Transport** | Submission and private event channels, and the worker that owns them. |
| **Auth & gas** | Signing method, credential variable names and any gas requirements. |
| **Order types** | Supported order types, time in force and post-only restrictions. |
| **Client order IDs** | ID support and whether a cancel can precede acknowledgement. |
| **Native modify** | In-place or cancel/replace semantics, ID changes and whether a rejected modify leaves the parent live. |
| **Fills** | Authoritative fill source for each product. |
| **Fees** | Reported or configured fees and any fallback. |
| **Position & margin** | Position source, account mode and leverage requirements. |
| **Startup** | Checks that block startup and scope of cancellations. |
| **Shutdown** | Cancellation scope and grace period. |
| **Dead-man switch** | Availability, expiry and renewal behavior. |
| **Reconnect & recovery** | What happens to resting orders and how the worker reconciles state. |
| **Market data** | Link to the market data page and its **Simulation** section (`../market-data/<venue>.md#simulation`). |

Immediately below the table, put a `::: warning Watch out` callout with
account prerequisites and order or balance behavior that could surprise an
operator. Link to
[Reading a venue page](../venues/order-entry/README.md#reading-a-venue-page),
[Running Live Strategies](../operations/live-strategies.md) and the [venue comparison](../venues/order-entry/README.md#comparison).

Use these level-two headings in order.

1. **Orders** covers **Endpoints & wire mapping** and **Order mechanics**.
   Map submit, cancel and modify to venue requests. Explain rounding, limits,
   acknowledgements, rejects and the fate of the parent order.
   Give the **In-flight limit**: how many requests can await replies at once, and
   what makes a request wait. If it is one, say why, and warn about it under
   **Watch out**.
   Document any differences between simulated and live order behavior here.
   Keep clock support and fill model assumptions on the market data page.
2. **Fills and Fees** explains fill identification, deduplication, fee assets,
   conversion and handling of missing or unexpected fees.
3. **Position and Margin** explains how balances or positions become signed
   inventory and which account settings the worker checks. Name the API endpoint
   or chain read that gives the starting position.
4. **Startup and Shutdown** walks through checks, locks, cancellation scope,
   timeouts and final cleanup in execution order. Say whether the wallet lock
   covers the account or only the API key. If only the key, two strategies with
   different keys could trade one account without seeing each other's position:
   warn about it under **Watch out**, and add the venue to the table in
   [One Wallet Per Strategy](../operations/live-strategies.md#one-wallet-per-strategy).
5. **Failures and Recovery** uses a failure handling table with columns
   **Condition**, **Severity** and **Behavior**. Cover rate limits, disconnects,
   unknown orders or fills, position mismatches and failed recovery. Say
   when trading resumes or stops and what happens to open orders. For rate
   limits, document which requests share a quota, how the worker handles
   queued requests and restarts, and when cancels can still go out.
6. **Timestamps** is a table of what `send_start_ts`, `send_done_ts`,
   `answer_observed_ts` and `venue_ts` hold on this venue, and when `venue_ts` is
   empty. Add `receipt_poll_start_ts` if the worker polls for receipts. See
   [Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps).
7. **Configuration** gives copyable `runtime.json` examples for each distinct
   configuration, a **Config fields** table with requirements and defaults,
   and a **Secrets (`secrets.env`)** table with variable names and overrides.
   Keep credential values out of examples.
8. **Implementation Notes** maps components to source paths and summarizes
   transport choices. Use `::: details` for nonce rules, benchmark tables
   and live-check records.
