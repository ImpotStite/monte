---
name: using-pyth-pro-market-data
description: Get a Pyth Pro API key, then record, backfill, replay, and validate Pyth Pro price feeds in monte, and use a Pyth feed (gold, FX, US equities, crypto) as a fair-value reference for another market.
---

# Using Pyth Pro market data

Pyth Pro (formerly Pyth Lazer) streams aggregate prices that first-party
publishers contribute, for metals, FX, US equities, indices, and crypto. In
monte it is venue `PYTH`: a recorder (`pyth_recorder`), a history backfill
(`pyth_backfill`), replay, and instruments such as `PYTH.METAL.XAUUSD`.

Use this skill to record or replay Pyth data, fill a gap from Pyth history, or
price another market against a Pyth feed. To change the source itself, use
[adding a market-data source](../adding-a-market-data-source/SKILL.md); to
design the fair value, [building a fair value](../building-a-fair-value/SKILL.md).
[The Pyth Pro page](../../docs/venues/market-data/pyth.md) is the source of
truth for the archive, clock, and validity rules; this skill orders the steps.

Per feed and channel tick (default every 200 ms) Pyth sends one quote: best
bid, best ask, and price. No trades, sizes, or depth. Replay makes each fresh
quote a top-of-book image at a nominal size (`NOMINAL_QUANTITY`), so midpoint,
best bid, and best ask are real; size, depth, imbalance, and trade signals are
not. The simulator refuses Pyth instruments: they drive Signals only.

## Rules for the agent

- **Getting the key is a human step.** Never sign up, accept terms, or create
  an account for the user. Give them [Step 1](#step-1-get-a-key-the-user-does-this)
  and wait for them to put the key in the shell you will use.
- **Never print, log, or commit the key.** It lives in `PYTH_PRO_API_KEY` (or an
  untracked, git-ignored `.env` in the working directory, which the binaries
  also read). Never echo it, paste it, or put it in a URL; send it only in an
  `Authorization: Bearer` header, and not as a plain command-line argument.
  Before any commit, search `git diff --cached` for `Bearer ` and
  `PYTH_PRO_API_KEY=`.
- **Never commit recorded or backfilled Pyth data.** Publishing it is
  redistribution and needs Pyth's sign-off. Keep it outside the repo (say
  `~/monte-data`). Tests use the synthetic fixtures under
  `tests/fixtures/market_data/pyth/`.
- **Pyth's terms decide how the data may be used.** If the use sounds like
  showing it to others or running it in a product, point the user to them.

## Step 1: get a key (the user does this)

1. The user gets a key as [Pyth's docs](https://docs.pyth.network/pro/acquire-api-key)
   describe. The recorder needs one with WebSocket access, and backfill one
   with REST history access.
2. They put it in the shell without echoing it:
   `read -rs PYTH_PRO_API_KEY && export PYTH_PRO_API_KEY`
3. Check it without printing it (feed 1 is BTC); expect `200`:

   ```bash
   curl -s -o /dev/null -w '%{http_code}\n' -H @<(printf 'Authorization: Bearer %s\n' "$PYTH_PRO_API_KEY") "https://pyth.dourolabs.app/v1/fixed_rate@200ms/price?ids=1&timestamp=$(( ($(date +%s) - 5) * 1000000 ))"
   ```

A key may cover only some feeds; ask the user which before choosing.

## Step 2: choose feeds

Feeds are named by their numeric `pyth_lazer_id`, which Pyth never reuses.
The catalogue needs no key:

```bash
curl -s 'https://pyth.dourolabs.app/v1/symbols?query=XAU' | python3 -c 'import json, sys
for f in json.load(sys.stdin): print(f["pyth_lazer_id"], f["symbol"], f["state"], f["min_channel"])'
```

| `pyth_lazer_id` | Pyth symbol | monte instrument | Notes |
| --- | --- | --- | --- |
| 346 | `Metal.XAU/USD` | `PYTH.METAL.XAUUSD` | Spot gold; closed daily 22:00 to 23:00 UTC in winter and at weekends. |
| 1 | `Crypto.BTC/USD` | `PYTH.CRYPTO.BTCUSD` | 24/7. |
| 1363 | `Equity.US.QQQ/USD` | `PYTH.EQUITY.US.QQQUSD` | US sessions: `preMarket`, `regular`, `postMarket`. |
| 172 | `Crypto.XAUT/USD` | `PYTH.CRYPTO.XAUTUSD` | Tokenized gold, 24/7. |

- Record only `stable` feeds (a backfill also takes `inactive` ones). `PYTH_PRO_CHANNEL` (default `fixed_rate@200ms`)
  must be no faster than a feed's `min_channel`; gold has no `real_time`.
- Names: `PYTH.` plus the symbol's dotted parts, uppercased, `/` dropped (the
  full rule is on the venue page).

## Step 3: record

```bash
export DATA=~/monte-data
echo '{"instruments": [{"pyth_lazer_id": 346}, {"pyth_lazer_id": 1}]}' > $DATA/pyth-instruments.json
MARKET_DATA_ROOT=$DATA MARKET_DATA_RECORDED_INSTRUMENTS=$DATA/pyth-instruments.json \
MARKET_DATA_SEGMENT_SPOOL=none RUN_SECONDS=120 \
  cargo run -q -p monte-market-data-recorder --bin recorder -- pyth
```

- It subscribes on all three Pyth endpoints (three connections),
  keeps each tick once, and exits when any connection ends or goes silent,
  including Pyth's 24-hour close. Run it under a supervisor; a restart shows as
  a gap between segment names, which backfill can fill.
- Segments: `$DATA/pyth/events/<pyth_lazer_id>/YYYY/MM/DD/`, one per feed per
  15-minute UTC window, each carrying its `market_definition`.
- `MARKET_DATA_SEGMENT_SPOOL=none` is for a local run; a deployment sets the spool
  directory and adds a `pyth` unit like the one in
  `control-repo-example/deploy/hosts/fal0/production-services.json`, with the
  key only in the host's untracked env file.
- Audit the result; it should report every file `already_final`:

  ```bash
  cargo run -q -p monte-market-data-backfill --bin finalize_market_data_files -- --dry-run --unfinalized-only --root $DATA/pyth
  ```

## Step 4: backfill

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=$DATA/pyth-instruments.json MARKET_DATA_SEGMENT_SPOOL=none \
PYTHONPATH=src python3 scripts/market_data/backfill.py run --exchange pyth \
  --start 2026-12-08T20:45:00Z --end 2026-12-08T22:15:00Z \
  --market-data-root $DATA --skip-catalog --skip-upload
```

- Run `plan` with the same arguments first. It stages (beside the data
  root), verifies, then promotes, and refuses a channel other than the one
  the archive's segments of the feed were recorded on.
- It reads `price/range` a minute at a time. Empty minutes are logged and
  counted, never filled. Rows match a recording apart from `tsLocalRecvNs`
  (null). How far back history goes depends on the feed; check the first
  window before planning a long range.

## Step 5: replay and validate

```bash
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument PYTH.METAL.XAUUSD --date 2026-11-23 \
  --start-time 20:59:30 --stop-time 21:00:30 --type bbo \
  --market-data-root tests/fixtures/market_data
```

Point `--market-data-root` at `$DATA` for your own data. Then check, and
report the numbers:

- **Determinism:** replay the same window twice; the outputs are identical.
- **Books:** best bid below best ask on every book. Count crossed or locked
  quotes Pyth sent (they empty the book) rather than clipping them.
- **Coverage:** rows per feed per window are the window over the channel
  interval (4,500 per 15 minutes at 200 ms).
- **Backfill against recording:** the same ticks and fields over one window,
  apart from `tsLocalRecvNs`.
- **Closed markets:** ticks keep coming with the last price carried forward
  and `marketSession` `closed`. The first one clears the book (empty sides,
  feed unseeded) and the rest make no update; a quote more than 30 s old does
  the same in session. Signals on the feed are invalid until the next fresh
  quote, so count those rows rather than fill them.

## Step 6: use a Pyth feed as a fair-value reference

Follow [building a fair value](../building-a-fair-value/SKILL.md) and say
where you depart from its **Start with** lines. For a Pyth reference:

- **Use** `get_midpoint_signal(instrument)` and
  `get_relative_price_signals_static_ratio(...)` with a small `ref_size`, and
  sample the reference with `BookSampler(instrument, bbo_price_only=True)`.
- **Drop** trade-based signals and `TradeSampler` on a Pyth instrument (no
  trades), and `get_pfn_signals` / `get_pfrq_signals` on it (no sizes: they
  collapse to the best bid and ask).
- **Basis:** the same asset trades at an offset on different markets (a gold
  token against spot gold). Use the static ratio family at `ratio=1` so a
  steady offset cancels, and compare a feature's centred mean across train and
  test splits: if it moves, the feature carries basis, not information.
- **Closed hours:** spot gold is closed about an hour a day and all weekend,
  and its book is empty then, while a token market trades 24/7. Measure each
  candidate's invalid fraction over the fit window, apply the skill's exclusion threshold,
  report it, and compare against a 24/7 feed where the key covers one. Do not
  train on rows where the reference was not live.
- **Candidates:** the target's own venues as the baseline to beat, then each
  Pyth feed alone and with them.
- **Scoring:** R² against no change on a held-out split, shortest horizon
  first. At 200 ms, lookaheads of 1 to 16 s are fine.
- **Data:** the target's recordings and the Pyth data over the same windows,
  never committed. There is no Pyth recipe in the repo yet;
  `scripts/research/kuru_xaut0usdc/` shows the shape of one for a gold token.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `PYTH_PRO_API_KEY is required` | Not in this shell (or in a `.env` here). Ask the user to run the `read -rs` line. |
| HTTP 401 connecting, or 403 from REST naming the key | Pyth does not know the key: mistyped, expired, or not activated. Ask the user for a fresh one. |
| HTTP 403 naming a feed | The key does not cover that feed or API. |
| HTTP 400 naming the channel | The channel is faster than the feed's `min_channel`. |
| "refused feeds ... recording the rest" | Pyth dropped those feeds (unknown id, unstable, not entitled, or not on the channel) and streams the others. Their books never seed; check the key's entitlements or the id. |
| "refused every feed" or "refused the subscription" | Pyth served none of the feeds, or rejected the request; the message names why. |
| "no Pyth Pro endpoint opened", "did not confirm the subscription" or "delivered nothing" | The endpoints are unreachable or one stalled. Retry; check `PYTH_PRO_WS_URLS` if overridden. One endpoint that does not open is logged and skipped. |
| "is already archived under that name" | Two feeds map to one instrument ID. Stop and report it: the naming rule must change. |
| "refusing to record it on" or "refusing to backfill it on" | `PYTH_PRO_CHANNEL` differs from the channel the feed was recorded on. |
| Exit after about 24 hours | Expected: Pyth closes every connection daily. Restart; backfill the gap. |
| Refused at startup | The feed is not `stable`, is a funding rate, reads as a perp, or the channel is faster than its `min_channel`. |
| Book empty for hours | The market is closed, or its quote is more than 30 s old; the next fresh quote in session seeds it. |

## Deliver

The channel, feed ids, UTC windows, commands (key redacted), rows
and gaps per window, the checks with their numbers, where the data lives
(never the repo), and what you could not run and why. Never the key or a
request header.
