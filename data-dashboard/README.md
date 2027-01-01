# Data Dashboard

Vercel app that shows what market data has been recorded, from the segment
index, and hourly market stats.

| Page | Shows |
| --- | --- |
| `/` | Every instrument ever recorded, and whether it has data from the last 24 hours |
| `/instrument?id=KURU1.MONUSDC` | One instrument's whole history: days, streams, and gaps |
| `/coverage` | Availability of many instruments over chosen dates |
| `/stats` | Hourly market stats |

All dashboard APIs use Postgres/Neon (version 14 or newer) through one required
variable: `DATABASE_URL`. Instruments and Availability read
`market_data_segments`; Stats reads `hourly_market_stats`. There is no object-storage or alternate-URL fallback.
The connection URL stays on the server and is never sent to the browser.

## Instruments

The table at `/` has one row per instrument, across all recording locations
(colos). **Last 24h** describes the colo with the most data:

- **Yes**: it has data from the last 24 hours, and at least 95% of them.
  The newest segments reach the index 15 to 30 minutes late, so an unbroken
  recording shows about 98%.
- **Partial**: it has some data, but less than 95%.
- **No**: it has none. This is normal for a market that was closed, such as
  equities on a weekend, or one that is no longer recorded.

The exchange, asset, and 24-hour status menus each accept several values, and
their counts reflect the other filters. Filters and sorting are kept in the URL.

The table works from the keyboard: Ctrl-K or ⌘K selects the search box, the up
and down arrows choose a row, and Enter opens it. Press Escape on the
instrument page to return to the list.

With several colos, each also gets a column. Here and on the instrument page,
colos are in alphabetical order, except that one without data from the last week
counts as stopped and goes at the end. Only the book and trade streams
count: a market whose `snapshot` stream still records while its book does not
shows **No**. The instrument page lists every stream except `funding`.

Instruments and Availability leave out `funding` streams, and any colo that has
nothing else. Funding history is collected separately, as one file per day, so
it says nothing about whether a market is being recorded.

On the instrument page, today ends at the newest indexed data unless that is over
an hour old, so the indexing delay does not look like missing data. Just after
00:00 UTC, the new day is therefore not shown yet.

The instrument page also lists **times with no recorded file**. A recorder
writes one file per 15-minute window, and none for a window in which nothing
arrived. The list therefore separates **whole windows**, which can be a quiet or
closed market, from a recorder that **stopped or started mid-window**. It cannot
show a feed that dropped out and returned within one window.

`/api/instruments` finds each stream's newest segment by seeking through the
segment index, so its time grows with the number of instruments, not with the
length of the history. The percentages must read a day of segments, so the page
loads them separately (`/api/instruments?coverage=1`) and shows the table first;
until they arrive, a partial instrument shows **Yes**.
`/api/instruments?id=…` returns one instrument's history. Responses are cached
as [below](#availability-request-cache), except that `refresh=1` has no effect.

## Availability

The dashboard tabs are **Instruments** and **Stats**. Open `/coverage`
directly to see Availability for one recording location (colo) at a time. Use
the **Colo** selector to switch locations while keeping the date range and
market filters. It lists all locations with a stream other than `funding`, including those
without data for the selected dates. A link such as `/coverage?colo=tok` overrides
the deployment default. Both valid links and the default work even when
the list is unavailable or a new location has yet to appear in it. Links from
when this page was at `/` redirect to it.

All pages have a light/dark toggle (the moon in the top right). The choice
is saved in the browser's `localStorage` and shared by all pages.

The hourly stats table is keyed by `(instrument, date, hour)` and includes trade
counts, base/notional volume, aggressor-side buy/sell notional,
`avg_bbo_spread_bps`, fixed-notional depth-spread bps, start/min/max trade
price, and packet/update counts.

## Find overlapping recording windows

Give the agent the instrument IDs, required streams, colo, UTC date range,
and minimum duration. For example, ask for the longest continuous window
of at least 30 minutes with `events` for both `OKX.BTCUSDT` and
`COINBASE.BTCUSD` in `tok` during the first hour of December 29, 2026 UTC.

1. Check `/api/coverage?colos=1` for recording locations. Request full
   coverage for one colo at a time. Repeat `exchange` for each venue.
   Omit `summary=1` to get the periods for each stream.

   ```sh
   curl -fsS 'http://127.0.0.1:8789/api/coverage?colo=tok&exchange=OKX&exchange=COINBASE&start=2026-12-29T00:00:00Z&end=2026-12-29T01:00:00Z'
   ```

2. In `exchanges[].instruments[]`, match each `id` and required
   `streams[].name`. Read that stream's `periods`. A missing required
   stream means there is no shared window in that interval. Instrument
   totals combine streams and can hide gaps.
3. Intersect the sorted periods across all required streams. Take the
   latest `start_ns` and earliest `end_ns`. Keep the interval if the start
   precedes the end. Advance the stream that ends first and repeat.
4. If a request exceeds the [API limits](#api-limits), split the UTC range
   and retry. Join adjacent results before applying the minimum duration.
   Report the longest qualifying windows in UTC with the colo and any gaps.

The index shows recorded intervals. Check the replay for feed validity
within each candidate window.

## Vercel

The repository does not determine the active Vercel project or deployment URL.
Use the project selected for your deployment.

Set the Vercel Root Directory to `data-dashboard`. Configure this URL for each
Vercel environment that serves the dashboard, and in the repository `.env` for
local use. Redeploy Vercel after changing its environment variables.

```bash
DATABASE_URL=postgresql://...
# Optional table overrides:
MARKET_DATA_SEGMENTS_TABLE=market_data_segments
MARKET_STATS_TABLE=hourly_market_stats
# Optional: the colo coverage shows when the page has no ?colo= (default fal).
DATA_DASHBOARD_COLO=fal
```

The dashboard does not require S3 credentials, `MARKET_DATA_COVERAGE_SOURCE`,
`MARKET_DATA_SEGMENTS_DATABASE_URL`, `MARKET_STATS_DATABASE_URL`, or `POSTGRES_URL`.
Recorders and upload services retain their separate configuration.

## Local Test

```bash
cd data-dashboard
npm ci
npm test
npm run dev
```

The local server reads the repository `.env` file and listens on
`http://127.0.0.1:8789`. Restart it after changes to API code.

## Availability request cache

The availability page sends repeated `exchange` parameters and `summary=1` to
`/api/coverage`. Exchange filters apply before database segment queries. Filter options remain available for the full date range.
Summary responses contain market totals and compact period counts and bounds,
without file lists, stream details, or interval arrays. Repeated `family`
parameters filter summary markets on the server and recompute coverage from the
union of their intervals. Requests without `summary=1` retain full details.

The page requests `/api/coverage?colos=1` separately so coverage can load
without waiting for the selector. Browsers and the CDN can cache this list for
10 minutes. The query uses the index starting with `colo` to skip from one
location to the next.

Each uncached coverage request queries Postgres. Normal responses allow a 60-second CDN cache
with 300 seconds of stale-while-revalidate. Refresh sends `refresh=1` and returns
`Cache-Control: no-store`.

## API limits

The APIs are public. Availability and hourly stats serve at most 92 days per request (the page's
date grid shows 60); beyond that it returns 400 with `Select at most 92
days.`, and both pages keep a picked range within it.

- A `summary=1` availability request merges each stream's contiguous segments
  into periods in Postgres, so the rows it reads grow with recording gaps,
  not with days. Over 100,000 periods it returns 400 rather than a partial
  coverage.
- A request without `summary=1` lists every segment. It counts them first and
  returns 400 over 50,000, before fetching any.
- A refused summary request still returns `available_instruments`, from one
  query capped at 10,000 markets, so the exchange filter can narrow it. A
  refused request without `summary=1` returns no options: it costs only its
  count, and `summary=1` lists them. Past 10,000 markets the options are
  left out with a warning.
- Hourly stats returns 400 rather than a partial range over 10,000 rows.
- A client sees the message of a request it got wrong; any other error is
  logged in the function log and returned as a generic message.

## Hourly stats date ranges

The Stats page defaults to yesterday in UTC. Start and end dates are inclusive.
Use the date arrows to move one date, or the range arrows to move both dates.
After typing dates, select Refresh to load the range.

`/api/hourly-stats?instrument=KURU1.MONUSDC&start=2026-06-19&end=2026-06-21`
returns rows in date and hour order. The old `date` parameter still selects one
day. If the range has no data, the API selects the latest available day at or
before the requested end date. If there is no earlier data, it returns no rows.
With no `instrument`, or one it does not list, nothing is selected and no rows
are returned; the page asks you to select an instrument.

One chart shows hourly spreads for the $100, $1k, $10k, $25k, $50k, and $100k thresholds.
The vertical scale is 0–100 bps. Values above 100 bps are outside the chart,
but remain in the table and tooltips. Move the pointer over the chart to see all
six values for that hour. Keyboard users can select a chart with Tab and move
between hours with the arrow keys. Missing data appears as a gap.

Time ticks use 3-hour intervals for one day, 6-hour intervals for two days,
12-hour intervals for three or four days, and 24-hour intervals for longer
ranges. Long charts scroll horizontally to keep the tick labels readable.

A second chart shows hourly notional traded as bars on the left axis and the
hourly start price as a line on the right axis. Both axes use round tick steps
of 1, 2, or 5 times a power of ten. The notional axis starts at zero; the price
axis follows the available price range. Hover or use the arrow keys to see both
values for an hour. Missing prices leave gaps in the line.

The hourly table defaults to 100 rows per page. Use Rows per page and the
Previous/Next buttons to navigate. Charts and summary totals always use the full
selected date range. Loading a range or changing page size returns to page one.
Press Ctrl-K or ⌘K to focus the Stats search bar. Type parts of the
instrument ID in any order. Use the arrow keys and Enter to select a match,
or click it. Escape removes focus and keeps the current instrument.

Use the download icon beside the pagination controls to export all hourly rows
in the selected range as CSV, including the instrument and unformatted numeric
values. The export includes all pages.

Availability uses the same 60-day date grid and 15-day navigation as Stats.
Select two dates to set an inclusive range, or use the start/end minus and plus
buttons. Dates without data remain selectable and are not greyed out. Future
dates remain disabled.
