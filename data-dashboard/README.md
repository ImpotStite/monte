# Data Dashboard

Vercel app for segment availability (from the segment index) and hourly
market stats. The availability page is served from `/` and `/coverage`;
the hourly stats page is served from `/stats`.

Both dashboard APIs always use Postgres/Neon through one required variable:
`DATABASE_URL`. Availability reads `market_data_segments`; Stats
reads `hourly_market_stats`. There is no object-storage or alternate-URL fallback.
The connection URL stays on the server and is never sent to the browser.

The Availability page shows one recording location (colo) at a time. Use
the **Colo** selector to switch locations while keeping the date range and
market filters. It lists all locations in the segment index, including those
without data for the selected dates. A link such as `/?colo=tok` overrides
the deployment default. Both valid links and the default work even when
the list is unavailable or a new location has yet to appear in it.

Both pages have a light/dark toggle (the moon in the top right). The choice
is saved in the browser's `localStorage` and shared by both pages.

The hourly stats table is keyed by `(instrument, date, hour)` and includes trade
counts, base/notional volume, aggressor-side buy/sell notional,
`avg_bbo_spread_bps`, fixed-notional depth-spread bps, start/min/max trade
price, and packet/update counts.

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

Both APIs are public. Each serves at most 92 days per request (the page's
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
The update time is shown beside the filters, and the instrument selector is
sized to the longest available instrument name with extra space.

Use the download icon beside the pagination controls to export all hourly rows
in the selected range as CSV, including the instrument and unformatted numeric
values. The export includes all pages.

Availability uses the same 60-day date grid and 15-day navigation as Stats.
Select two dates to set an inclusive range, or use the start/end minus and plus
buttons. Dates without data remain selectable and are not greyed out. Future
dates remain disabled.
