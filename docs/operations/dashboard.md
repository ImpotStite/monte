# Dashboard

The Data Dashboard (`data-dashboard/`) shows market-data availability and
hourly market stats. For local development, see
[data-dashboard/README.md](../../data-dashboard/README.md).

## Pages And Data Sources

| Page | Shows | Reads | Filled by |
| --- | --- | --- | --- |
| `/` | Every recorded instrument, and whether it has data from the last 24 hours | `market_data_segments` (segment index) | Spool ingestion |
| `/instrument?id=…` | One instrument's recording history in each colo | `market_data_segments` | Spool ingestion |
| `/coverage` | Market-data availability over chosen dates | `market_data_segments` (segment index) | Spool ingestion |
| `/stats` | Hourly market stats | `hourly_market_stats` | The [market stats](market-stats.md) job |

- All APIs read Postgres/Neon through `DATABASE_URL`.
- The instruments and availability APIs have no object-storage fallback.

## Environment

Set this in the repository `.env` for local use, or in Vercel for deployment:

```dotenv
DATABASE_URL=postgresql://user:password@host/db?sslmode=require
# Optional table overrides:
MARKET_DATA_SEGMENTS_TABLE=market_data_segments
MARKET_STATS_TABLE=hourly_market_stats
```

- The dashboard needs no S3 credentials. Recording and upload services keep
  their own environment settings.
- Use the same database for those services and the dashboard.
- For Vercel, set the Root Directory to `data-dashboard` and redeploy after
  changing environment variables.
