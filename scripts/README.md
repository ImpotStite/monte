# Scripts

Keep Python and shell entrypoints organized under topic folders. Do not add
Python scripts directly under `scripts/`; choose the folder that matches the
operator workflow.

## Layout

- `market_data/` - catalog, segment index, backfill, sync, and market stats
  commands. Most entry points delegate to `src/monte`.
- `signal_sampling/` - replay, signal sampling research, and Signal Viewer
  helpers.
- `simulation/` - checks on the strategy simulator, and gas prices for it.
- `deployment/` - host and service deployment helpers.
- `notebooks/` - notebook server helpers.
- `research/` - checked-in research workflows and small artifacts that are
  useful for reproducing strategy construction.

## Entrypoints

Keep these direct entrypoints working:

- `scripts/deployment/hosts.py`
- `scripts/deployment/services.py`
- `scripts/signal_sampling/historical_dispatch.py`
- `scripts/signal_sampling/historical_research.py`
- `scripts/market_data/backfill.py`
- `scripts/market_data/catalog.py`
- `scripts/market_data/metadata_db.py`
- `scripts/market_data/check_instrument_metadata.py`
- `scripts/market_data/fixture.py`
- `scripts/market_data/sync.py`
- `scripts/market_data/hourly_market_stats.py`
- `scripts/market_data/hourly_market_stats_db.py`
- `scripts/market_data/hourly_spread.py`
- `scripts/notebooks/start_notebook_server.sh`
- `scripts/research/kuru_xaut0usdc/fit_kuru_xaut0usdc_valuation.py`
- `scripts/research/kuru_xaut0usdc/run_kuru_xaut0usdc_sims.py`
- `scripts/signal_sampling/signal_viewer_sim.py`
- `scripts/simulation/fuzz_batch_isolation.py`
- `scripts/simulation/gas_prices.py`
