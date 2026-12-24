//! Phoenix Eternal historical Parquet (`history/v1/`) -> Monte Avro backfill.

mod backfill;
mod history_client;
mod parquet_reader;
#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    backfill::run_backfill_from_env().await
}
