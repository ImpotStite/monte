//! Market data recording, persistence, and replay.
//!
//! Exchange-specific writers live in their own modules. Shared on-disk
//! contracts should stay exchange-agnostic at the crate boundary so additional
//! exchanges can be added without changing Strategy Runner or Signal Sampling
//! consumers.

pub mod aftermath_perps;
pub mod archive_lock;
pub mod arcus;
pub mod aster;
pub mod atlas;
mod avro_decode;
pub mod avro_files;
mod background_avro_writer;
pub mod based;
mod bbo_overlay;
pub mod binance;
pub mod bitget;
pub mod bulk;
pub mod bullet;
pub mod bybit;
pub mod cdc;
pub mod clickhouse;
mod clmm;
pub mod coinbase;
pub mod config_refresh;
pub mod crystal;
pub mod databento;
pub mod diagnostics;
pub mod edgex;
mod events;
pub use events::recorder_failed;
mod evm_abi;
pub mod evm_rpc;
pub mod extended;
mod extended_merger;
pub mod feed_thread;
pub mod funding;
pub mod gate;
pub mod generic_archive;
pub mod gum;
pub mod hellotrade;
pub mod hyperliquid;
pub mod instrument_list;
pub mod instrument_metadata;
pub mod kraken;
pub mod kucoin;
pub mod kuru;
pub mod kuru2;
#[cfg(test)]
mod latency_bench;
mod level_events;
pub mod lighter;
mod lighter_merger;
pub mod live_consume;
pub mod live_publish;
mod live_ring;
pub mod live_waker;
mod local_book;
mod merged_book;
pub mod monad_blocks;
pub use monte_core::nats_auth;
pub mod kalshi;
pub mod okx;
mod okx_book_merger;
mod onchain;
pub mod ondo;
pub mod pendle;
pub mod pendle_lob;
pub mod phoenix;
pub mod polymarket;
pub mod process_lock;
pub mod pyth;
pub mod qfex;
mod quantity_scaling;
pub mod recorded_instruments;
pub mod recorder_common;
mod recorder_output;
mod recorder_websocket;
pub mod replay;
pub mod rotating_writer;
pub mod segment_compaction;
mod sequenced_obu;
pub mod slipstream;
mod stale_orders;
pub mod sui_bcs;
pub mod sui_onchain;
pub mod tardis;
#[cfg(test)]
mod test_env;
mod thread_priority;
mod trade_order;
pub mod travix;
pub mod univ3;
pub mod univ4;
pub mod upbit;
mod windowed_book;
