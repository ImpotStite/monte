mod apply;
mod config;
mod control;
mod http;
mod nats;
mod state;
mod strategy_history;
mod strategy_log;
mod trades;
mod ui;

use anyhow::Result;
use config::{ViewerConfig, usage};
use http::serve_http;
use nats::{discovery_nats_worker, nats_worker, strategy_nats_worker};
use state::SharedState;
use std::{env, thread};

fn main() -> Result<()> {
    monte_core::logging::init();
    let config = ViewerConfig::from_env_and_args(env::args().skip(1))?;
    if config.show_help {
        println!("{}", usage());
        return Ok(());
    }
    println!("{}", monte_core::startup_line!());

    let shared = SharedState::new(config.clone());
    let worker_state = shared.clone();
    let worker_config = config.clone();
    thread::spawn(move || nats_worker(worker_config, worker_state));
    let strategy_worker_state = shared.clone();
    let strategy_worker_config = config.clone();
    thread::spawn(move || strategy_nats_worker(strategy_worker_config, strategy_worker_state));
    let discovery_state = shared.clone();
    let discovery_config = config.clone();
    thread::spawn(move || discovery_nats_worker(discovery_config, discovery_state));

    serve_http(config, shared)
}

#[cfg(test)]
mod message_cost;
#[cfg(test)]
mod tests;
