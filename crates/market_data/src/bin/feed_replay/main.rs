mod book;
mod cli;
mod delays;
mod filter;
mod formatting;
mod output;
mod replay;
mod time;
mod update;

use anyhow::Result;
use cli::Args;
use replay::FeedReplay;
use std::env;

fn main() -> Result<()> {
    monte_core::logging::init();
    dotenvy::dotenv().ok();
    let args = Args::parse(env::args().skip(1))?;
    FeedReplay::new(args)?.run()
}
