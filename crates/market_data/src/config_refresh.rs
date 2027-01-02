use anyhow::{Context, Result};
use std::{
    env, fs,
    future::{self, Future},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::{
    sync::mpsc::{self, UnboundedReceiver},
    time::{self, Instant},
};

const DEFAULT_REFRESH_SECONDS: u64 = 60;

/// The configs [`spawn_config_watcher`] sends as its file changes, if it watches one.
pub(crate) type ConfigRefresh<T> = Option<UnboundedReceiver<T>>;

pub fn spawn_config_watcher<T, F, Fut>(
    config_env_keys: &'static [&'static str],
    load: F,
) -> Result<Option<UnboundedReceiver<T>>>
where
    T: Send + 'static,
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send,
{
    let Some(interval) = refresh_interval_from_env()? else {
        return Ok(None);
    };
    let Some(path) = config_path_from_env(config_env_keys) else {
        return Ok(None);
    };

    let last_fingerprint = match file_fingerprint(&path) {
        Ok(fingerprint) => Some(fingerprint),
        Err(error) => {
            crate::events::config_stat_failed(&path, &error);
            None
        }
    };

    let (sender, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        watch_config_file(path, interval, load, sender, last_fingerprint).await;
    });
    Ok(Some(receiver))
}

pub async fn recv_refresh<T>(receiver: &mut Option<UnboundedReceiver<T>>) -> Option<T> {
    if let Some(receiver) = receiver {
        receiver.recv().await
    } else {
        future::pending::<Option<T>>().await
    }
}

async fn watch_config_file<T, F, Fut>(
    path: PathBuf,
    interval: Duration,
    mut load: F,
    sender: mpsc::UnboundedSender<T>,
    mut last_fingerprint: Option<FileFingerprint>,
) where
    T: Send + 'static,
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send,
{
    let mut tick = time::interval_at(Instant::now() + interval, interval);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let fingerprint = match file_fingerprint(&path) {
            Ok(fingerprint) => fingerprint,
            Err(error) => {
                crate::events::config_stat_failed(&path, &error);
                continue;
            }
        };
        if last_fingerprint
            .as_ref()
            .map(|last| *last == fingerprint)
            .unwrap_or(false)
        {
            continue;
        }

        match load().await {
            Ok(value) => {
                last_fingerprint = Some(fingerprint);
                if sender.send(value).is_err() {
                    break;
                }
            }
            Err(error) => {
                crate::events::config_refresh_failed(&path, &error);
            }
        }
    }
}

fn refresh_interval_from_env() -> Result<Option<Duration>> {
    let seconds = env::var("MARKET_DATA_CONFIG_REFRESH_SECONDS")
        .or_else(|_| env::var("CONFIG_REFRESH_SECONDS"))
        .ok()
        .map(|value| {
            value
                .parse::<u64>()
                .context("invalid MARKET_DATA_CONFIG_REFRESH_SECONDS")
        })
        .transpose()?
        .unwrap_or(DEFAULT_REFRESH_SECONDS);

    Ok((seconds != 0).then(|| Duration::from_secs(seconds)))
}

fn config_path_from_env(keys: &[&str]) -> Option<PathBuf> {
    keys.iter()
        .find_map(|key| env::var(key).ok())
        .map(PathBuf::from)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileFingerprint {
    modified: Option<SystemTime>,
    len: u64,
}

fn file_fingerprint(path: &Path) -> Result<FileFingerprint> {
    let metadata =
        fs::metadata(path).with_context(|| format!("failed to stat {}", path.display()))?;
    Ok(FileFingerprint {
        modified: metadata.modified().ok(),
        len: metadata.len(),
    })
}
