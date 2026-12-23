//! Shared REST quota for one Aster archive, including supervisor restarts.
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

// Allow 110 full snapshots plus the listing, leaving headroom below 2,400.
const CAP: u32 = 2_201;
const WINDOW: Duration = Duration::from_secs(60);
pub(super) const LISTING: u32 = 1;
pub(super) const DEPTH: u32 = 20;

#[derive(Clone)]
pub(super) struct RestBudget {
    path: PathBuf,
    window: Arc<Mutex<Window>>,
    writer: Arc<AsyncMutex<()>>,
}

// Wall-clock timestamps survive process restarts. The archive lock gives
// this file a single writer. Never hold the window lock during file I/O.
#[derive(Default, Serialize, Deserialize)]
struct Window {
    sent: VecDeque<(SystemTime, u32)>,
    blocked_until: Option<SystemTime>,
}

impl Window {
    fn cooldown(&self, now: SystemTime) -> Option<Duration> {
        self.blocked_until
            .filter(|until| *until > now)?
            .duration_since(now)
            .ok()
    }

    fn reserve(&mut self, now: SystemTime, weight: u32) -> Option<Duration> {
        if let Some(wait) = self.cooldown(now) {
            return Some(wait);
        }
        self.sent
            .retain(|(t, _)| now.duration_since(*t).unwrap_or_default() < WINDOW);
        if self.sent.iter().map(|(_, w)| w).sum::<u32>() + weight > CAP {
            let oldest = self.sent[0].0;
            return Some(WINDOW.saturating_sub(now.duration_since(oldest).unwrap_or_default()));
        }
        self.sent.push_back((now, weight));
        None
    }

    fn pause(&mut self, until: SystemTime) {
        self.blocked_until = self.blocked_until.max(Some(until));
    }
}

impl RestBudget {
    pub(super) fn open(root: &Path) -> Result<Self> {
        let path = root.join(".rest-budget.json");
        let window: Window = match fs::read(&path) {
            Ok(data) => serde_json::from_slice(&data).context("invalid Aster REST budget")?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Window::default(),
            Err(err) => return Err(err.into()),
        };
        Ok(Self {
            path,
            window: Arc::new(Mutex::new(window)),
            writer: Arc::default(),
        })
    }

    // Transfer the guard to the blocking task so cancellation can't let an
    // older write race a newer one. Publish the reservation before sending.
    async fn save(&self, writer: OwnedMutexGuard<()>) -> Result<()> {
        let window = self.window.clone();
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _writer = writer;
            let data = serde_json::to_vec(&*window.lock().unwrap())?;
            let tmp = path.with_extension("tmp");
            fs::write(&tmp, data)?;
            fs::rename(tmp, path)?;
            Ok(())
        })
        .await?
        .context("saving Aster REST budget")
    }

    pub(super) async fn flush(&self) -> Result<()> {
        self.save(self.writer.clone().lock_owned().await).await
    }

    async fn pause(&self, until: SystemTime) -> Result<()> {
        // Publish the deadline before waiting behind queued reservations.
        self.window.lock().unwrap().pause(until);
        self.flush().await
    }

    async fn acquire(&self, weight: u32) -> Result<()> {
        loop {
            let writer = self.writer.clone().lock_owned().await;
            let wait = self
                .window
                .lock()
                .unwrap()
                .reserve(SystemTime::now(), weight);
            if let Some(wait) = wait {
                drop(writer);
                tokio::time::sleep(wait).await;
                continue;
            }
            self.save(writer).await?;
            // A response can impose a cooldown while the reservation is
            // being written. Keep that charge and re-reserve after the wait.
            let wait = self.window.lock().unwrap().cooldown(SystemTime::now());
            match wait {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Ok(()),
            }
        }
    }

    pub(super) async fn send(
        &self,
        request: reqwest::RequestBuilder,
        weight: u32,
    ) -> Result<reqwest::Response> {
        self.acquire(weight).await?;
        let response = request.send().await?;
        if matches!(response.status().as_u16(), 429 | 418) {
            let now = SystemTime::now();
            let until = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(retry_delay)
                .and_then(|delay| now.checked_add(delay))
                .unwrap_or(now + WINDOW);
            self.pause(until).await?;
        }
        Ok(response.error_for_status()?)
    }
}

fn retry_delay(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    date.signed_duration_since(chrono::Utc::now()).to_std().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_recorder_env;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn concurrent_throttles_cannot_shorten_a_pause() {
        let mut window = Window::default();
        let now = SystemTime::now();
        let until = now + retry_delay("90").unwrap();
        window.pause(until);
        window.pause(now + WINDOW);
        assert_eq!(
            window.reserve(now + WINDOW, LISTING),
            Some(Duration::from_secs(30))
        );
        assert_eq!(window.reserve(until, DEPTH), None);
        assert_eq!(window.sent.len(), 1);
    }

    #[tokio::test]
    async fn restart_and_retries_share_the_rolling_startup_quota() {
        let root = std::env::temp_dir().join(format!("aster-budget-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let initial = RestBudget::open(&root).unwrap();
        initial.acquire(LISTING).await.unwrap();
        for _ in 0..100 {
            initial.acquire(DEPTH).await.unwrap();
        }
        drop(initial);
        let restarted = RestBudget::open(&root).unwrap();
        let mut window = restarted.window.lock().unwrap();
        let start = window.sent.back().unwrap().0;
        let later = start + Duration::from_secs(5);
        assert_eq!(window.reserve(later, LISTING), None);
        for _ in 0..9 {
            assert_eq!(window.reserve(later, DEPTH), None);
        }
        assert!(window.reserve(later, DEPTH).is_some());
        for _ in 0..100 {
            assert_eq!(window.reserve(start + WINDOW, DEPTH), None);
        }
        assert_eq!(window.reserve(start + WINDOW, DEPTH), None);
        assert_eq!(
            window.reserve(start + WINDOW, DEPTH),
            Some(Duration::from_secs(5))
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn cooldown_preempts_queued_reservations_and_survives_task_cancellation() {
        let root = std::env::temp_dir().join(format!("aster-queued-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let budget = RestBudget::open(&root).unwrap();
        let writer = budget.writer.lock().await;
        // Queue the next request before the throttle handler gets to run.
        let mut queued = Box::pin(budget.acquire(DEPTH));
        assert!(futures_util::poll!(&mut queued).is_pending());
        let until = SystemTime::now() + WINDOW;
        let mut throttle = Box::pin(budget.pause(until));
        assert!(futures_util::poll!(&mut throttle).is_pending());
        drop(writer);
        assert!(futures_util::poll!(&mut queued).is_pending());
        assert!(budget.window.lock().unwrap().sent.is_empty());

        // Dropping the recorder's JoinSet can cancel the save on disconnect.
        drop(throttle);
        drop(queued);
        budget.flush().await.unwrap();
        let restarted = RestBudget::open(&root).unwrap();
        assert_eq!(restarted.window.lock().unwrap().blocked_until, Some(until));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cooldown_during_save_stops_an_already_reserved_request() {
        let root = std::env::temp_dir().join(format!("aster-saving-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let budget = RestBudget::open(&root).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            // Hold the sole file worker until the throttle has arrived.
            let (release, held) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || held.recv());
            let mut request = Box::pin(budget.acquire(DEPTH));
            assert!(futures_util::poll!(&mut request).is_pending());
            assert_eq!(budget.window.lock().unwrap().sent.len(), 1);
            let mut throttle = Box::pin(budget.pause(SystemTime::now() + WINDOW));
            assert!(futures_util::poll!(&mut throttle).is_pending());
            release.send(()).unwrap();
            worker.await.unwrap().unwrap();
            throttle.await.unwrap();
            // The original save has completed, but the request must still wait.
            assert!(futures_util::poll!(&mut request).is_pending());
        });
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn throttled_listing_blocks_both_endpoints_after_restart() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = runtime.spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let len = socket.read(&mut request).await.unwrap();
            assert!(request[..len].starts_with(b"GET /fapi/v3/exchangeInfo "));
            socket.write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 90\r\nContent-Length: 0\r\n\r\n").await.unwrap();
        });
        with_recorder_env(
            "aster-listing-throttle",
            &[serde_json::json!({"symbol":"BTCUSDT"})],
            &[("ASTER_REST_URL", Some(&url))],
            |root| {
                let result = crate::test_env::run_until_done(&runtime, crate::aster::run_from_env);
                assert!(result.unwrap_err().to_string().contains("429"));
                runtime.block_on(server).unwrap();
                let restarted = RestBudget::open(&root.join("market_data/aster")).unwrap();
                let mut window = restarted.window.lock().unwrap();
                let (sent, weight) = window.sent[0];
                assert_eq!(weight, LISTING);
                for cost in [LISTING, DEPTH] {
                    assert!(
                        window.reserve(sent + WINDOW, cost).unwrap() >= Duration::from_secs(30)
                    );
                }
            },
        );
    }
}
