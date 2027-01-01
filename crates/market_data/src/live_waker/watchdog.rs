//! Telling systemd that this process still runs, so that it restarts one that
//! hangs (`WatchdogSec` in the unit).
use anyhow::{Context, Result, ensure};
use std::{
    os::unix::net::UnixDatagram,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub(super) struct Watchdog {
    socket: UnixDatagram,
    /// Where systemd listens. Named with every message, since systemd replaces
    /// the socket there when it restarts itself.
    path: PathBuf,
    every: Duration,
    due_at: Instant,
}

impl Watchdog {
    /// The one systemd asked for, if it did.
    pub(super) fn from_env() -> Result<Option<Self>> {
        let (Ok(path), Ok(limit)) = (
            std::env::var("NOTIFY_SOCKET"),
            std::env::var("WATCHDOG_USEC"),
        ) else {
            return Ok(None);
        };
        // `@` marks a name outside the filesystem, which systemd gives only
        // in some containers.
        ensure!(
            path.starts_with('/'),
            "NOTIFY_SOCKET={path}: expected a path"
        );
        let limit = limit
            .parse()
            .map(Duration::from_micros)
            .with_context(|| format!("WATCHDOG_USEC={limit}"))?;
        Self::new(Path::new(&path), limit).map(Some)
    }

    /// Tells `path` often enough for a process that may be silent for `limit`.
    pub(super) fn new(path: &Path, limit: Duration) -> Result<Self> {
        let socket = UnixDatagram::unbound().context("failed to create the watchdog's socket")?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            path: path.to_owned(),
            // Leaves room for a few that do not arrive.
            every: limit / 5,
            due_at: Instant::now(),
        })
    }

    /// Say that this process runs, if it is time to.
    pub(super) fn tend(&mut self, now: Instant) {
        if now >= self.due_at {
            self.due_at = now + self.every;
            // The next one makes up for a failure.
            let _ = self.socket.send_to(b"WATCHDOG=1", &self.path);
        }
    }
}
