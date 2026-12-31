//! Keeps an SSH tunnel to the LiveViewer backend open for as long as the app
//! runs, using the system `ssh` so `~/.ssh/config` (ProxyJump, keys, the
//! agent and the keychain) applies exactly as it does in a terminal.

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::settings::Settings;

/// Waits between attempts after the tunnel drops or fails to open.
const RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
];
/// How long ssh gets to log in and open the forward before it is restarted.
const OPEN_TIMEOUT: Duration = Duration::from_secs(25);
const POLL: Duration = Duration::from_millis(200);

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Phase {
    /// No host chosen yet.
    Unset,
    Connecting,
    Up,
    Down,
    /// `MONTE_BACKEND` points at a backend directly; no tunnel.
    Direct,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub phase: Phase,
    pub host: String,
    /// The last thing ssh said when it failed, or the direct backend address.
    pub detail: String,
    /// Seconds until the next attempt, while down.
    pub retry_in: Option<u64>,
}

struct Inner {
    settings: Settings,
    /// Bumped on every settings change, so a running tunnel knows to restart.
    generation: u64,
    backend: Option<SocketAddr>,
    status: Status,
    child: Option<Child>,
    stopping: bool,
}

#[derive(Clone)]
pub struct Tunnel {
    inner: Arc<(Mutex<Inner>, Condvar)>,
}

impl Tunnel {
    /// A tunnel that follows `settings`, or a fixed backend when `direct` is given.
    pub fn start(settings: Settings, direct: Option<SocketAddr>) -> Tunnel {
        let phase = match (&direct, settings.ssh_host.is_empty()) {
            (Some(_), _) => Phase::Direct,
            (None, true) => Phase::Unset,
            (None, false) => Phase::Connecting,
        };
        let tunnel = Tunnel {
            inner: Arc::new((
                Mutex::new(Inner {
                    status: Status {
                        phase,
                        host: settings.ssh_host.clone(),
                        detail: direct.map(|addr| addr.to_string()).unwrap_or_default(),
                        retry_in: None,
                    },
                    settings,
                    generation: 0,
                    backend: direct,
                    child: None,
                    stopping: false,
                }),
                Condvar::new(),
            )),
        };
        if direct.is_none() {
            let supervisor = tunnel.clone();
            thread::spawn(move || supervisor.supervise());
        }
        tunnel
    }

    /// Where API requests go right now, if anywhere.
    pub fn backend_for(&self, generation: u64) -> Option<SocketAddr> {
        let inner = self.inner.0.lock().unwrap();
        if generation == inner.generation { inner.backend } else { None }
    }

    /// The page and all its requests belong to one configuration. Only an
    /// opaque storage partition crosses the boundary into the page.
    pub fn identity(&self) -> (u64, u64) {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let inner = self.inner.0.lock().unwrap();
        let mut key = DefaultHasher::new();
        if inner.status.phase == Phase::Direct {
            inner.backend.hash(&mut key);
        } else {
            inner.settings.ssh_host.hash(&mut key);
            inner.settings.remote_port.hash(&mut key);
        }
        (inner.generation, key.finish())
    }

    pub fn status(&self) -> Status {
        self.inner.0.lock().unwrap().status.clone()
    }

    pub fn settings(&self) -> Settings {
        self.inner.0.lock().unwrap().settings.clone()
    }

    pub fn is_direct(&self) -> bool {
        self.status().phase == Phase::Direct
    }

    /// Switches to new settings: the current tunnel closes and a new one opens now.
    pub fn update(&self, settings: Settings) {
        let (lock, wake) = &*self.inner;
        let mut inner = lock.lock().unwrap();
        inner.status.host = settings.ssh_host.clone();
        inner.settings = settings;
        inner.generation += 1;
        if let Some(mut child) = inner.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        inner.backend = None;
        wake.notify_all();
    }

    /// Closes the tunnel for good, when the app quits.
    pub fn stop(&self) {
        let (lock, wake) = &*self.inner;
        let mut inner = lock.lock().unwrap();
        inner.stopping = true;
        if let Some(mut child) = inner.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        wake.notify_all();
    }

    fn set_status(&self, phase: Phase, detail: String, retry_in: Option<u64>) {
        let mut inner = self.inner.0.lock().unwrap();
        inner.status.phase = phase;
        inner.status.detail = detail;
        inner.status.retry_in = retry_in;
    }

    fn supervise(&self) {
        let (lock, wake) = &*self.inner;
        let mut attempt = 0usize;
        let mut last_generation = u64::MAX;
        loop {
            let (settings, generation) = {
                let mut inner = lock.lock().unwrap();
                while !inner.stopping && inner.settings.ssh_host.is_empty() {
                    inner.status.phase = Phase::Unset;
                    inner.status.detail.clear();
                    inner = wake.wait(inner).unwrap();
                }
                if inner.stopping {
                    return;
                }
                (inner.settings.clone(), inner.generation)
            };
            if generation != last_generation {
                attempt = 0;
                last_generation = generation;
            }

            let failure = self.run_once(&settings, generation);
            let delay = RETRY_DELAYS[attempt.min(RETRY_DELAYS.len() - 1)];
            attempt += 1;
            self.set_status(Phase::Down, failure, Some(delay.as_secs()));

            // Wait out the delay, unless the settings change or the app quits first.
            let deadline = Instant::now() + delay;
            let mut inner = lock.lock().unwrap();
            while !inner.stopping && inner.generation == generation {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                inner.status.retry_in = Some((deadline - now).as_secs() + 1);
                inner = wake
                    .wait_timeout(inner, (deadline - now).min(Duration::from_secs(1)))
                    .unwrap()
                    .0;
            }
            if inner.stopping {
                return;
            }
        }
    }

    /// Opens one tunnel and keeps it until it closes. Returns why it closed.
    fn run_once(&self, settings: &Settings, generation: u64) -> String {
        let local = match free_local_port() {
            Ok(port) => SocketAddr::from(([127, 0, 0, 1], port)),
            Err(error) => return format!("no free local port: {error}"),
        };
        self.set_status(Phase::Connecting, String::new(), None);
        let spawned = Command::new(ssh_program())
            .args(ssh_args(local.port(), settings))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match spawned {
            Ok(child) => child,
            Err(error) => return format!("could not start ssh: {error}"),
        };
        let said = Arc::new(Mutex::new(String::new()));
        if let Some(stderr) = child.stderr.take() {
            let said = said.clone();
            thread::spawn(move || {
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    let line = line.trim().to_string();
                    if !line.is_empty() {
                        *said.lock().unwrap() = line;
                    }
                }
            });
        }
        {
            let mut inner = self.inner.0.lock().unwrap();
            if inner.stopping || inner.generation != generation {
                let _ = child.kill();
                let _ = child.wait();
                return "settings changed".into();
            }
            inner.child = Some(child);
        }

        let opened_at = Instant::now();
        let mut up = false;
        loop {
            {
                let mut inner = self.inner.0.lock().unwrap();
                if inner.stopping || inner.generation != generation {
                    return "settings changed".into();
                }
                let Some(child) = inner.child.as_mut() else {
                    return "settings changed".into();
                };
                if let Ok(Some(exit)) = child.try_wait() {
                    inner.child = None;
                    inner.backend = None;
                    let said = said.lock().unwrap().clone();
                    return if said.is_empty() {
                        format!("ssh exited ({exit})")
                    } else {
                        said
                    };
                }
            }
            if !up {
                if TcpStream::connect_timeout(&local, POLL).is_ok() {
                    up = true;
                    let mut inner = self.inner.0.lock().unwrap();
                    if inner.generation == generation {
                        inner.backend = Some(local);
                        inner.status.phase = Phase::Up;
                        inner.status.detail.clear();
                        inner.status.retry_in = None;
                    }
                } else if opened_at.elapsed() > OPEN_TIMEOUT {
                    let mut inner = self.inner.0.lock().unwrap();
                    if let Some(mut child) = inner.child.take() {
                        let _ = child.kill();
                        let _ = child.wait();
                    }
                    let said = said.lock().unwrap().clone();
                    return if said.is_empty() {
                        "ssh did not open the tunnel in time".into()
                    } else {
                        said
                    };
                }
            }
            thread::sleep(POLL);
        }
    }
}

pub(crate) fn ssh_program() -> String {
    // Overridable so the supervisor can be exercised without a real server.
    std::env::var("MONTE_SSH").unwrap_or_else(|_| "/usr/bin/ssh".into())
}

/// The ssh command line. `BatchMode` makes it fail instead of waiting for a
/// password or a host-key answer that a window cannot give it.
pub fn ssh_args(local_port: u16, settings: &Settings) -> Vec<String> {
    vec![
        "-N".into(),
        "-T".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "ExitOnForwardFailure=yes".into(),
        "-o".into(),
        "ServerAliveInterval=10".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-L".into(),
        format!("127.0.0.1:{local_port}:127.0.0.1:{}", settings.remote_port),
        settings.ssh_host.clone(),
    ]
}

fn free_local_port() -> std::io::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_is_the_last_argument_and_the_forward_stays_on_loopback() {
        let args = ssh_args(
            40001,
            &Settings {
                ssh_host: "liveviewer".into(),
                remote_port: 8787,
            },
        );
        assert_eq!(args.last().unwrap(), "liveviewer");
        assert!(args.contains(&"127.0.0.1:40001:127.0.0.1:8787".to_string()));
        assert!(args.contains(&"BatchMode=yes".to_string()));
    }
}
