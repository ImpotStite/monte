//! The thread a websocket recorder reads its venue and publishes on, and two
//! options that trade a core for latency.
//!
//! The recorder runs on a current-thread runtime, on the thread that calls
//! [`run`]: that thread polls epoll itself, so a message wakes it directly.
//!
//! - `MARKET_DATA_BUSY_POLL=1` keeps the thread from ever sleeping: a task
//!   that always yields makes the runtime poll epoll with no timeout, so a
//!   message is read as soon as it lands, without the wakeup from idle, and is
//!   processed on a warm core. The thread uses a whole core all the time,
//!   even while the venue is quiet. In the recorder latency benchmarks on a
//!   production host type it cut wire to receive from about 55-70 us to
//!   15-20 us at the median, and receive to publish from about 10-15 us to
//!   4-7 us.
//! - `MARKET_DATA_PIN_CPU=N` pins the thread to CPU `N`, so the scheduler
//!   cannot move a spinning thread. Every other thread of the recorder, the
//!   archive writers, the NATS connection, and tokio's blocking pool, moves
//!   off `N` as it starts, and the log writer, already running, moves then.
//!
//! Use them together, and keep the rest of the host off the core: see
//! `docs/operations/recorder-setup/README.md`.

use anyhow::{Context, Result, bail};
#[cfg(target_os = "linux")]
use std::sync::OnceLock;
use std::{env, future::Future};
use tokio::runtime::{Builder, Runtime};

pub const BUSY_POLL_ENV: &str = "MARKET_DATA_BUSY_POLL";
pub const PIN_CPU_ENV: &str = "MARKET_DATA_PIN_CPU";

/// What [`BUSY_POLL_ENV`] and [`PIN_CPU_ENV`] ask for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FeedThreadSettings {
    pub busy_poll: bool,
    pub pin_cpu: Option<usize>,
}

impl FeedThreadSettings {
    fn from_env() -> Result<Self> {
        Self::parse(
            env::var(BUSY_POLL_ENV).ok().as_deref(),
            env::var(PIN_CPU_ENV).ok().as_deref(),
        )
    }

    fn parse(busy_poll: Option<&str>, pin_cpu: Option<&str>) -> Result<Self> {
        let busy_poll = match busy_poll.map(|value| value.trim().to_ascii_lowercase()) {
            None => false,
            Some(value) => match value.as_str() {
                "" | "0" | "false" | "no" | "off" => false,
                "1" | "true" | "yes" | "on" => true,
                other => bail!("invalid {BUSY_POLL_ENV} {other:?}"),
            },
        };
        let pin_cpu = match pin_cpu.map(str::trim) {
            None | Some("") => None,
            Some(value) => Some(
                value
                    .parse::<usize>()
                    .with_context(|| format!("invalid {PIN_CPU_ENV} {value:?}"))?,
            ),
        };
        Ok(Self { busy_poll, pin_cpu })
    }
}

/// Run a websocket recorder: pin the calling thread if asked, then run
/// `recorder` on a current-thread runtime on it, busy polling if asked.
pub fn run<F>(recorder: F) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    monte_core::logging::warn_if_discarded();
    let settings = FeedThreadSettings::from_env()?;
    if let Some(cpu) = settings.pin_cpu {
        pin_feed_thread(cpu).with_context(|| format!("{PIN_CPU_ENV}={cpu}"))?;
        // It started before the pin, when every CPU was open to it.
        monte_core::logging::run_on_writer_thread(leave_feed_cpu);
        eprintln!("feed thread pinned to cpu {cpu}");
    }
    if settings.busy_poll {
        eprintln!("feed thread busy polling");
    }
    runtime(settings.busy_poll)
        .context("failed to build the recorder runtime")?
        .block_on(recorder)
}

/// The recorder's runtime: one thread, the caller's, plus tokio's blocking
/// pool, whose threads leave a pinned feed thread's CPU. With `busy_poll`
/// it never sleeps.
pub(crate) fn runtime(busy_poll: bool) -> std::io::Result<Runtime> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .on_thread_start(leave_feed_cpu)
        .build()?;
    if busy_poll {
        // A task that is always ready keeps the scheduler from parking: each
        // pass polls epoll with a zero timeout instead of waiting in it.
        runtime.spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
    }
    Ok(runtime)
}

/// Every CPU the process may use except the pinned feed thread's, once the
/// feed thread is pinned.
#[cfg(target_os = "linux")]
static OFF_FEED_CPU: OnceLock<libc::cpu_set_t> = OnceLock::new();

/// Move the calling thread off a pinned feed thread's CPU. A thread inherits
/// its creator's affinity, so every thread the recorder starts calls this
/// first; it does nothing unless the feed thread is pinned.
pub(crate) fn leave_feed_cpu() {
    #[cfg(target_os = "linux")]
    if let Some(set) = OFF_FEED_CPU.get() {
        if let Err(error) = set_current_thread_affinity(set) {
            eprintln!("could not move a thread off the feed thread's cpu: {error}");
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn pin_feed_thread(cpu: usize) -> Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        bail!("cpu {cpu} is out of range");
    }
    // SAFETY: `allowed` is a zeroed `cpu_set_t` the call fills, and pid 0
    // means the calling thread.
    let allowed = unsafe {
        let mut allowed: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut allowed) != 0 {
            return Err(std::io::Error::last_os_error()).context("sched_getaffinity");
        }
        allowed
    };
    // SAFETY: `cpu` is below CPU_SETSIZE, so in range for the set.
    if !unsafe { libc::CPU_ISSET(cpu, &allowed) } {
        bail!("cpu {cpu} is not one this process may run on");
    }
    let mut others = allowed;
    // SAFETY: as above.
    unsafe { libc::CPU_CLR(cpu, &mut others) };
    // SAFETY: reads a set the calls above initialized.
    if unsafe { libc::CPU_COUNT(&others) } == 0 {
        bail!("cpu {cpu} is the only one this process may run on");
    }
    if OFF_FEED_CPU.set(others).is_err() {
        bail!("the feed thread is already pinned");
    }
    // SAFETY: a zeroed set with `cpu`, in range, added.
    let only = unsafe {
        let mut only: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut only);
        only
    };
    set_current_thread_affinity(&only).context("sched_setaffinity")
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn pin_feed_thread(_cpu: usize) -> Result<()> {
    bail!("CPU pinning is only supported on Linux")
}

#[cfg(target_os = "linux")]
fn set_current_thread_affinity(set: &libc::cpu_set_t) -> std::io::Result<()> {
    // SAFETY: `set` is an initialized `cpu_set_t`, and pid 0 means the
    // calling thread.
    match unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), set) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_parse_flags_and_cpus() {
        assert_eq!(
            FeedThreadSettings::parse(None, None).unwrap(),
            FeedThreadSettings::default()
        );
        for on in ["1", "true", " YES ", "on"] {
            assert!(FeedThreadSettings::parse(Some(on), None).unwrap().busy_poll);
        }
        for off in ["", "0", "false", "No", "off"] {
            assert!(
                !FeedThreadSettings::parse(Some(off), None)
                    .unwrap()
                    .busy_poll
            );
        }
        assert!(FeedThreadSettings::parse(Some("spin"), None).is_err());
        assert_eq!(
            FeedThreadSettings::parse(None, Some(" 3 "))
                .unwrap()
                .pin_cpu,
            Some(3)
        );
        assert_eq!(
            FeedThreadSettings::parse(None, Some("")).unwrap().pin_cpu,
            None
        );
        assert!(FeedThreadSettings::parse(None, Some("-1")).is_err());
        assert!(FeedThreadSettings::parse(None, Some("two")).is_err());
    }

    /// The spinning task never starves the recorder: timers and sockets
    /// still run.
    #[test]
    fn a_busy_polling_runtime_still_runs_timers_and_io() {
        let runtime = runtime(true).unwrap();
        runtime.block_on(async {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (accepted, connected) =
                tokio::join!(listener.accept(), tokio::net::TcpStream::connect(address));
            accepted.unwrap();
            connected.unwrap();
        });
    }

    /// The pinned thread runs on its CPU alone; a thread that leaves it runs
    /// anywhere else.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_pinned_feed_thread_keeps_its_cpu_to_itself() {
        let affinity = || {
            // SAFETY: as in `pin_feed_thread`.
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set);
                (0..libc::CPU_SETSIZE as usize)
                    .filter(|cpu| libc::CPU_ISSET(*cpu, &set))
                    .collect::<Vec<_>>()
            }
        };
        let allowed = affinity();
        if allowed.len() < 2 {
            return;
        }
        let cpu = allowed[0];
        // Its own thread, so the test harness's threads keep their CPUs.
        std::thread::spawn(move || {
            pin_feed_thread(cpu).unwrap();
            assert_eq!(affinity(), vec![cpu]);
            let other = std::thread::spawn(move || {
                leave_feed_cpu();
                affinity()
            })
            .join()
            .unwrap();
            assert!(!other.contains(&cpu));
            assert_eq!(other.len(), allowed.len() - 1);
            assert!(pin_feed_thread(cpu).is_err(), "pinned once");
        })
        .join()
        .unwrap();
    }
}
