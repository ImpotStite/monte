//! A thread that makes and frees rings for the server thread. Filling a
//! ring's memory takes milliseconds, which sleeping readers would otherwise
//! wait for.
use crate::live_ring::RingWriter;
use anyhow::{Context, Result};
use std::{
    io::Write,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
};

enum Job {
    Make(PathBuf, u64),
    Free(Vec<Arc<RingWriter>>),
}

/// Dropping it waits for the thread, and frees a ring nobody collected.
pub(super) struct RingMaker {
    /// Taken on drop, which ends the thread.
    jobs: Option<mpsc::Sender<Job>>,
    made: mpsc::Receiver<Result<RingWriter>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl RingMaker {
    /// `make` makes a ring at a path, of a size in bytes. A byte on `wake` says that
    /// [`Self::made`] has something.
    pub(super) fn spawn(
        make: impl Fn(&Path, u64) -> Result<RingWriter> + Send + 'static,
        wake: UnixStream,
    ) -> Result<Self> {
        let (jobs, todo) = mpsc::channel();
        let (done, made) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("live-direct-mem".to_owned())
            .spawn(move || {
                crate::feed_thread::leave_feed_cpu();
                for job in todo {
                    match job {
                        Job::Make(path, bytes) => {
                            let _ = done.send(make(&path, bytes));
                            // A full socket already holds a wake.
                            let _ = (&wake).write(&[0]);
                        }
                        Job::Free(rings) => drop(rings),
                    }
                }
            })
            .context("failed to spawn the direct rings' thread")?;
        Ok(Self {
            jobs: Some(jobs),
            made,
            thread: Some(thread),
        })
    }

    /// Start making a ring of `bytes` at `path`.
    pub(super) fn make(&self, path: PathBuf, bytes: u64) {
        self.send(Job::Make(path, bytes));
    }

    /// Unmap rings and remove their files.
    pub(super) fn free(&self, rings: Vec<Arc<RingWriter>>) {
        self.send(Job::Free(rings));
    }

    /// The next ring [`Self::make`] asked for, or why there is none, once it
    /// is done.
    pub(super) fn made(&self) -> Option<Result<RingWriter>> {
        self.made.try_recv().ok()
    }

    fn send(&self, job: Job) {
        if let Some(jobs) = &self.jobs {
            // The thread runs until `jobs` is dropped.
            let _ = jobs.send(job);
        }
    }
}

impl Drop for RingMaker {
    fn drop(&mut self) {
        self.jobs = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
