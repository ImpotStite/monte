use anyhow::{Context, Result, anyhow};
use apache_avro::types::Value;
use std::{
    sync::{Arc, OnceLock, mpsc},
    thread,
};

const BACKGROUND_WRITER_QUEUE_CAPACITY: usize = 65_536;

type WriterReply<T> = std::result::Result<T, String>;

pub(crate) trait BackgroundAvroWriterBackend: Send + 'static {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()>;
    fn close(&mut self) -> Result<()>;
    fn close_expired(&mut self, now_ns: i64) -> Result<()>;
}

/// A handle to a writer thread. The backend type only matters at spawn, so
/// the handle itself is not generic over it.
///
/// The thread that owns the handle reads the venue and publishes the live
/// stream, so nothing it calls while recording waits on the writer: appends
/// and rotation are queued, and the writer runs them in order. A failure is
/// kept in the queue, and the next append or rotation returns it. Only
/// `close` and drop, at the end of a run, wait for the writer.
pub(crate) struct BackgroundAvroWriter {
    queue: WriterQueue,
    handle: Option<thread::JoinHandle<()>>,
    /// Rows held back until [`Self::release`]: queued after the live stream
    /// publishes them, so waking the writer never comes first.
    held: Vec<WriterCommand>,
}

#[derive(Clone)]
pub(crate) struct WriterQueue {
    sender: mpsc::SyncSender<WriterCommand>,
    label: &'static str,
    failure: Arc<OnceLock<String>>,
}

impl WriterQueue {
    /// The writer's failure, if it has had one.
    fn check(&self) -> Result<()> {
        match self.failure.get() {
            Some(error) => Err(anyhow!("{} failed: {error}", self.label)),
            None => Ok(()),
        }
    }

    pub(crate) fn close_expired(&self, now_ns: i64) -> Result<()> {
        self.check()?;
        self.sender
            .send(WriterCommand::CloseExpired { now_ns })
            .with_context(|| format!("failed to queue rotation for {}", self.label))
    }
}

/// A row the writer thread builds itself, so the thread that queues it does
/// not pay for the `Value` tree.
type BuildRow = Box<dyn FnOnce() -> Value + Send + Sync>;

enum WriterCommand {
    Append {
        timestamp_ns: i64,
        value: Value,
    },
    AppendBuilt {
        timestamp_ns: i64,
        build: BuildRow,
    },
    Close {
        reply: mpsc::Sender<WriterReply<()>>,
    },
    CloseExpired {
        now_ns: i64,
    },
    Shutdown {
        reply: mpsc::Sender<WriterReply<()>>,
    },
}

impl BackgroundAvroWriter {
    pub(crate) fn spawn<W: BackgroundAvroWriterBackend>(
        label: &'static str,
        thread_name: impl Into<String>,
        writer: W,
    ) -> Result<Self> {
        let (sender, receiver) = mpsc::sync_channel(BACKGROUND_WRITER_QUEUE_CAPACITY);
        let failure = Arc::new(OnceLock::new());
        let reported = Arc::clone(&failure);
        let handle = thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                // Compression waits; the thread feeding it publishes.
                crate::feed_thread::leave_feed_cpu();
                crate::thread_priority::lower_current_thread_priority(label);
                background_writer_loop(writer, receiver, &reported)
            })
            .with_context(|| format!("failed to spawn {label}"))?;
        Ok(Self {
            queue: WriterQueue {
                sender,
                label,
                failure,
            },
            handle: Some(handle),
            held: Vec::new(),
        })
    }

    /// While disconnected the recorder has released all held rows. Keep a
    /// queue handle for rotation while the connection attempt borrows the app.
    pub(crate) fn rotation_queue(&self) -> WriterQueue {
        debug_assert!(self.held.is_empty());
        self.queue.clone()
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        self.queue.check()?;
        self.queue
            .sender
            .send(WriterCommand::Append {
                timestamp_ns,
                value,
            })
            .with_context(|| format!("failed to queue append for {}", self.queue.label))
    }

    /// Hold a row for [`Self::release`].
    pub(crate) fn hold(&mut self, timestamp_ns: i64, value: Value) {
        self.held.push(WriterCommand::Append {
            timestamp_ns,
            value,
        });
    }

    /// Hold a row for [`Self::release`], to be built on the writer thread
    /// from what `build` returns: a large row's `Value` tree costs as much as
    /// everything a recorder does before publishing.
    ///
    /// A recorder gathering one socket read's events into a live envelope
    /// holds their rows: queueing one wakes the writer thread, which would
    /// otherwise delay the envelope by that wakeup.
    pub(crate) fn hold_with(
        &mut self,
        timestamp_ns: i64,
        build: impl FnOnce() -> Value + Send + Sync + 'static,
    ) {
        self.held.push(WriterCommand::AppendBuilt {
            timestamp_ns,
            build: Box::new(build),
        });
    }

    /// Queue the held rows, in the order they were held.
    pub(crate) fn release(&mut self) -> Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        self.queue.check()?;
        for command in self.held.drain(..) {
            self.queue
                .sender
                .send(command)
                .with_context(|| format!("failed to queue append for {}", self.queue.label))?;
        }
        Ok(())
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        self.release()?;
        self.request(|reply| WriterCommand::Close { reply })
    }

    /// Queue rotation of any segment that has ended by `now_ns`. It does
    /// not wait: finalizing compresses the segment's last block.
    pub(crate) fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        // A held row belongs before any rotation queued after it.
        self.release()?;
        self.queue.close_expired(now_ns)
    }

    fn request<T>(
        &self,
        build_command: impl FnOnce(mpsc::Sender<WriterReply<T>>) -> WriterCommand,
    ) -> Result<T> {
        let (reply, response) = mpsc::channel();
        self.queue
            .sender
            .send(build_command(reply))
            .with_context(|| format!("failed to send command to {}", self.queue.label))?;
        response
            .recv()
            .with_context(|| format!("{} dropped command response", self.queue.label))?
            .map_err(|error| anyhow!(error))
    }
}

impl Drop for BackgroundAvroWriter {
    fn drop(&mut self) {
        let _ = self.release();
        let (reply, response) = mpsc::channel();
        if self
            .queue
            .sender
            .send(WriterCommand::Shutdown { reply })
            .is_ok()
        {
            let _ = response.recv();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn background_writer_loop<W: BackgroundAvroWriterBackend>(
    mut writer: W,
    receiver: mpsc::Receiver<WriterCommand>,
    failure: &OnceLock<String>,
) {
    let mut error: Option<String> = None;
    for command in receiver {
        match command {
            WriterCommand::Append {
                timestamp_ns,
                value,
            } => {
                if error.is_none()
                    && let Err(err) = writer.append(timestamp_ns, value)
                {
                    error = Some(format!("{err:#}"));
                }
            }
            WriterCommand::AppendBuilt {
                timestamp_ns,
                build,
            } => {
                if error.is_none()
                    && let Err(err) = writer.append(timestamp_ns, build())
                {
                    error = Some(format!("{err:#}"));
                }
            }
            WriterCommand::CloseExpired { now_ns } => {
                let _ = run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close_expired(now_ns)
                });
            }
            WriterCommand::Close { reply } => {
                let _ = reply.send(run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close()
                }));
            }
            WriterCommand::Shutdown { reply } => {
                let result = run_writer_command(&mut writer, &mut error, |writer| writer.close());
                let _ = reply.send(result);
                break;
            }
        }
        // The recording thread no longer waits on a reply to learn of a
        // failure; it reads this at its next append or rotation.
        if let Some(error) = &error {
            let _ = failure.set(error.clone());
        }
    }
    if error.is_none() {
        let _ = writer.close();
    }
}

fn run_writer_command<W: BackgroundAvroWriterBackend, T>(
    writer: &mut W,
    error: &mut Option<String>,
    command: impl FnOnce(&mut W) -> Result<T>,
) -> WriterReply<T> {
    if let Some(error) = error.clone() {
        return Err(error);
    }
    match command(writer) {
        Ok(value) => Ok(value),
        Err(err) => {
            let message = format!("{err:#}");
            *error = Some(message.clone());
            Err(message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// A backend that takes `rotate_for` to rotate and fails rotation from
    /// `fail_from_rotation` on, recording what it was asked to do.
    struct Backend {
        log: Arc<Mutex<Vec<String>>>,
        rotate_for: Duration,
        fail_from_rotation: usize,
        rotations: usize,
    }

    impl BackgroundAvroWriterBackend for Backend {
        fn append(&mut self, timestamp_ns: i64, _value: Value) -> Result<()> {
            self.log
                .lock()
                .unwrap()
                .push(format!("append {timestamp_ns}"));
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            self.log.lock().unwrap().push("close".to_string());
            Ok(())
        }
        fn close_expired(&mut self, now_ns: i64) -> Result<()> {
            thread::sleep(self.rotate_for);
            self.rotations += 1;
            if self.rotations >= self.fail_from_rotation {
                return Err(anyhow!("disk full"));
            }
            self.log.lock().unwrap().push(format!("rotate {now_ns}"));
            Ok(())
        }
    }

    fn spawn(
        rotate_for: Duration,
        fail_from_rotation: usize,
    ) -> (BackgroundAvroWriter, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let backend = Backend {
            log: Arc::clone(&log),
            rotate_for,
            fail_from_rotation,
            rotations: 0,
        };
        (
            BackgroundAvroWriter::spawn("test-writer", "test-writer", backend).unwrap(),
            log,
        )
    }

    /// No websocket frames arrive to surface the writer failure. The timer
    /// must run while a handshake is pending, without restarting that attempt.
    #[tokio::test]
    async fn a_stalled_reconnect_keeps_rotating_and_reports_writer_failures() {
        use crate::recorder_websocket::{RECONNECT_LIMIT_ENV, Session, record_connections};
        use tokio_tungstenite::tungstenite::Error as WsError;

        let _env = crate::test_env::env_guard(&[(RECONNECT_LIMIT_ENV, Some("3"))]);
        let (writer, _) = spawn(Duration::ZERO, 1);
        let steps = (
            async |attempts: &mut usize| -> Result<()> {
                *attempts += 1;
                if *attempts > 1 {
                    std::future::pending::<()>().await;
                }
                Ok(())
            },
            async |_: &mut usize, (), _: &mut (), _: Session<'_>| {
                Err(WsError::ConnectionClosed.into())
            },
            |_: &mut usize| Ok(vec![writer.rotation_queue()]),
        );
        let mut attempts = 0;
        let run = record_connections(
            crate::events::ConnectionLog::new("test"),
            Some(Duration::from_secs(5)),
            &mut attempts,
            (),
            steps,
        );
        let error = run.await.unwrap_err();
        assert!(error.to_string().contains("disk full"), "{error:#}");
        assert_eq!(attempts, 2);
    }

    /// Rotation is queued, not waited for, and runs in order with appends.
    #[test]
    fn rotation_does_not_wait_for_the_writer() {
        let (mut writer, log) = spawn(Duration::from_millis(300), usize::MAX);
        writer.append(1, Value::Null).unwrap();
        let started = Instant::now();
        writer.close_expired(2).unwrap();
        writer.close_expired(3).unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "rotation waited for the writer"
        );
        writer.append(4, Value::Null).unwrap();
        writer.close().unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            ["append 1", "rotate 2", "rotate 3", "append 4", "close"]
        );
    }

    /// Held rows are queued on release, in order, and always before a
    /// rotation queued after them.
    #[test]
    fn held_rows_go_out_on_release_and_before_rotation() {
        let (mut writer, log) = spawn(Duration::ZERO, usize::MAX);
        writer.hold(1, Value::Null);
        writer.hold_with(2, || Value::Null);
        thread::sleep(Duration::from_millis(50));
        assert!(log.lock().unwrap().is_empty(), "held, not queued");
        writer.release().unwrap();
        writer.hold(3, Value::Null);
        writer.close_expired(4).unwrap();
        writer.close().unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            ["append 1", "append 2", "append 3", "rotate 4", "close"]
        );
    }

    /// A rotation that fails is reported at the next append or rotation.
    #[test]
    fn a_failed_rotation_is_reported_on_the_next_call() {
        let (mut writer, _log) = spawn(Duration::ZERO, 1);
        writer.close_expired(1).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            match writer.append(2, Value::Null) {
                Err(error) => break error,
                Ok(()) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
                Ok(()) => panic!("the failed rotation was never reported"),
            }
        };
        assert!(format!("{error:#}").contains("disk full"), "{error:#}");
        assert!(writer.close_expired(3).is_err());
        assert!(writer.close().is_err());
    }
}
