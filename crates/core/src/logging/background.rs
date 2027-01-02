//! Writes log lines on a thread of their own, so that a slow stderr, such as a
//! pipe whose reader has stalled, never holds up the thread that logs.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, SyncSender, TrySendError, channel, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

/// Lines waiting to be written. Enough for a burst; only a stalled stderr fills
/// it, and then new lines are dropped and counted.
const QUEUE_LINES: usize = 4096;

/// How long a stopping process waits for its last lines. A stalled stderr must
/// not keep it from exiting.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

enum Message {
    Line(String),
    /// Run on the writer thread.
    Run(fn()),
    /// Answer once every line before this one is written.
    Flush(Sender<()>),
}

/// The queue into a writer thread, which stops once every clone is dropped.
#[derive(Clone)]
pub(super) struct Queue {
    messages: SyncSender<Message>,
    dropped: Arc<AtomicU64>,
}

impl Queue {
    /// Start a thread that passes each line to `write`, and the number of lines
    /// dropped, if any were, to `report_dropped`.
    pub(super) fn start(
        write: impl Fn(String) + Send + 'static,
        report_dropped: impl Fn(u64) + Send + 'static,
    ) -> std::io::Result<Self> {
        Self::with_capacity(QUEUE_LINES, write, report_dropped)
    }

    fn with_capacity(
        capacity: usize,
        write: impl Fn(String) + Send + 'static,
        report_dropped: impl Fn(u64) + Send + 'static,
    ) -> std::io::Result<Self> {
        let (messages, waiting) = sync_channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&dropped);
        thread::Builder::new()
            .name("log-writer".to_owned())
            .spawn(move || write_lines(&waiting, &counter, write, report_dropped))?;
        Ok(Self { messages, dropped })
    }

    /// Queue `line` without waiting, or count it dropped.
    pub(super) fn push(&self, line: String) {
        if let Err(TrySendError::Full(_)) = self.messages.try_send(Message::Line(line)) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Run `f` on the writer thread, after the lines already queued.
    pub(super) fn run(&self, f: fn()) {
        // Fails only once the thread is gone, and then there is nothing to do.
        let _ = self.messages.send(Message::Run(f));
    }

    /// Wait until the lines queued so far are written, for at most `timeout`.
    fn flush(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let (done, written) = channel();
        let mut message = Message::Flush(done);
        // A full queue has no room for the request until a line is written.
        while let Err(TrySendError::Full(unsent)) = self.messages.try_send(message) {
            if Instant::now() >= deadline {
                return;
            }
            message = unsent;
            thread::sleep(Duration::from_millis(1));
        }
        let _ = written.recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

fn write_lines(
    waiting: &Receiver<Message>,
    dropped: &AtomicU64,
    write: impl Fn(String),
    report_dropped: impl Fn(u64),
) {
    for message in waiting {
        let mut flushed = None;
        match message {
            Message::Line(line) => write(line),
            Message::Run(f) => f(),
            Message::Flush(done) => flushed = Some(done),
        }
        let count = dropped.swap(0, Ordering::Relaxed);
        if count > 0 {
            report_dropped(count);
        }
        // Last, as the process may exit on the answer.
        if let Some(done) = flushed {
            let _ = done.send(());
        }
    }
}

/// Writes the lines still queued when dropped. Keep it until the process is
/// about to exit.
#[must_use = "dropping this at once leaves the last lines before an exit unwritten"]
pub struct FlushOnDrop(pub(super) Option<Queue>);

impl FlushOnDrop {
    /// Write the lines queued so far, waiting at most a second. Call it before
    /// logging a line that must not be lost: a full queue would drop it.
    pub fn flush(&self) {
        if let Some(queue) = &self.0 {
            queue.flush(FLUSH_TIMEOUT);
        }
    }
}

impl Drop for FlushOnDrop {
    fn drop(&mut self) {
        self.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    type Written = Arc<Mutex<Vec<String>>>;

    /// A queue of `capacity` whose writer records what it is given. Before each
    /// line it says it has one, on the receiver, and waits for a permit.
    fn queue(capacity: usize) -> (Queue, Receiver<()>, Sender<()>, Written) {
        let written = Written::default();
        let (holding, held) = channel();
        let (permit, permits) = channel();
        let (lines, reports) = (Arc::clone(&written), Arc::clone(&written));
        let queue = Queue::with_capacity(
            capacity,
            move |line| {
                let _ = holding.send(());
                // An error means the test is over.
                if permits.recv().is_ok() {
                    lines.lock().unwrap().push(line);
                }
            },
            move |count| reports.lock().unwrap().push(format!("dropped {count}")),
        )
        .unwrap();
        (queue, held, permit, written)
    }

    #[test]
    fn a_flush_waits_for_every_line_in_order() {
        let (queue, _held, permit, written) = queue(8);
        for line in ["one", "two", "three"] {
            queue.push(line.to_owned());
        }
        let writer = thread::spawn(move || {
            for _ in 0..3 {
                thread::sleep(Duration::from_millis(10));
                permit.send(()).unwrap();
            }
            permit
        });
        queue.flush(Duration::from_secs(10));
        assert_eq!(*written.lock().unwrap(), ["one", "two", "three"]);
        writer.join().unwrap();
    }

    /// A stalled writer costs the logging thread lines, never time, and it says
    /// how many once it recovers.
    #[test]
    fn a_stalled_writer_drops_lines_and_reports_how_many() {
        let (queue, held, permit, written) = queue(2);
        queue.push("first".to_owned());
        held.recv().unwrap();
        // The writer is stuck on `first`, so the queue keeps the next two.
        for line in ["second", "third", "lost", "lost", "lost"] {
            queue.push(line.to_owned());
        }
        for _ in 0..3 {
            permit.send(()).unwrap();
        }
        queue.flush(Duration::from_secs(10));
        assert_eq!(
            *written.lock().unwrap(),
            ["first", "dropped 3", "second", "third"]
        );
    }

    /// The line that says why a recorder stopped must survive a burst before it.
    #[test]
    fn a_flush_makes_room_for_the_next_line() {
        let (queue, held, permit, written) = queue(2);
        queue.push("first".to_owned());
        held.recv().unwrap();
        // The writer is stuck on `first`, so these fill the queue.
        for line in ["second", "third"] {
            queue.push(line.to_owned());
        }
        for _ in 0..4 {
            permit.send(()).unwrap();
        }
        let flush = FlushOnDrop(Some(queue.clone()));
        flush.flush();
        queue.push("why it stopped".to_owned());
        drop(flush);
        assert_eq!(
            *written.lock().unwrap(),
            ["first", "second", "third", "why it stopped"]
        );
    }

    /// The process may exit as soon as a flush returns.
    #[test]
    fn a_flush_waits_for_the_last_report_of_dropped_lines() {
        let (slow, reported) = (Duration::from_millis(50), Written::default());
        let reports = Arc::clone(&reported);
        let report = move |count| {
            thread::sleep(slow);
            reports.lock().unwrap().push(format!("dropped {count}"));
        };
        let queue = Queue::with_capacity(1, |_| (), report).unwrap();
        queue.dropped.fetch_add(2, Ordering::Relaxed);
        queue.flush(Duration::from_secs(10));
        assert_eq!(*reported.lock().unwrap(), ["dropped 2"]);
    }

    #[test]
    fn a_flush_gives_up_on_a_stalled_writer() {
        for capacity in [1, 8] {
            let (queue, _held, _permit, written) = queue(capacity);
            for _ in 0..4 {
                queue.push("stuck".to_owned());
            }
            let started = Instant::now();
            queue.flush(Duration::from_millis(50));
            assert!(started.elapsed() >= Duration::from_millis(50));
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(written.lock().unwrap().is_empty());
        }
    }
}
