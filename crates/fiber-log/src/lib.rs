//! Structured service and invocation logs with console and file sinks.

mod record;
mod sink;

use std::{
    io::{self, IsTerminal},
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

pub use record::{Context, Stream, Trigger};
use record::{Entry, Run};
use sink::Sink;

const QUEUE_CAPACITY: usize = 512;
const OUTPUT_BYTES: usize = 64 * 1024;
const OUTPUT_RECORDS: usize = 256;
const CHUNK_BYTES: usize = 4096;

/// One bounded log writer, shared by the daemon and all its invocations.
#[derive(Clone)]
pub struct Logger {
    sender: mpsc::Sender<Command>,
    files: bool,
    dev_console: bool,
    active: Arc<Semaphore>,
}

enum Command {
    Start(Arc<Run>, Entry, Option<oneshot::Sender<io::Result<()>>>),
    Write(Option<Arc<Run>>, Entry),
    GuestOutput(Arc<Run>, Stream, Vec<u8>),
    Finish(Arc<Run>, Entry),
    HttpAccess {
        method: String,
        path: String,
        status: u16,
        elapsed: Duration,
    },
    Flush(oneshot::Sender<()>),
}

impl Logger {
    /// Start a writer that sends structured records to stderr.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the writer thread cannot be started.
    pub fn console() -> io::Result<Self> {
        Self::spawn(Sink::Console)
    }

    /// Start a stderr writer with concise runtime messages and guest output.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the writer thread cannot be started.
    pub fn dev_console() -> io::Result<Self> {
        Self::development_console(false)
    }

    /// Start a stderr writer with the same output as [`Self::dev_console`],
    /// plus detailed invocation diagnostics.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the writer thread cannot be started.
    pub fn verbose_dev_console() -> io::Result<Self> {
        Self::development_console(true)
    }

    fn development_console(verbose: bool) -> io::Result<Self> {
        let color = io::stderr().is_terminal()
            && std::env::var_os("NO_COLOR").is_none()
            && std::env::var_os("TERM").as_deref() != Some("dumb".as_ref());
        Self::spawn(Sink::dev_console(color, verbose))
    }

    /// Open the service log and create the directory for per-invocation files.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if setup fails or the writer thread cannot be started.
    pub fn files(directory: &Path) -> io::Result<Self> {
        Self::spawn(Sink::files(directory)?)
    }

    fn spawn(mut sink: Sink) -> io::Result<Self> {
        let files = matches!(sink, Sink::Files { .. });
        let dev_console = matches!(sink, Sink::DevConsole(_));
        let (sender, mut receiver) = mpsc::channel(QUEUE_CAPACITY);
        thread::Builder::new()
            .name("fiber-logs".into())
            .spawn(move || {
                while let Some(command) = receiver.blocking_recv() {
                    match command {
                        Command::Start(run, entry, ready) => {
                            let result = sink.start(&run, &entry);
                            if let Err(error) = &result {
                                sink.report_failure(Some(&run), error);
                            }
                            if let Some(ready) = ready {
                                let _ = ready.send(result);
                            }
                        }
                        Command::Write(run, entry) => {
                            if let Err(error) = sink.write(run.as_deref(), &entry) {
                                sink.report_failure(run.as_deref(), &error);
                            }
                        }
                        Command::GuestOutput(run, stream, bytes) => {
                            if let Err(error) = sink.guest_output(&run, stream, &bytes) {
                                sink.report_failure(Some(&run), &error);
                            }
                        }
                        Command::Finish(run, entry) => {
                            if let Err(error) = sink.finish(&run, &entry) {
                                sink.report_failure(Some(&run), &error);
                            }
                        }
                        Command::HttpAccess {
                            method,
                            path,
                            status,
                            elapsed,
                        } => {
                            if let Err(error) = sink.http_access(&method, &path, status, elapsed) {
                                sink.report_failure(None, &error);
                            }
                        }
                        Command::Flush(done) => {
                            let _ = done.send(());
                        }
                    }
                }
            })?;
        Ok(Self {
            sender,
            files,
            dev_console,
            active: Arc::new(Semaphore::new(QUEUE_CAPACITY / 2)),
        })
    }

    /// Whether the sink expects HTTP access summaries.
    pub fn summarizes_http(&self) -> bool {
        self.dev_console
    }

    /// Queue a concise HTTP access line if this is a development console.
    ///
    /// Pass the path without query parameters. This can wait for writer capacity.
    pub async fn http_access(&self, method: String, path: String, status: u16, elapsed: Duration) {
        if self.dev_console
            && self
                .sender
                .send(Command::HttpAccess {
                    method,
                    path,
                    status,
                    elapsed,
                })
                .await
                .is_err()
        {
            eprintln!("[fiber]: Log writer unavailable: HTTP request");
        }
    }

    /// Queue a service diagnostic with caller-supplied structured fields.
    ///
    /// This can wait for writer capacity. Sink failures are reported by the
    /// writer rather than returned to the caller.
    pub async fn service(&self, event: &'static str, fields: Value) {
        let entry = Entry::new("service", event, fields);
        if self.sender.send(Command::Write(None, entry)).await.is_err() {
            let prefix = if self.dev_console { "[fiber]: " } else { "" };
            eprintln!("{prefix}Log writer unavailable: {event}");
        }
    }

    /// Begin an invocation and reserve space for its completion record.
    ///
    /// A file writer writes the start record before returning the handle.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the writer is unavailable or cannot open and
    /// start the invocation file.
    pub async fn begin(&self, context: Context) -> io::Result<Invocation> {
        let active = self.active.clone().acquire_owned().await.map_err(closed)?;
        // Reserve space for completion even when the guest fills the queue.
        let finish = self.sender.clone().reserve_owned().await.map_err(closed)?;
        let start = self.sender.reserve().await.map_err(closed)?;
        let run = Arc::new(Run::new(context));
        let entry = Entry::new("runtime", "invocation_started", json!(&run.context.trigger));
        let (ready, started) = oneshot::channel();
        start.send(Command::Start(
            run.clone(),
            entry,
            self.files.then_some(ready),
        ));
        let mut invocation = Invocation {
            output: Output {
                sender: self.sender.clone(),
                run,
                budget: Arc::new(Mutex::new(Budget::default())),
                dev_console: self.dev_console,
            },
            started: Instant::now(),
            finish: Some(finish),
            _active: active,
        };
        if self.files
            && let Err(error) = started.await.map_err(closed)?
        {
            invocation.finish.take();
            return Err(error);
        }
        Ok(invocation)
    }

    /// Wait for records already submitted to the writer, such as during shutdown.
    ///
    /// This is a queue barrier, not a disk sync. Individual write failures are
    /// reported by the writer.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the writer cannot process the barrier.
    pub async fn flush(&self) -> io::Result<()> {
        let (done, drained) = oneshot::channel();
        self.sender
            .send(Command::Flush(done))
            .await
            .map_err(closed)?;
        drained.await.map_err(closed)
    }
}

fn closed(_: impl std::fmt::Debug) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "log writer unavailable")
}

/// A live invocation log. Dropping it without finishing records cancellation.
pub struct Invocation {
    output: Output,
    started: Instant,
    finish: Option<mpsc::OwnedPermit<Command>>,
    _active: OwnedSemaphorePermit,
}

impl Invocation {
    /// Get the guest output sink for this invocation.
    pub fn output(&self) -> Output {
        self.output.clone()
    }

    /// Submit the completion record and stop accepting guest output.
    pub fn finish(mut self, outcome: Value) {
        self.record_finish(outcome);
    }

    fn record_finish(&mut self, outcome: Value) {
        if let Some(permit) = self.finish.take() {
            let mut budget = self
                .output
                .budget
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            budget.finished = true;
            let entry = Entry::new(
                "runtime",
                "invocation_finished",
                json!({
                    "duration_ms": self.started.elapsed().as_millis() as u64,
                    "outcome": outcome,
                    "dropped_guest_bytes": budget.dropped,
                }),
            );
            permit.send(Command::Finish(self.output.run.clone(), entry));
        }
    }
}

impl Drop for Invocation {
    fn drop(&mut self) {
        if self.finish.is_some() {
            self.record_finish(json!({"kind": "cancelled"}));
        }
    }
}

#[derive(Debug, Default)]
struct Budget {
    bytes: usize,
    records: usize,
    dropped: usize,
    finished: bool,
}

/// Nonblocking guest output scoped to exactly one invocation.
#[derive(Clone, Debug)]
pub struct Output {
    sender: mpsc::Sender<Command>,
    run: Arc<Run>,
    budget: Arc<Mutex<Budget>>,
    dev_console: bool,
}

impl Output {
    /// Queue a stdout or stderr chunk without waiting for the writer.
    ///
    /// Output after completion is ignored. If the output budget or writer
    /// queue is exhausted, dropped bytes are counted in the completion record.
    pub fn write(&self, stream: Stream, bytes: &[u8]) {
        let mut budget = self
            .budget
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if budget.finished {
            return;
        }
        let mut remaining = bytes;
        while !remaining.is_empty()
            && budget.records < OUTPUT_RECORDS
            && budget.bytes < OUTPUT_BYTES
        {
            let len = remaining
                .len()
                .min(CHUNK_BYTES)
                .min(OUTPUT_BYTES - budget.bytes);
            let Ok(permit) = self.sender.try_reserve() else {
                break;
            };
            budget.records += 1;
            budget.bytes += len;
            let chunk = &remaining[..len];
            let command = if self.dev_console {
                Command::GuestOutput(self.run.clone(), stream, chunk.to_vec())
            } else {
                let fields = match std::str::from_utf8(chunk) {
                    Ok(text) => json!({"text": text}),
                    Err(_) => json!({"bytes": chunk}),
                };
                Command::Write(
                    Some(self.run.clone()),
                    Entry::new(stream.source(), "guest_output", fields),
                )
            };
            permit.send(command);
            remaining = &remaining[len..];
        }
        budget.dropped = budget.dropped.saturating_add(remaining.len());
    }
}
