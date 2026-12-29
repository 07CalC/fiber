use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::json;
use uuid::Uuid;

use crate::record::{Entry, Record, Run, Trigger};

pub(crate) enum Sink {
    Console,
    DevConsole {
        color: bool,
    },
    Files {
        directory: PathBuf,
        service: File,
        runs: HashMap<Uuid, File>,
    },
}

impl Sink {
    pub fn files(directory: &Path) -> io::Result<Self> {
        let invocations = directory.join("invocations");
        fs::create_dir_all(&invocations)?;
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        private_file(&mut options);
        let service = options.open(directory.join("service.jsonl"))?;
        Ok(Self::Files {
            directory: invocations,
            service,
            runs: HashMap::new(),
        })
    }

    pub fn start(&mut self, run: &Run, entry: &Entry) -> io::Result<()> {
        match self {
            Self::DevConsole { .. } if is_http(run) => Ok(()),
            Self::Console | Self::DevConsole { .. } => console(Some(run), entry),
            Self::Files {
                directory, runs, ..
            } => {
                let mut options = OpenOptions::new();
                options.create_new(true).write(true);
                private_file(&mut options);
                let mut file = options.open(directory.join(format!("{}.jsonl", run.id)))?;
                write_record(&mut file, Some(run), entry)?;
                runs.insert(run.id, file);
                Ok(())
            }
        }
    }

    pub fn write(&mut self, run: Option<&Run>, entry: &Entry) -> io::Result<()> {
        match (self, run) {
            (Self::DevConsole { .. }, Some(run)) if is_http(run) => Ok(()),
            (Self::DevConsole { .. }, None)
                if matches!(entry.event, "listening" | "http_rejected")
                    || (entry.event == "service_stopped" && entry.fields["error"].is_null()) =>
            {
                Ok(())
            }
            (Self::Console | Self::DevConsole { .. }, run) => console(run, entry),
            (Self::Files { service, .. }, None) => write_record(service, None, entry),
            (Self::Files { runs, .. }, Some(run)) => {
                let file = runs
                    .get_mut(&run.id)
                    .ok_or_else(|| io::Error::other("invocation log is not open"))?;
                write_record(file, Some(run), entry)
            }
        }
    }

    pub fn finish(&mut self, run: &Run, entry: &Entry) -> io::Result<()> {
        match self {
            Self::DevConsole { .. } if is_http(run) => Ok(()),
            Self::Console | Self::DevConsole { .. } => console(Some(run), entry),
            Self::Files { runs, .. } => {
                if let Some(mut file) = runs.remove(&run.id) {
                    write_record(&mut file, Some(run), entry)?;
                }
                Ok(())
            }
        }
    }

    pub fn http_access(
        &self,
        method: &str,
        path: &str,
        status: u16,
        elapsed: Duration,
    ) -> io::Result<()> {
        let Self::DevConsole { color } = self else {
            return Ok(());
        };
        let mut output = io::stderr().lock();
        let millis = elapsed.as_millis();
        if *color {
            let color = match status {
                500..=599 => 31,
                400..=499 => 33,
                200..=299 => 32,
                _ => 36,
            };
            writeln!(
                output,
                "\x1b[{color}m{method}\x1b[0m {path} \x1b[{color}m{millis}ms\x1b[0m"
            )
        } else {
            writeln!(output, "{method} {path} {millis}ms")
        }
    }

    pub fn report_failure(&mut self, run: Option<&Run>, error: &io::Error) {
        let entry = Entry::new(
            "service",
            "log_write_failed",
            json!({"error": error.to_string()}),
        );
        let result = match self {
            Self::Console | Self::DevConsole { .. } => console(run, &entry),
            Self::Files { service, .. } => write_record(service, run, &entry),
        };
        if result.is_err() {
            eprintln!("Log write failed: {error}");
        }
    }
}

fn is_http(run: &Run) -> bool {
    matches!(run.context.trigger, Trigger::Http { .. })
}

fn write_record(file: &mut File, run: Option<&Run>, entry: &Entry) -> io::Result<()> {
    let mut line = serde_json::to_vec(&Record {
        entry,
        invocation: run.map(Into::into),
    })?;
    line.push(b'\n');
    file.write_all(&line)
}

fn console(run: Option<&Run>, entry: &Entry) -> io::Result<()> {
    let mut output = io::stderr().lock();
    write!(output, "{} [{}]", entry.timestamp_unix_ms, entry.source)?;
    if let Some(run) = run {
        write!(
            output,
            " {} {:?}/{:?}@{:?}",
            run.id, run.context.namespace, run.context.workflow, run.context.revision
        )?;
    }
    writeln!(output, " {} {}", entry.event, entry.fields)
}

fn private_file(options: &mut OpenOptions) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = options;
}
