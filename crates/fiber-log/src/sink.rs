mod dev;

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::json;
use uuid::Uuid;

use crate::record::{Entry, Record, Run, Stream};

pub(crate) enum Sink {
    Console,
    DevConsole(dev::Console),
    Files {
        directory: PathBuf,
        service: File,
        runs: HashMap<Uuid, File>,
    },
}

impl Sink {
    pub fn dev_console(color: bool, verbose: bool) -> Self {
        Self::DevConsole(dev::Console::new(color, verbose))
    }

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
            Self::DevConsole(dev) => dev.start(run, entry),
            Self::Console => console(Some(run), entry),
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
            (Self::DevConsole(dev), _) => dev.service(entry),
            (Self::Console, run) => console(run, entry),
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
            Self::DevConsole(dev) => dev.finish(run, entry),
            Self::Console => console(Some(run), entry),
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
        let Self::DevConsole(dev) = self else {
            return Ok(());
        };
        dev.http_access(method, path, status, elapsed)
    }

    pub fn guest_output(&mut self, run: &Run, stream: Stream, bytes: &[u8]) -> io::Result<()> {
        let Self::DevConsole(dev) = self else {
            return Ok(());
        };
        dev.guest_output(run, stream, bytes)
    }

    pub fn report_failure(&mut self, run: Option<&Run>, error: &io::Error) {
        let entry = Entry::new(
            "service",
            "log_write_failed",
            json!({"error": error.to_string()}),
        );
        let result = match self {
            Self::DevConsole(dev) => dev.log_failure(run, &entry),
            Self::Console => console(run, &entry),
            Self::Files { service, .. } => write_record(service, run, &entry),
        };
        if result.is_err() {
            let prefix = if matches!(self, Self::DevConsole(_)) {
                "[fiber]: "
            } else {
                ""
            };
            eprintln!("{prefix}Log write failed: {error}");
        }
    }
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
