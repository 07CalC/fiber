use std::{
    collections::{HashMap, hash_map::Entry as MapEntry},
    fmt::{self, Display},
    io::{self, Write},
    time::Duration,
};

use serde_json::Value;
use uuid::Uuid;

use crate::record::{Entry, Run, Stream, Trigger};

pub(crate) struct Console {
    color: bool,
    verbose: bool,
    guest_lines: HashMap<Uuid, GuestLines>,
}

#[derive(Default)]
struct GuestLines {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[derive(Clone, Copy)]
enum Level {
    Info = 97,
    Warning = 33,
    Error = 31,
}

impl Console {
    pub(super) fn new(color: bool, verbose: bool) -> Self {
        Self {
            color,
            verbose,
            guest_lines: HashMap::new(),
        }
    }

    pub(super) fn start(&self, run: &Run, entry: &Entry) -> io::Result<()> {
        if self.verbose {
            self.record(Level::Info, Some(run), entry)?;
        }
        Ok(())
    }

    pub(super) fn service(&self, entry: &Entry) -> io::Result<()> {
        if matches!(entry.event, "listening" | "http_rejected")
            || (entry.event == "service_stopped" && entry.fields["error"].is_null())
        {
            return Ok(());
        }
        let level = if entry.event == "cron_capacity_exhausted" {
            Level::Warning
        } else if !entry.fields["error"].is_null() {
            Level::Error
        } else {
            Level::Info
        };
        if !self.verbose
            && let Some(summary) = service_summary(entry)
        {
            return self.runtime_line(level, format_args!("{summary}"));
        }
        self.record(level, None, entry)
    }

    pub(super) fn finish(&mut self, run: &Run, entry: &Entry) -> io::Result<()> {
        if let Some(lines) = self.guest_lines.remove(&run.id) {
            let mut output = io::stderr().lock();
            for (stream, pending) in [
                (Stream::Stdout, lines.stdout),
                (Stream::Stderr, lines.stderr),
            ] {
                if !pending.is_empty() {
                    guest_line(&mut output, self.color, run, stream, &pending)?;
                }
            }
        }
        let dropped = entry.fields["dropped_guest_bytes"]
            .as_u64()
            .unwrap_or_default();
        if dropped > 0 {
            self.runtime_line(
                Level::Warning,
                format_args!(
                    "{} guest output truncated ({dropped} bytes dropped)",
                    run.context.workflow.escape_debug()
                ),
            )?;
        }
        let level = outcome_level(&entry.fields["outcome"]);
        if self.verbose {
            self.record(level, Some(run), entry)?;
        }
        if let Some(summary) = completion(run, entry) {
            self.runtime_line(level, format_args!("{summary}"))?;
        }
        Ok(())
    }

    pub(super) fn guest_output(
        &mut self,
        run: &Run,
        stream: Stream,
        bytes: &[u8],
    ) -> io::Result<()> {
        let mut output = io::stderr().lock();
        let lines = match self.guest_lines.entry(run.id) {
            MapEntry::Occupied(entry) => entry.into_mut(),
            MapEntry::Vacant(entry) => {
                let description = trigger_description(run);
                write_line(
                    &mut output,
                    self.color,
                    Level::Info,
                    "fiber",
                    format_args!("{description} started"),
                )?;
                entry.insert(GuestLines::default())
            }
        };
        let pending = match stream {
            Stream::Stdout => &mut lines.stdout,
            Stream::Stderr => &mut lines.stderr,
        };
        for part in bytes.split_inclusive(|&byte| byte == b'\n') {
            if let Some(line) = part.strip_suffix(b"\n") {
                pending.extend_from_slice(line);
                guest_line(&mut output, self.color, run, stream, pending)?;
                pending.clear();
            } else {
                pending.extend_from_slice(part);
            }
        }
        Ok(())
    }

    pub(super) fn http_access(
        &self,
        method: &str,
        path: &str,
        status: u16,
        elapsed: Duration,
    ) -> io::Result<()> {
        self.runtime_line(
            http_level(u64::from(status)),
            format_args!("{method} {path} {}ms", elapsed.as_millis()),
        )
    }

    pub(super) fn log_failure(&self, run: Option<&Run>, entry: &Entry) -> io::Result<()> {
        self.record(Level::Error, run, entry)
    }

    fn record(&self, level: Level, run: Option<&Run>, entry: &Entry) -> io::Result<()> {
        let timestamp = entry.timestamp_unix_ms;
        let event = entry.event;
        let fields = &entry.fields;
        match run {
            Some(run) => {
                let context = &run.context;
                self.runtime_line(
                    level,
                    format_args!(
                        "{timestamp} {} {:?}/{:?}@{:?} {event} {fields}",
                        run.id, context.namespace, context.workflow, context.revision
                    ),
                )
            }
            None => self.runtime_line(level, format_args!("{timestamp} {event} {fields}")),
        }
    }

    fn runtime_line(&self, level: Level, message: fmt::Arguments<'_>) -> io::Result<()> {
        write_line(io::stderr().lock(), self.color, level, "fiber", message)
    }
}

fn http_level(status: u64) -> Level {
    match status {
        500..=599 => Level::Error,
        400..=499 => Level::Warning,
        _ => Level::Info,
    }
}

fn outcome_level(outcome: &Value) -> Level {
    if let Some(status) = outcome["http_status"].as_u64() {
        return http_level(status);
    }
    if !outcome["delivery_error"].is_null() {
        return Level::Error;
    }
    match outcome["kind"].as_str() {
        Some("cancelled") => Level::Warning,
        Some(
            "guest_error" | "timed_out" | "fuel_exceeded" | "memory_exceeded" | "exited"
            | "trapped" | "runtime_error",
        ) => Level::Error,
        _ => Level::Info,
    }
}

fn guest_line(
    output: &mut impl Write,
    color: bool,
    run: &Run,
    stream: Stream,
    bytes: &[u8],
) -> io::Result<()> {
    let level = match stream {
        Stream::Stdout => Level::Info,
        Stream::Stderr => Level::Error,
    };
    let label = run.context.workflow.escape_debug();
    let text = String::from_utf8_lossy(bytes.strip_suffix(b"\r").unwrap_or(bytes));
    if text
        .chars()
        .any(|character| character.is_control() && character != '\t')
    {
        // Guest control bytes should not change terminal colors or overwrite other lines.
        let mut escaped = String::new();
        for character in text.chars() {
            if character.is_control() && character != '\t' {
                escaped.extend(character.escape_default());
            } else {
                escaped.push(character);
            }
        }
        write_line(output, color, level, label, format_args!("{escaped}"))
    } else {
        write_line(output, color, level, label, format_args!("{text}"))
    }
}

fn write_line(
    mut output: impl Write,
    color: bool,
    level: Level,
    label: impl Display,
    message: fmt::Arguments<'_>,
) -> io::Result<()> {
    if color {
        writeln!(output, "\x1b[{}m[{label}]: {message}\x1b[0m", level as u8)
    } else {
        writeln!(output, "[{label}]: {message}")
    }
}

fn trigger_description(run: &Run) -> String {
    let context = &run.context;
    let (trigger, details) = match &context.trigger {
        Trigger::Http { method, path, .. } => return format!("{method} {path}"),
        Trigger::Cron { .. } => ("CRON", String::new()),
        Trigger::Queue {
            key,
            job_id,
            attempt,
            ..
        } => (
            "QUEUE",
            format!(
                " key={key:?} job={} attempt={attempt}",
                job_id.escape_debug()
            ),
        ),
        Trigger::Event {
            name,
            event_id,
            attempt,
            ..
        } => (
            "EVENT",
            format!(
                " name={name:?} event={} attempt={attempt}",
                event_id.escape_debug()
            ),
        ),
    };
    format!(
        "{trigger} {}/{}{details}",
        context.namespace.escape_debug(),
        context.workflow.escape_debug()
    )
}

fn completion(run: &Run, entry: &Entry) -> Option<String> {
    let handler = match run.context.trigger {
        Trigger::Http { .. } => return None,
        Trigger::Queue { .. } => " handler",
        _ => "",
    };
    let outcome = &entry.fields["outcome"];
    let kind = outcome["kind"].as_str();
    let delivery_error = outcome["delivery_error"].as_str();
    let status = match kind {
        Some("success") if delivery_error.is_some() => "delivery error",
        Some("success") => "ok",
        Some("guest_error") => "failed",
        Some("timed_out") => "timed out",
        Some("fuel_exceeded") => "fuel exhausted",
        Some("memory_exceeded") => "memory limit exceeded",
        Some("cancelled") => "cancelled",
        Some("exited") => "exited",
        Some("trapped") => "trapped",
        Some("runtime_error") => "runtime error",
        _ => "finished",
    };
    let duration = entry.fields["duration_ms"].as_u64().unwrap_or_default();
    let mut summary = format!(
        "{}{handler} {status} {duration}ms",
        trigger_description(run)
    );

    if let Some(code) = outcome["exit_code"].as_i64() {
        summary.push_str(&format!(" (code {code})"));
    }
    if let Some(error) = outcome["cause"]
        .as_str()
        .or_else(|| outcome["error"].as_str())
    {
        detail(&mut summary, error);
    } else if kind == Some("guest_error") {
        detail(&mut summary, "guest returned an error");
    }
    if let Some(error) = delivery_error {
        if kind != Some("success") {
            summary.push_str("; delivery error");
        }
        detail(&mut summary, error);
    }
    Some(summary)
}

fn service_summary(entry: &Entry) -> Option<String> {
    let (trigger, summary) = match entry.event {
        "queue_claim_failed" => ("QUEUE", "claim failed"),
        "queue_worker_failed" => ("QUEUE", "worker failed"),
        "event_claim_failed" => ("EVENT", "claim failed"),
        "event_retry_failed" => ("EVENT", "could not schedule retry"),
        "cron_capacity_exhausted" => ("CRON", "skipped: no invocation capacity"),
        "cron_schedule_stopped" => ("CRON", "schedule stopped"),
        _ => return None,
    };
    let namespace = entry.fields["namespace"].as_str()?;
    let workflow = entry.fields["workflow"].as_str()?;
    let mut summary = format!(
        "{trigger} {}/{} {summary}",
        namespace.escape_debug(),
        workflow.escape_debug()
    );
    if let Some(error) = entry.fields["error"].as_str() {
        detail(&mut summary, error);
    }
    Some(summary)
}

fn detail(output: &mut String, message: &str) {
    if let Some(line) = message.lines().map(str::trim).find(|line| !line.is_empty()) {
        let mut chars = line.chars();
        output.push_str(": ");
        output.extend(chars.by_ref().take(160).flat_map(char::escape_debug));
        if chars.next().is_some() {
            output.push('…');
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Context;

    #[test]
    fn development_colors_distinguish_runtime_severity_and_guest_streams() {
        let run = Run::new(Context {
            namespace: "dev".into(),
            workflow: "worker".into(),
            revision: "dev".into(),
            trigger: Trigger::Cron {
                expression: "* * * * *".into(),
                scheduled_at_unix_ms: 0,
            },
        });
        let mut output = Vec::new();
        for (status, message) in [(200, "ok"), (404, "not found"), (502, "failed")] {
            write_line(
                &mut output,
                true,
                http_level(status),
                "fiber",
                format_args!("{message}"),
            )
            .unwrap();
        }
        guest_line(&mut output, true, &run, Stream::Stdout, b"hello").unwrap();
        guest_line(&mut output, true, &run, Stream::Stderr, b"failed").unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            concat!(
                "\x1b[97m[fiber]: ok\x1b[0m\n",
                "\x1b[33m[fiber]: not found\x1b[0m\n",
                "\x1b[31m[fiber]: failed\x1b[0m\n",
                "\x1b[97m[worker]: hello\x1b[0m\n",
                "\x1b[31m[worker]: failed\x1b[0m\n",
            )
        );
    }
}
