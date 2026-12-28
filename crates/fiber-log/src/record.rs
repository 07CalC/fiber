#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogSource {
    RuntimeError = 0,
    RuntimeWarning = 1,
    RuntimeInfo = 2,

    Stderr = 3,
    Stdout = 4,
}

#[derive(Debug, Clone)]
pub struct LogRecord {
    pub source: LogSource,
    pub timestamp_ns: u64,
    pub elapsed_ns: u64,
    pub payload: Vec<u8>,
}
