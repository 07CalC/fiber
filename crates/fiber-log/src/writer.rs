use crate::record::LogRecord;

pub struct LogWriter {
    writer: Box<dyn std::io::Write>,
}

impl LogWriter {
    pub fn new(writer: Box<dyn std::io::Write>) -> Self {
        Self { writer }
    }

    pub fn from_file(path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        let file = std::fs::File::create(path)?;
        Ok(Self {
            writer: Box::new(file),
        })
    }
    fn encode_record(log_record: LogRecord) -> Vec<u8> {
        let mut record_bytes = Vec::new();
        record_bytes.push(log_record.source as u8);
        record_bytes.extend_from_slice(&log_record.timestamp_ns.to_le_bytes());
        record_bytes.extend_from_slice(&(log_record.payload.len() as u32).to_le_bytes());
        record_bytes.extend_from_slice(&log_record.payload);
        record_bytes
    }

    pub fn append(&mut self, log_record: LogRecord) -> std::io::Result<()> {
        let record_bytes = Self::encode_record(log_record);
        self.writer.write_all(&record_bytes)?;
        Ok(())
    }

    pub fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

impl Default for LogWriter {
    fn default() -> Self {
        Self {
            writer: Box::new(std::io::stdout()),
        }
    }
}
