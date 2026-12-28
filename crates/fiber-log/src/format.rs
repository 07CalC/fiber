pub const MAGIC: [u8; 8] = *b"FIBERLOG";
pub const VERSION: u16 = 1;

pub const FILE_HEADER_SIZE: usize = 8 + 2 + 6; // MAGIC + VERSION + RESERVED
pub const RECORD_HEADER_SIZE: usize = 1 + 8 + 8 + 4; // SOURCE + TIMESTAMP + ELAPSED + PAYLOAD_LEN
