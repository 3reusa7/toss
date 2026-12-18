use thiserror::Error;

/// Typed errors returned by `toss-core`. Zero `.unwrap()` / `.expect()` in production paths.
#[derive(Debug, Error)]
pub enum TossError {
    #[error("Invalid transfer ticket")]
    InvalidTicket,

    #[error("Invalid custom relay URL")]
    InvalidRelayUrl,

    #[error("No files selected")]
    NoFiles,

    #[error("File not found: {0}")]
    FileNotFound(String),

    #[error("Unsafe file path: {0}")]
    UnsafePath(String),

    #[error("Password required")]
    PasswordRequired,

    #[error("Incorrect password")]
    WrongPassword,

    #[error("Protocol mismatch: {0}")]
    ProtocolMismatch(String),

    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Sender is offline or unreachable")]
    SenderOffline,

    #[error("Chunk verification failed on file {file_id} chunk {chunk_index}")]
    ChunkCorrupted { file_id: u32, chunk_index: u64 },

    #[error("File verification failed on file {file_id}")]
    FileCorrupted { file_id: u32 },

    #[error("Insufficient disk space: need {needed} bytes, have {available} bytes")]
    DiskFull { needed: u64, available: u64 },

    #[error("Disk I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("SQLite error: {0}")]
    Db(#[from] rusqlite::Error),

    #[error("Serialization error: {0}")]
    Codec(String),

    #[error("Transfer canceled")]
    Canceled,

    #[error("Task join failed: {0}")]
    TaskJoin(String),

    #[error("Engine error: {0}")]
    Engine(String),
}

impl TossError {
    /// Machine-readable error code for Desktop/Mobile IPC localization.
    pub fn code(&self) -> &'static str {
        match self {
            TossError::InvalidTicket => "INVALID_TICKET",
            TossError::InvalidRelayUrl => "INVALID_RELAY_URL",
            TossError::NoFiles => "NO_FILES",
            TossError::FileNotFound(_) => "FILE_NOT_FOUND",
            TossError::UnsafePath(_) => "UNSAFE_PATH",
            TossError::PasswordRequired => "PASSWORD_REQUIRED",
            TossError::WrongPassword => "WRONG_PASSWORD",
            TossError::ProtocolMismatch(_) => "PROTOCOL_MISMATCH",
            TossError::ConnectionFailed(_) => "CONNECTION_FAILED",
            TossError::SenderOffline => "SENDER_OFFLINE",
            TossError::ChunkCorrupted { .. } | TossError::FileCorrupted { .. } => "CHUNK_CORRUPTED",
            TossError::DiskFull { .. } => "DISK_FULL",
            TossError::Io(_) => "DISK_ERROR",
            TossError::Db(_) => "DB_ERROR",
            TossError::Codec(_) => "PROTOCOL_MISMATCH",
            TossError::Canceled => "TRANSFER_CANCELED",
            TossError::TaskJoin(_) | TossError::Engine(_) => "TRANSFER_FAILED",
        }
    }
}

pub type TossResult<T> = Result<T, TossError>;
