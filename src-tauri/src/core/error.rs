use std::collections::BTreeMap;

use serde::{ser::SerializeStruct, Serialize};

/// Every error that crosses the IPC boundary carries a machine-readable error code.
/// Full internal diagnostics are written to the local rotating log; the UI maps the code to the active locale.
#[derive(Debug, thiserror::Error)]
pub enum TossError {
    #[error("Invalid transfer ticket")]
    InvalidTicket,
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Sender is offline or unreachable")]
    SenderOffline,
    #[error("Incorrect password")]
    WrongPassword,
    #[error("Password required")]
    PasswordRequired,
    #[error("Protocol mismatch: {0}")]
    ProtocolMismatch(String),
    #[error("File chunk failed BLAKE3/AEAD verification: {0}")]
    ChunkCorrupted(String),
    #[error("Network mode restricted: {0}")]
    NetworkRestricted(String),
    #[error("Disk I/O error: {0}")]
    DiskError(String),
    #[error("Insufficient disk space")]
    DiskFull,
    #[error("Unsafe file path")]
    UnsafePath,
    #[error("File not found at path")]
    FileNotFound,
    #[error("No files selected")]
    NoFiles,
    #[error("Ticket expired or revoked")]
    TicketExpired,
    #[error("Invalid custom relay URL")]
    InvalidRelayUrl,
    #[error("Database error: {0}")]
    DbError(String),
    #[error("Transfer canceled")]
    Canceled,
    #[error("Transfer failed: {0}")]
    Engine(String),
}

impl From<std::io::Error> for TossError {
    fn from(err: std::io::Error) -> Self {
        tracing::warn!("disk io error: {err}");
        TossError::DiskError(err.to_string())
    }
}

impl From<rusqlite::Error> for TossError {
    fn from(err: rusqlite::Error) -> Self {
        tracing::warn!("sqlite error: {err}");
        TossError::DbError(err.to_string())
    }
}

impl TossError {
    pub fn connection_failed(detail: impl std::fmt::Display) -> Self {
        let msg = detail.to_string();
        tracing::warn!("connection failed: {msg}");
        TossError::ConnectionFailed(msg)
    }

    pub fn protocol_mismatch(detail: impl std::fmt::Display) -> Self {
        let msg = detail.to_string();
        tracing::warn!("protocol mismatch: {msg}");
        TossError::ProtocolMismatch(msg)
    }

    pub fn chunk_corrupted(detail: impl std::fmt::Display) -> Self {
        let msg = detail.to_string();
        tracing::error!("chunk verification failed: {msg}");
        TossError::ChunkCorrupted(msg)
    }

    pub fn network_restricted(detail: impl std::fmt::Display) -> Self {
        let msg = detail.to_string();
        tracing::warn!("network restricted: {msg}");
        TossError::NetworkRestricted(msg)
    }

    pub fn disk_error(detail: impl std::fmt::Display) -> Self {
        let msg = detail.to_string();
        tracing::warn!("disk error: {msg}");
        TossError::DiskError(msg)
    }

    pub fn engine(err: impl std::fmt::Display) -> Self {
        let msg = err.to_string();
        tracing::warn!("engine error: {msg}");
        TossError::Engine(msg)
    }

    pub fn code(&self) -> &'static str {
        match self {
            TossError::InvalidTicket => "INVALID_TICKET",
            TossError::ConnectionFailed(_) => "CONNECTION_FAILED",
            TossError::SenderOffline => "SENDER_OFFLINE",
            TossError::WrongPassword => "WRONG_PASSWORD",
            TossError::PasswordRequired => "PASSWORD_REQUIRED",
            TossError::ProtocolMismatch(_) => "PROTOCOL_MISMATCH",
            TossError::ChunkCorrupted(_) => "CHUNK_CORRUPTED",
            TossError::NetworkRestricted(_) => "NETWORK_RESTRICTED",
            TossError::DiskError(_) => "DISK_ERROR",
            TossError::DiskFull => "DISK_FULL",
            TossError::UnsafePath => "UNSAFE_PATH",
            TossError::FileNotFound => "FILE_NOT_FOUND",
            TossError::NoFiles => "NO_FILES",
            TossError::TicketExpired => "TICKET_EXPIRED",
            TossError::InvalidRelayUrl => "INVALID_RELAY_URL",
            TossError::DbError(_) => "DB_ERROR",
            TossError::Canceled => "TRANSFER_CANCELED",
            TossError::Engine(_) => "TRANSFER_FAILED",
        }
    }

    pub fn params(&self) -> Option<BTreeMap<&'static str, String>> {
        None
    }

    pub fn is_transient_network(&self) -> bool {
        matches!(self, TossError::ConnectionFailed(_))
    }
}

pub type TossResult<T> = Result<T, TossError>;
pub type AppError = TossError;
pub type AppResult<T> = TossResult<T>;

impl Serialize for TossError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let params = self.params();
        let field_count = if params.is_some() { 2 } else { 1 };
        let mut state = serializer.serialize_struct("AppError", field_count)?;
        state.serialize_field("code", self.code())?;
        if let Some(params) = params {
            state.serialize_field("params", &params)?;
        }
        state.end()
    }
}
