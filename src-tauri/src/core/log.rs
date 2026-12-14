use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use tracing_subscriber::{fmt::MakeWriter, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub const MAX_LOG_BYTES: u64 = 2 * 1024 * 1024;

/// Returns the default diagnostic log file path: `%LOCALAPPDATA%\Toss\toss.log`.
pub fn default_log_path() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("Toss")
        .join("toss.log")
}

struct WriterInner {
    path: PathBuf,
    max_bytes: u64,
    current_size: u64,
    file: Option<File>,
}

impl WriterInner {
    fn open(path: PathBuf, max_bytes: u64) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let current_size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            max_bytes: max_bytes.max(1024),
            current_size,
            file: Some(file),
        })
    }

    fn rotate_if_needed(&mut self, incoming_len: u64) -> io::Result<()> {
        if self.current_size.saturating_add(incoming_len) < self.max_bytes {
            return Ok(());
        }
        if let Some(mut f) = self.file.take() {
            let _ = f.flush();
        }
        let backup = self.path.with_extension("log.1");
        if backup.exists() {
            let _ = std::fs::remove_file(&backup);
        }
        if self.path.exists() {
            let _ = std::fs::rename(&self.path, &backup);
        }
        self.file = Some(OpenOptions::new().create(true).append(true).open(&self.path)?);
        self.current_size = 0;
        Ok(())
    }
}

/// Thread-safe size-rotating log file writer (rotates at `max_bytes`, keeping `.log.1`).
#[derive(Clone)]
pub struct RotatingFileWriter {
    inner: Arc<Mutex<WriterInner>>,
}

impl RotatingFileWriter {
    pub fn new_at(path: PathBuf, max_bytes: u64) -> io::Result<Self> {
        Ok(Self {
            inner: Arc::new(Mutex::new(WriterInner::open(path, max_bytes)?)),
        })
    }

    pub fn write_bytes(&self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.rotate_if_needed(buf.len() as u64)?;
        if let Some(ref mut f) = guard.file {
            f.write_all(buf)?;
            guard.current_size = guard.current_size.saturating_add(buf.len() as u64);
        }
        Ok(buf.len())
    }

    pub fn flush(&self) -> io::Result<()> {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(ref mut f) = guard.file {
            f.flush()?;
        }
        Ok(())
    }

    pub fn path(&self) -> PathBuf {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.path.clone()
    }
}

pub struct RotatingGuard {
    writer: RotatingFileWriter,
}

impl Write for RotatingGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer.write_bytes(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl<'a> MakeWriter<'a> for RotatingFileWriter {
    type Writer = RotatingGuard;

    fn make_writer(&'a self) -> Self::Writer {
        RotatingGuard {
            writer: self.clone(),
        }
    }
}

/// Initializes structured timestamped logging to `%LOCALAPPDATA%\Toss\toss.log` (2 MiB auto-rotate).
pub fn init_logging() {
    init_logging_at(default_log_path());
}

pub fn init_logging_at(log_path: PathBuf) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("toss=info,iroh=warn"));

    match RotatingFileWriter::new_at(log_path, MAX_LOG_BYTES) {
        Ok(file_writer) => {
            let file_layer = tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_target(true)
                .with_writer(file_writer);
            let _ = tracing_subscriber::registry()
                .with(filter)
                .with(file_layer)
                .try_init();
        }
        Err(_) => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .try_init();
        }
    }
}

pub fn backup_path(path: &Path) -> PathBuf {
    path.with_extension("log.1")
}
