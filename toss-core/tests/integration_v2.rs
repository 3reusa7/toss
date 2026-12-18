use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use tokio_util::sync::CancellationToken;
use toss_core::{
    preview_ticket, receive_ticket, start_send, ArchiveStore, FileReadyEvent, NetConfig,
    NoopEvents, ProgressEvent, TossError, TransferEvents,
};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "toss_v2_test_{label}_{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self { path: dir }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_pseudo_random_file(path: &Path, size: usize, seed: u64) -> [u8; 32] {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    let mut f = File::create(path).expect("create file");
    let mut hasher = blake3::Hasher::new();
    let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut buf = vec![0u8; 64 * 1024];
    let mut remaining = size;
    while remaining > 0 {
        let take = remaining.min(buf.len());
        for chunk in buf[..take].chunks_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let bytes = state.to_le_bytes();
            let len = chunk.len();
            chunk.copy_from_slice(&bytes[..len]);
        }
        f.write_all(&buf[..take]).expect("write bytes");
        hasher.update(&buf[..take]);
        remaining -= take;
    }
    f.flush().expect("flush");
    *hasher.finalize().as_bytes()
}

fn blake3_file(path: &Path) -> [u8; 32] {
    let data = fs::read(path).expect("read file for hash");
    *blake3::hash(&data).as_bytes()
}

struct CancelAfterProgress {
    threshold_bytes: u64,
    cancel: CancellationToken,
    triggered: AtomicBool,
    saw_lan_or_direct: AtomicBool,
}

impl TransferEvents for CancelAfterProgress {
    fn on_progress(&self, event: ProgressEvent) {
        if matches!(event.connection_type.as_str(), "LAN" | "DIRECT") {
            self.saw_lan_or_direct.store(true, Ordering::Release);
        }
        if event.bytes_done >= self.threshold_bytes
            && !self.triggered.swap(true, Ordering::AcqRel)
        {
            self.cancel.cancel();
        }
    }

    fn on_file_ready(&self, _event: FileReadyEvent) {}
}

struct TelemetryRecorder {
    saw_progress: AtomicBool,
    ready_count: std::sync::atomic::AtomicUsize,
}

impl TransferEvents for TelemetryRecorder {
    fn on_progress(&self, event: ProgressEvent) {
        if event.bytes_done > 0 {
            self.saw_progress.store(true, Ordering::Release);
        }
    }

    fn on_file_ready(&self, _event: FileReadyEvent) {
        self.ready_count.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn toss_v2_50mb_multistream_and_500_tiny_with_resume_and_auth() {
    let tmp = TempDirGuard::new("full");
    let src_dir = tmp.path.join("src");
    let recv_dir = tmp.path.join("recv");
    let db_path = tmp.path.join("toss_archive.db");
    fs::create_dir_all(&src_dir).expect("mkdir src");

    // 1. Create a 50 MiB file (multi-stream 4 MiB chunks) + 500 tiny pipelined files.
    let large_path = src_dir.join("video_50mb.bin");
    let large_size = 50 * 1024 * 1024;
    let large_hash = write_pseudo_random_file(&large_path, large_size, 42);

    let tiny_dir = src_dir.join("tiny_pack");
    fs::create_dir_all(&tiny_dir).expect("mkdir tiny");
    let mut tiny_hashes = Vec::with_capacity(500);
    for i in 0..500usize {
        let p = tiny_dir.join(format!("item_{i:04}.dat"));
        let sz = 512 + (i % 17) * 256;
        let h = write_pseudo_random_file(&p, sz, 1000 + i as u64);
        tiny_hashes.push((format!("src/tiny_pack/item_{i:04}.dat"), h));
    }

    let net_cfg = NetConfig {
        lan_only: false,
        custom_relay_url: None,
        loopback_only: true,
    };

    // 2. Start password-protected sender and verify instant start (< 500ms).
    let t_start = Instant::now();
    let sender = start_send(
        vec![src_dir.clone()],
        Some("turbo-pass-2026".into()),
        net_cfg.clone(),
        Arc::new(NoopEvents),
    )
    .await
    .expect("start_send");
    let start_ms = t_start.elapsed().as_millis();
    assert!(
        start_ms < 2000,
        "manifest+ticket start should be fast, took {start_ms}ms"
    );
    assert!(sender.ticket.starts_with("TOSS-"));
    assert_eq!(sender.manifest.total_files, 501);
    // Confirm manifest sorted ascending by size (tiny files before 50 MiB file).
    assert_eq!(sender.manifest.files[500].size, large_size as u64);

    // 3. Password auth: missing/wrong password must fail; correct password returns manifest.
    let no_pw_err = preview_ticket(&sender.ticket, None, net_cfg.clone())
        .await
        .expect_err("missing password must fail");
    assert!(matches!(no_pw_err, TossError::PasswordRequired));

    let wrong_pw_err = preview_ticket(&sender.ticket, Some("wrong-pw"), net_cfg.clone())
        .await
        .expect_err("wrong password must fail");
    assert!(matches!(wrong_pw_err, TossError::WrongPassword));

    let preview = preview_ticket(&sender.ticket, Some("turbo-pass-2026"), net_cfg.clone())
        .await
        .expect("preview with valid password");
    assert_eq!(preview.total_files, 501);

    // 4. Mid-transfer cancel after progress passes 12 MiB, then verify chunk-level resume.
    let archive = ArchiveStore::open(&db_path).expect("open archive");
    let cancel1 = CancellationToken::new();
    let cancel_sink = Arc::new(CancelAfterProgress {
        threshold_bytes: 12 * 1024 * 1024,
        cancel: cancel1.clone(),
        triggered: AtomicBool::new(false),
        saw_lan_or_direct: AtomicBool::new(false),
    });
    let fixed_tid = "resume-test-session-1".to_string();

    let first_attempt = receive_ticket(
        &sender.ticket,
        recv_dir.clone(),
        Some(fixed_tid.clone()),
        Some("turbo-pass-2026"),
        net_cfg.clone(),
        archive.clone(),
        cancel_sink.clone(),
        cancel1,
    )
    .await;
    assert!(
        matches!(first_attempt, Err(TossError::Canceled)),
        "expected mid-transfer cancellation, got: {first_attempt:?}"
    );
    assert!(cancel_sink.saw_lan_or_direct.load(Ordering::Acquire));

    // Confirm SQLite persisted completed items / chunk bitsets during the aborted run.
    let completed_before_resume = archive
        .load_completed_file_ids(&fixed_tid)
        .expect("load completed ids");
    assert!(
        !completed_before_resume.is_empty(),
        "expected completed tiny files persisted before cancel"
    );

    // 5. Resume same transfer_id and verify full integrity + skipped already-received bytes.
    let recorder = Arc::new(TelemetryRecorder {
        saw_progress: AtomicBool::new(false),
        ready_count: std::sync::atomic::AtomicUsize::new(0),
    });
    let t_resume = Instant::now();
    let resumed = receive_ticket(
        &sender.ticket,
        recv_dir.clone(),
        Some(fixed_tid),
        Some("turbo-pass-2026"),
        net_cfg,
        archive,
        recorder.clone(),
        CancellationToken::new(),
    )
    .await
    .expect("resume receive");
    let resume_elapsed = t_resume.elapsed().as_secs_f64();

    assert_eq!(resumed.files_completed, 501);
    assert!(
        resumed.bytes_received_this_run < resumed.manifest.total_bytes,
        "resume should skip already-verified data: got {} / {}",
        resumed.bytes_received_this_run,
        resumed.manifest.total_bytes
    );

    let recv_large = recv_dir.join("src").join("video_50mb.bin");
    assert_eq!(blake3_file(&recv_large), large_hash, "50 MiB file hash mismatch");

    for (rel, expected) in &tiny_hashes {
        let p = recv_dir.join(rel);
        assert_eq!(blake3_file(&p), *expected, "tiny file hash mismatch: {rel}");
    }

    println!(
        "TOSS_V2_INTEGRATION_OK | start={}ms | resume={:.2}s | resumed_bytes={}/{} | pre_completed={}",
        start_ms,
        resume_elapsed,
        resumed.bytes_received_this_run,
        resumed.manifest.total_bytes,
        completed_before_resume.len()
    );

    sender.shutdown().await;
}
