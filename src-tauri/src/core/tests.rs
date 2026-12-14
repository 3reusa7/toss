use std::{
    fs::File,
    io::Write,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use iroh::{EndpointAddr, RelayUrl, SecretKey};
use rayon::prelude::*;
use tokio::sync::Notify;
use zeroize::Zeroizing;

use crate::core::{
    db::TransferRow,
    display,
    error::TossError,
    log::{backup_path, RotatingFileWriter},
    net_tune,
    protocol::{
        write_request, Ack, Handshake, TossTicket, WireRequest, WireStatus, CHUNK_SIZE,
        PROTOCOL_VERSION, TOSS_ALPN,
    },
    security::{
        crypto::{self, SessionCrypto},
        sanitize_rel, to_fs_path,
    },
    session,
    transfer::{hash_file, is_high_risk_executable, part_path, sanitize_progress},
    EventSink, FileReadyEvent, ProgressEvent, SendPrepEvent, TossEngine,
    TransferDoneEvent, TransferErrorEvent, DIR_SEND, IT_PENDING, ST_CANCELED, ST_COMPLETED,
    ST_IN_PROGRESS, ST_PAUSED,
};

#[derive(Default)]
struct TestEventSink {
    progress: Mutex<Vec<ProgressEvent>>,
    ready: Mutex<Vec<FileReadyEvent>>,
    done: Mutex<Vec<TransferDoneEvent>>,
    errors: Mutex<Vec<TransferErrorEvent>>,
    notify: Notify,
}

impl EventSink for TestEventSink {
    fn emit_progress(&self, payload: ProgressEvent) {
        if let Ok(mut g) = self.progress.lock() {
            g.push(payload);
        }
        self.notify.notify_waiters();
    }

    fn emit_send_prep(&self, _payload: SendPrepEvent) {}

    fn emit_file_ready(&self, payload: FileReadyEvent) {
        if let Ok(mut g) = self.ready.lock() {
            g.push(payload);
        }
        self.notify.notify_waiters();
    }

    fn emit_done(&self, payload: TransferDoneEvent) {
        if let Ok(mut g) = self.done.lock() {
            g.push(payload);
        }
        self.notify.notify_waiters();
    }

    fn emit_error(&self, payload: TransferErrorEvent) {
        if let Ok(mut g) = self.errors.lock() {
            g.push(payload);
        }
        self.notify.notify_waiters();
    }
}

impl TestEventSink {
    fn latest_done(&self, transfer_id: &str) -> Option<TransferDoneEvent> {
        self.done
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|e| e.transfer_id == transfer_id)
            .cloned()
    }

    fn latest_error(&self, transfer_id: &str) -> Option<TransferErrorEvent> {
        self.errors
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|e| e.transfer_id == transfer_id)
            .cloned()
    }

    fn max_bytes_done(&self, transfer_id: &str) -> u64 {
        self.progress
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.transfer_id == transfer_id)
            .map(|e| e.bytes_done)
            .max()
            .unwrap_or(0)
    }

    fn connection_modes(&self, transfer_id: &str) -> Vec<String> {
        self.progress
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.transfer_id == transfer_id)
            .map(|e| e.connection_mode.clone())
            .collect()
    }

    fn ready_list(&self, transfer_id: &str) -> Vec<FileReadyEvent> {
        self.ready
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.transfer_id == transfer_id)
            .cloned()
            .collect()
    }
}

fn write_deterministic_file(path: &Path, size: usize, seed: u8) {
    let fs_path = to_fs_path(path);
    if let Some(p) = fs_path.parent() {
        std::fs::create_dir_all(p).unwrap();
    }
    let mut f = File::create(&fs_path).unwrap();
    let mut remaining = size;
    let mut chunk = vec![0u8; 256 * 1024];
    let mut counter = 0u32;
    while remaining > 0 {
        let n = remaining.min(chunk.len());
        for (i, b) in chunk[..n].iter_mut().enumerate() {
            *b = seed.wrapping_add(((i + counter as usize) % 251) as u8);
        }
        f.write_all(&chunk[..n]).unwrap();
        remaining -= n;
        counter = counter.wrapping_add(1);
    }
    f.sync_all().unwrap();
}

async fn wait_for_done(
    sink: &TestEventSink,
    transfer_id: &str,
    timeout_secs: u64,
) -> TransferDoneEvent {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        if let Some(done) = sink.latest_done(transfer_id) {
            return done;
        }
        if let Some(err) = sink.latest_error(transfer_id) {
            panic!("unexpected transfer error for {transfer_id}: {}", err.code);
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for done on {transfer_id}");
        }
        let _ = tokio::time::timeout(Duration::from_millis(50), sink.notify.notified()).await;
    }
}

async fn wait_until_bytes(sink: &TestEventSink, transfer_id: &str, min_bytes: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if sink.max_bytes_done(transfer_id) >= min_bytes {
            return;
        }
        if sink.latest_done(transfer_id).is_some() {
            return;
        }
        if let Some(err) = sink.latest_error(transfer_id) {
            panic!("transfer failed while waiting for bytes: {}", err.code);
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {min_bytes} bytes on {transfer_id}"
        );
        let _ = tokio::time::timeout(Duration::from_millis(20), sink.notify.notified()).await;
    }
}

fn sender_served_chunks(engine: &TossEngine, send_id: &str) -> Vec<(u32, u64)> {
    let guard = engine.send_sessions.lock().unwrap();
    guard
        .get(send_id)
        .map(|s| s.served_chunks_log.lock().unwrap().clone())
        .unwrap_or_default()
}

fn clear_sender_served_chunks(engine: &TossEngine, send_id: &str) {
    let guard = engine.send_sessions.lock().unwrap();
    if let Some(s) = guard.get(send_id) {
        s.served_chunks_log.lock().unwrap().clear();
    }
}

fn set_sender_chunk_delay_ms(engine: &TossEngine, send_id: &str, delay_ms: u64) {
    let guard = engine.send_sessions.lock().unwrap();
    if let Some(s) = guard.get(send_id) {
        s.test_chunk_delay_ms
            .store(delay_ms, std::sync::atomic::Ordering::Release);
    }
}

#[tokio::test]
async fn test_e2e_single_multimb_binary_and_collision_rename() {
    let root = std::env::temp_dir().join(format!("toss-e2e-bin-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    let size = 16 * CHUNK_SIZE + 777;
    let src_file = src_dir.join("payload.bin");
    write_deterministic_file(&src_file, size, 0x4D);
    let expected_hash = hash_file(src_file.clone()).await.unwrap();

    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let mut cfg = receiver.db.settings().unwrap();
    cfg.single_use_ticket = false;
    receiver.db.update_settings(&cfg).unwrap();

    let session = session::start_send(&sender, vec![src_file.to_string_lossy().to_string()], None)
        .await
        .unwrap();
    assert!(session.ticket.starts_with("TOSS-"));

    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done = wait_for_done(&recv_sink, &recv_id, 60).await;
    assert_eq!(done.status, ST_COMPLETED);
    let secs = t0.elapsed().as_secs_f64().max(0.001);
    let mbps = (size as f64 / (1024.0 * 1024.0)) / secs;
    println!(
        "SINGLE_PC_LOOPBACK_BINARY: 16.0 MiB transferred + BLAKE3 EOF verified in {secs:.3}s ({mbps:.1} MB/s)"
    );

    let out_file = dst_dir.join("payload.bin");
    assert!(out_file.is_file());
    assert!(!part_path(&out_file).exists());
    assert_eq!(hash_file(out_file.clone()).await.unwrap(), expected_hash);
    assert!(recv_sink
        .connection_modes(&recv_id)
        .iter()
        .any(|m| m == "LOCAL"));

    // Second receive with same name auto-renames cleanly without clobbering original.
    let recv_id2 = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done2 = wait_for_done(&recv_sink, &recv_id2, 60).await;
    assert_eq!(done2.status, ST_COMPLETED);
    let renamed = dst_dir.join("payload (1).bin");
    assert!(renamed.is_file());
    assert_eq!(hash_file(renamed).await.unwrap(), expected_hash);

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_e2e_nested_mixed_folder_arabic_empty_tiny_deep_long_paths_and_folder_collision() {
    let root = std::env::temp_dir().join(format!("toss-e2e-mixed-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_folder = root.join("src").join("mixed_bundle");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_folder).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    let p_empty = src_folder.join("empty.lock");
    let p_tiny = src_folder.join("config.json");
    let p_arabic = src_folder.join("مجلد عربي").join("تقرير_٢٠٢٦.txt");
    let p_media = src_folder.join("assets").join("media_clip.bin");
    // Deep Windows path (>240 chars)
    let deep_dir = src_folder
        .join("a_very_long_nested_segment_0123456789")
        .join("b_very_long_nested_segment_0123456789")
        .join("c_very_long_nested_segment_0123456789")
        .join("d_very_long_nested_segment_0123456789");
    let p_deep = deep_dir.join("deep_file_0123456789_abcdef.txt");

    write_deterministic_file(&p_empty, 0, 0);
    write_deterministic_file(&p_tiny, 412, 0x1A);
    write_deterministic_file(&p_arabic, 32 * 1024 + 55, 0x2B);
    write_deterministic_file(&p_media, 6 * CHUNK_SIZE + 123, 0x3C);
    write_deterministic_file(&p_deep, 950, 0x4D);
    assert!(p_deep.to_string_lossy().len() > 230);

    let expected = vec![
        ("mixed_bundle/empty.lock", hash_file(p_empty).await.unwrap(), 0usize),
        ("mixed_bundle/config.json", hash_file(p_tiny).await.unwrap(), 412usize),
        (
            "mixed_bundle/مجلد عربي/تقرير_٢٠٢٦.txt",
            hash_file(p_arabic).await.unwrap(),
            32 * 1024 + 55,
        ),
        (
            "mixed_bundle/assets/media_clip.bin",
            hash_file(p_media).await.unwrap(),
            6 * CHUNK_SIZE + 123,
        ),
    ];
    let deep_hash = hash_file(p_deep).await.unwrap();

    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let mut cfg = receiver.db.settings().unwrap();
    cfg.single_use_ticket = false;
    receiver.db.update_settings(&cfg).unwrap();

    let session = session::start_send(
        &sender,
        vec![src_folder.to_string_lossy().to_string()],
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.total_files, 5);
    assert!(session.is_folder);

    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done = wait_for_done(&recv_sink, &recv_id, 60).await;
    assert_eq!(done.status, ST_COMPLETED);

    for (rel, exp_hash, exp_len) in &expected {
        let out_p = dst_dir.join(rel);
        assert!(to_fs_path(&out_p).is_file(), "missing {rel}");
        assert_eq!(
            std::fs::metadata(to_fs_path(&out_p)).unwrap().len() as usize,
            *exp_len
        );
        assert_eq!(hash_file(out_p).await.unwrap(), *exp_hash);
    }
    let out_deep = dst_dir
        .join("mixed_bundle")
        .join("a_very_long_nested_segment_0123456789")
        .join("b_very_long_nested_segment_0123456789")
        .join("c_very_long_nested_segment_0123456789")
        .join("d_very_long_nested_segment_0123456789")
        .join("deep_file_0123456789_abcdef.txt");
    assert_eq!(hash_file(out_deep).await.unwrap(), deep_hash);

    // Repeat folder receive -> auto-renames folder root cleanly to `mixed_bundle (1)/`.
    let recv_id2 = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done2 = wait_for_done(&recv_sink, &recv_id2, 60).await;
    assert_eq!(done2.status, ST_COMPLETED);
    assert!(dst_dir.join("mixed_bundle (1)").join("config.json").is_file());
    assert_eq!(
        hash_file(dst_dir.join("mixed_bundle (1)").join("assets").join("media_clip.bin"))
            .await
            .unwrap(),
        expected[3].1
    );

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_e2e_10000_small_files_batch() {
    let root = std::env::temp_dir().join(format!("toss-e2e-10k-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_dir = root.join("src_10k");
    let dst_dir = root.join("dst_10k");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    let mut dirs = Vec::with_capacity(100);
    for a in 0..10usize {
        for b in 0..10usize {
            let d = src_dir.join(format!("pkg_{a:02}")).join(format!("sub_{b:02}"));
            std::fs::create_dir_all(&d).unwrap();
            dirs.push(d);
        }
    }

    let expected_hashes: Vec<(String, [u8; 32], usize)> = (0..10_000usize)
        .into_par_iter()
        .map(|i| {
            let len = 512 + ((i * 137) % (4 * 1024));
            let mut data = vec![0u8; len];
            for (k, b) in data.iter_mut().enumerate() {
                *b = ((i + k * 5) & 0xFF) as u8;
            }
            let rel = format!("src_10k/pkg_{:02}/sub_{:02}/mod_{i:05}.js", (i / 10) % 10, i % 10);
            let path = root.join(&rel);
            std::fs::write(&path, &data).unwrap();
            let hash = *blake3::hash(&data).as_bytes();
            (rel, hash, len)
        })
        .collect();

    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let stage_t0 = Instant::now();
    let session = session::start_send(
        &sender,
        vec![src_dir.to_string_lossy().to_string()],
        None,
    )
    .await
    .unwrap();
    let stage_ms = stage_t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(session.total_files, 10_000);

    let xfer_t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done = wait_for_done(&recv_sink, &recv_id, 240).await;
    assert_eq!(done.status, ST_COMPLETED);
    let xfer_secs = xfer_t0.elapsed().as_secs_f64().max(0.001);

    assert_eq!(recv_sink.ready_list(&recv_id).len(), 10_000);
    expected_hashes.par_iter().for_each(|(rel, exp_hash, len)| {
        let out_p = dst_dir.join(rel);
        let bytes = std::fs::read(&out_p).expect("missing received file");
        assert_eq!(bytes.len(), *len);
        assert_eq!(blake3::hash(&bytes).as_bytes(), exp_hash);
    });

    let total_mib = session.total_bytes as f64 / (1024.0 * 1024.0);
    println!(
        "SINGLE_PC_LOOPBACK_10K: staged 10000 files ({total_mib:.2} MiB) in {stage_ms:.1} ms ({:.0} files/s) | transferred+verified in {xfer_secs:.2}s ({:.0} files/s, {:.2} MB/s)",
        10_000.0 / (stage_ms / 1000.0).max(0.001),
        10_000.0 / xfer_secs,
        total_mib / xfer_secs
    );

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_e2e_mid_transfer_disconnect_restart_resume_and_encrypted_resume() {
    let root = std::env::temp_dir().join(format!("toss-e2e-resume-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    let cross_dir = root.join("cross");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();
    std::fs::create_dir_all(&cross_dir).unwrap();

    let file_size = 12 * CHUNK_SIZE + 123_456;
    let src_file = src_dir.join("big_video.bin");
    write_deterministic_file(&src_file, file_size, 0x37);
    let expected_hash = hash_file(src_file.clone()).await.unwrap();

    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let pw = "Toss#Resume2026";
    let session = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        Some(pw.to_string()),
    )
    .await
    .unwrap();

    set_sender_chunk_delay_ms(&sender, &session.transfer_id, 35);
    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        Some(pw.to_string()),
    )
    .await
    .unwrap();

    wait_until_bytes(&recv_sink, &recv_id, (4 * CHUNK_SIZE) as u64).await;
    // Simulate receiver shutdown / restart mid-transfer!
    receiver.shutdown().await;
    drop(receiver);

    let part_file = part_path(&dst_dir.join("big_video.bin"));
    assert!(part_file.is_file(), ".part must be preserved on restart");

    // Re-open fresh TossEngine on the SAME app_data_dir (sender is still running!).
    let recv_sink2 = Arc::new(TestEventSink::default());
    let receiver2 = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink2.clone(), true).unwrap());

    let db_row = receiver2.db.transfer(&recv_id).unwrap().unwrap();
    assert_eq!(db_row.status, ST_PAUSED);
    let db_item = receiver2.db.items(&recv_id).unwrap().pop().unwrap();
    assert!(db_item.verified_bytes >= CHUNK_SIZE as u64);
    let safe_chunk = db_item.verified_bytes / CHUNK_SIZE as u64;

    clear_sender_served_chunks(&sender, &session.transfer_id);
    set_sender_chunk_delay_ms(&sender, &session.transfer_id, 0);

    session::start_receive(
        &receiver2,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        Some(recv_id.clone()),
        Some(pw.to_string()),
    )
    .await
    .unwrap();

    let done = wait_for_done(&recv_sink2, &recv_id, 60).await;
    assert_eq!(done.status, ST_COMPLETED);

    let resumed_chunks = sender_served_chunks(&sender, &session.transfer_id);
    assert!(!resumed_chunks.is_empty());
    for (_, cidx) in &resumed_chunks {
        assert!(
            *cidx >= safe_chunk,
            "chunk {cidx} re-fetched below safe_chunk {safe_chunk}"
        );
    }
    assert_eq!(
        hash_file(dst_dir.join("big_video.bin")).await.unwrap(),
        expected_hash
    );

    // Cross-ticket resume (sender restarts with a NEW ticket)
    let session_a = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        None,
    )
    .await
    .unwrap();
    set_sender_chunk_delay_ms(&sender, &session_a.transfer_id, 35);
    let recv_a = session::start_receive(
        &receiver2,
        session_a.ticket.clone(),
        cross_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    wait_until_bytes(&recv_sink2, &recv_a, (4 * CHUNK_SIZE) as u64).await;
    session::pause_transfer(&receiver2, &recv_a).await.unwrap();
    let paused_a = wait_for_done(&recv_sink2, &recv_a, 20).await;
    assert_eq!(paused_a.status, ST_PAUSED);
    let cross_item = receiver2.db.items(&recv_a).unwrap().pop().unwrap();
    let cross_safe = cross_item.verified_bytes / CHUNK_SIZE as u64;
    assert!(cross_safe >= 1);

    session::cancel(&sender, &session_a.transfer_id).await.unwrap();
    let session_b = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        None,
    )
    .await
    .unwrap();
    let recv_b = session::start_receive(
        &receiver2,
        session_b.ticket.clone(),
        cross_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done_b = wait_for_done(&recv_sink2, &recv_b, 60).await;
    assert_eq!(done_b.status, ST_COMPLETED);
    for (_, cidx) in &sender_served_chunks(&sender, &session_b.transfer_id) {
        assert!(*cidx >= cross_safe);
    }
    assert_eq!(
        hash_file(cross_dir.join("big_video.bin")).await.unwrap(),
        expected_hash
    );

    sender.shutdown().await;
    receiver2.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_e2e_error_taxonomy_security_protocol_and_rotating_log() {
    let root = std::env::temp_dir().join(format!("toss-e2e-err-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    // 1. Path traversal & dangerous filename rejection (UNSAFE_PATH)
    for bad in [
        "",
        "..",
        "a/../b",
        "../outside.txt",
        "C:\\Windows\\cmd.exe",
        "\\\\server\\share\\x",
        "/etc/passwd",
        "foo\0bar.txt",
        "evil.txt:Zone.Identifier",
        "CON",
        "con.txt",
        "PRN",
        "NUL",
        "COM1",
        "LPT9.bin",
        "dir/trailing.",
        "dir/trailing ",
    ] {
        let err = sanitize_rel(bad).unwrap_err();
        assert!(matches!(err, TossError::UnsafePath), "bad={bad:?}, err={err:?}");
        assert_eq!(err.code(), "UNSAFE_PATH");
    }
    assert!(sanitize_rel("مجلد/تقرير ٢٠٢٦.pdf").is_ok());

    for risky in ["setup.exe", "installer.MSI", "run.bat", "script.cmd", "payload.ps1"] {
        assert!(is_high_risk_executable(Path::new(risky)));
    }
    for safe in ["report.pdf", "notes.txt", "photo.png"] {
        assert!(!is_high_risk_executable(Path::new(safe)));
    }

    // 2. Invalid ticket -> INVALID_TICKET (never CHUNK_CORRUPTED)
    for bad_ticket in ["", "NOT-A-TICKET", "TOSS-123", "TOSS-InvalidBase58Chars0OIl"] {
        let err = TossTicket::decode(bad_ticket).unwrap_err();
        assert!(matches!(err, TossError::InvalidTicket));
        assert_eq!(err.code(), "INVALID_TICKET");
    }

    // 3. Live endpoint checks: wrong password, offline sender, protocol mismatch
    let src_file = src_dir.join("secret.bin");
    write_deterministic_file(&src_file, 128 * 1024, 0x77);
    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let locked_sess = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        Some("CorrectPass!".to_string()),
    )
    .await
    .unwrap();

    let t0 = Instant::now();
    let wrong_pw_err = session::preview_ticket(
        &receiver,
        &locked_sess.ticket,
        Some("WrongPass!".to_string()),
    )
    .await
    .unwrap_err();
    assert!(matches!(wrong_pw_err, TossError::WrongPassword));
    assert_eq!(wrong_pw_err.code(), "WRONG_PASSWORD");
    assert!(t0.elapsed() >= Duration::from_millis(900));

    // Protocol version mismatch over real QUIC stream -> PROTOCOL_MISMATCH
    let parsed_ticket = TossTicket::decode(&locked_sess.ticket).unwrap();
    let ep = net_tune::bind_ephemeral_endpoint(true, None, true, Vec::new())
        .await
        .unwrap();
    let conn = ep.connect(parsed_ticket.addr.clone(), TOSS_ALPN).await.unwrap();
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    write_request(
        &mut send,
        &WireRequest::GetManifest(Handshake {
            protocol_version: PROTOCOL_VERSION + 99,
            session_id: parsed_ticket.session_id,
            auth_proof: [0u8; 32],
            flags: 0,
        }),
    )
    .await
    .unwrap();
    let _ = send.finish();
    let ack = crate::core::protocol::read_ack(&mut recv).await.unwrap();
    assert_eq!(ack.status, WireStatus::ProtocolMismatch);
    assert_eq!(ack.status.into_error().code(), "PROTOCOL_MISMATCH");
    let bad_ack_err = Ack::from_bytes([99, 0, 0, 0]).unwrap_err();
    assert!(matches!(bad_ack_err, TossError::ProtocolMismatch(_)));
    let _ = ep.close().await;

    // Offline sender -> SENDER_OFFLINE (never CHUNK_CORRUPTED)
    session::cancel(&sender, &locked_sess.transfer_id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let offline_err = session::preview_ticket(&receiver, &locked_sess.ticket, Some("CorrectPass!".to_string()))
        .await
        .unwrap_err();
    assert!(
        matches!(offline_err, TossError::SenderOffline),
        "expected SenderOffline, got {offline_err:?}"
    );
    assert_eq!(offline_err.code(), "SENDER_OFFLINE");

    // 4. Tampered AEAD chunk -> CHUNK_CORRUPTED
    let sc = SessionCrypto::derive_from_password(
        &Zeroizing::new("pw".to_string()),
        [1u8; 16],
        [2u8; 16],
        [3u8; 12],
    )
    .unwrap();
    let mut buf = b"hello-encrypted-chunk-payload".to_vec();
    let tag = sc.encrypt_chunk_in_place(0, 7, true, &mut buf).unwrap();
    buf[5] ^= 0x01;
    let tamper_err = sc.decrypt_chunk_in_place(0, 7, true, &mut buf, &tag).unwrap_err();
    assert!(matches!(tamper_err, TossError::ChunkCorrupted(_)));
    assert_eq!(tamper_err.code(), "CHUNK_CORRUPTED");

    // 5. Rotating log file test (2 MiB rotation threshold)
    let log_path = root.join("logs").join("toss.log");
    let writer = RotatingFileWriter::new_at(log_path.clone(), 2 * 1024 * 1024).unwrap();
    let chunk = vec![b'X'; 512 * 1024];
    for _ in 0..5 {
        writer.write_bytes(&chunk).unwrap();
    }
    writer.flush().unwrap();
    assert!(log_path.is_file());
    assert!(backup_path(&log_path).is_file(), "toss.log.1 must exist after >2 MiB");

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_compact_toss_ticket_roundtrip_and_sanitized_progress() {
    let sk1 = SecretKey::generate();
    let sk2 = SecretKey::generate();
    let std_relay: RelayUrl = "https://euc1-1.relay.n0.iroh.link./".parse().unwrap();
    let custom_relay: RelayUrl = "https://relay.custom-example.net:3443/".parse().unwrap();

    let multi_addr = EndpointAddr::new(sk1.public())
        .with_relay_url(std_relay.clone())
        .with_ip_addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 24)), 51820))
        .with_ip_addr(SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 1, 2, 3, 4)),
            51820,
        ));

    let sid1 = crypto::random_bytes::<16>().unwrap();
    let sid2 = crypto::random_bytes::<16>().unwrap();
    let salt = crypto::random_bytes::<16>().unwrap();
    let nonce = crypto::random_bytes::<12>().unwrap();

    let unlocked = TossTicket {
        version: 2,
        addr: multi_addr.clone(),
        session_id: sid1,
        locked: false,
        salt: [0u8; 16],
        base_nonce: [0u8; 12],
    };
    let locked = TossTicket {
        version: 2,
        addr: multi_addr.clone(),
        session_id: sid2,
        locked: true,
        salt,
        base_nonce: nonce,
    };

    let compact_u = unlocked.encode().unwrap();
    let compact_l = locked.encode().unwrap();
    assert!(compact_u.starts_with("TOSS-"));
    assert!(compact_l.starts_with("TOSS-"));

    let dec_u = TossTicket::decode(&compact_u).unwrap();
    assert_eq!(dec_u.addr.id, sk1.public());
    assert_eq!(dec_u.session_id, sid1);
    assert!(!dec_u.locked);
    assert_eq!(
        dec_u.addr.relay_urls().next().map(|u| u.as_str()),
        Some(std_relay.as_str())
    );
    assert_eq!(
        dec_u.addr.ip_addrs().next().copied(),
        Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 24)), 51820))
    );

    let dec_l = TossTicket::decode(&compact_l).unwrap();
    assert!(dec_l.locked);
    assert_eq!(dec_l.salt, salt);
    assert_eq!(dec_l.base_nonce, nonce);

    let custom_ticket = TossTicket {
        version: 2,
        addr: EndpointAddr::new(sk2.public()).with_relay_url(custom_relay.clone()),
        session_id: sid1,
        locked: false,
        salt: [0u8; 16],
        base_nonce: [0u8; 12],
    };
    let dec_custom = TossTicket::decode(&custom_ticket.encode().unwrap()).unwrap();
    assert_eq!(
        dec_custom.addr.relay_urls().next().map(|u| u.as_str()),
        Some(custom_relay.as_str())
    );

    let legacy_v1 = unlocked.encode_legacy_v1().unwrap();
    let dec_v1 = TossTicket::decode(&legacy_v1).unwrap();
    assert_eq!(dec_v1.addr.id, sk1.public());

    let (bytes, pct, spd) = sanitize_progress(2_500_000_000_000, 100, 2_500_000_000_000, 10, 10, 5.0);
    assert_eq!(bytes, 2_500_000_000_000);
    assert_eq!(pct, 100.0);
    assert_eq!(spd, 5.0);
}

#[test]
fn test_display_name_extraction_single_nested_and_multi() {
    let root = std::env::temp_dir().join(format!("toss-test-disp-{}", uuid::Uuid::new_v4()));
    let folder = root.join("yt-short");
    let nested = folder.join("sub_a").join("sub_b");
    std::fs::create_dir_all(&nested).unwrap();
    let single_file = root.join("video.mp4");
    let extra_1 = root.join("notes.txt");
    let extra_2 = root.join("cover.png");
    std::fs::write(&single_file, b"v").unwrap();
    std::fs::write(nested.join("clip.mp4"), b"c").unwrap();
    std::fs::write(&extra_1, b"1").unwrap();
    std::fs::write(&extra_2, b"2").unwrap();

    let d_file = display::compute_send_display_info(&[single_file.to_string_lossy().to_string()]);
    assert_eq!(d_file.display_name, "video.mp4");
    assert!(!d_file.is_folder);

    let d_folder = display::compute_send_display_info(&[folder.to_string_lossy().to_string()]);
    assert_eq!(d_folder.display_name, "yt-short");
    assert!(d_folder.is_folder);

    let d_multi = display::compute_send_display_info(&[
        folder.to_string_lossy().to_string(),
        extra_1.to_string_lossy().to_string(),
        extra_2.to_string_lossy().to_string(),
    ]);
    assert_eq!(d_multi.display_name, "yt-short");
    assert_eq!(d_multi.extra_count, 2);

    let _ = TransferRow {
        id: String::new(),
        direction: DIR_SEND.to_string(),
        status: ST_IN_PROGRESS.to_string(),
        ticket: String::new(),
        display_name: String::new(),
        extra_count: 0,
        is_folder: false,
        source_path: None,
        created_at: 0,
        total_files: 0,
        completed_files: 0,
        total_bytes: 0,
        bytes_transferred: 0,
        target_dir: None,
        locked: false,
        owner_instance: String::new(),
    };
    let _ = (IT_PENDING, ST_CANCELED);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_e2e_concurrent_mixed_large_and_tiny_throughput() {
    let root = std::env::temp_dir().join(format!("toss-e2e-mixed-conc-{}", uuid::Uuid::new_v4()));
    let shared_app_dir = root.join("shared_app_data");
    let src_dir = root.join("src_mixed");
    let dst_dir = root.join("dst_mixed");
    std::fs::create_dir_all(src_dir.join("js")).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    let mut expected_hashes: Vec<(String, [u8; 32], usize)> = (0..500usize)
        .into_par_iter()
        .map(|i| {
            let len = 512 + ((i * 97) % (3 * 1024 + 512));
            let mut data = vec![0u8; len];
            for (k, b) in data.iter_mut().enumerate() {
                *b = ((i + k * 7) & 0xFF) as u8;
            }
            let rel = format!("src_mixed/js/chunk_{i:04}.js");
            let path = root.join(&rel);
            std::fs::write(&path, &data).unwrap();
            let hash = *blake3::hash(&data).as_bytes();
            (rel, hash, len)
        })
        .collect();

    for m in 0..2usize {
        let len = 512 * 1024 + m * 12345;
        let rel = format!("src_mixed/medium_{m}.bin");
        let path = root.join(&rel);
        write_deterministic_file(&path, len, (0x20 + m) as u8);
        let bytes = std::fs::read(&path).unwrap();
        expected_hashes.push((rel, *blake3::hash(&bytes).as_bytes(), len));
    }

    let large_len = 36 * CHUNK_SIZE + 1234;
    let large_rel = "src_mixed/large_clip.bin".to_string();
    let large_path = root.join(&large_rel);
    write_deterministic_file(&large_path, large_len, 0x7A);
    let large_hash_hex = hash_file(large_path.clone()).await.unwrap();

    let sender_sink = Arc::new(TestEventSink::default());
    let recv_sink = Arc::new(TestEventSink::default());
    let sender = Arc::new(TossEngine::init(shared_app_dir.clone(), sender_sink, true).unwrap());
    let receiver = Arc::new(TossEngine::init(shared_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let session = session::start_send(
        &sender,
        vec![src_dir.to_string_lossy().to_string()],
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.total_files, 503);

    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done = wait_for_done(&recv_sink, &recv_id, 120).await;
    assert_eq!(done.status, ST_COMPLETED);
    let secs = t0.elapsed().as_secs_f64().max(0.001);
    let total_mib = session.total_bytes as f64 / (1024.0 * 1024.0);
    println!(
        "SINGLE_PC_LOOPBACK_MIXED_503: {total_mib:.2} MiB (500 tiny + 2 medium + 1 large 36MiB) in {secs:.2}s ({:.2} MB/s)",
        total_mib / secs
    );

    assert_eq!(recv_sink.ready_list(&recv_id).len(), 503);
    expected_hashes.par_iter().for_each(|(rel, exp_hash, len)| {
        let out_p = dst_dir.join(rel);
        let bytes = std::fs::read(&out_p).expect("missing received file");
        assert_eq!(bytes.len(), *len);
        assert_eq!(blake3::hash(&bytes).as_bytes(), exp_hash);
    });
    assert_eq!(
        hash_file(dst_dir.join(&large_rel)).await.unwrap(),
        large_hash_hex
    );

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_e2e_sender_restart_restores_share_and_receiver_resumes() {
    let root = std::env::temp_dir().join(format!("toss-e2e-send-restore-{}", uuid::Uuid::new_v4()));
    let send_app_dir = root.join("send_app");
    let recv_app_dir = root.join("recv_app");
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();

    let file_size = 10 * CHUNK_SIZE + 4321;
    let src_file = src_dir.join("game_clip.bin");
    write_deterministic_file(&src_file, file_size, 0x5A);
    let expected_hash = hash_file(src_file.clone()).await.unwrap();

    let sender = Arc::new(
        TossEngine::init(send_app_dir.clone(), Arc::new(TestEventSink::default()), true).unwrap(),
    );
    let recv_sink = Arc::new(TestEventSink::default());
    let receiver = Arc::new(TossEngine::init(recv_app_dir.clone(), recv_sink.clone(), true).unwrap());

    let pw = "Restore#2026";
    let session = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        Some(pw.to_string()),
    )
    .await
    .unwrap();
    set_sender_chunk_delay_ms(&sender, &session.transfer_id, 35);

    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        Some(pw.to_string()),
    )
    .await
    .unwrap();
    wait_until_bytes(&recv_sink, &recv_id, (3 * CHUNK_SIZE) as u64).await;

    // Sender quits Toss mid-transfer.
    sender.shutdown().await;
    drop(sender);

    // The receiver keeps waiting for the sender instead of failing.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        recv_sink.latest_error(&recv_id).is_none(),
        "receiver must keep retrying while the sender is offline"
    );

    // Sender opens Toss again: the share comes back with the same identity and keys.
    let sender2 = Arc::new(
        TossEngine::init(send_app_dir.clone(), Arc::new(TestEventSink::default()), true).unwrap(),
    );
    assert_eq!(
        sender2.db.transfer(&session.transfer_id).unwrap().unwrap().status,
        ST_PAUSED
    );
    let restored = session::restore_send_sessions(&sender2).await;
    assert_eq!(restored, vec![session.transfer_id.clone()]);
    assert_eq!(
        sender2.db.transfer(&session.transfer_id).unwrap().unwrap().status,
        ST_IN_PROGRESS
    );

    let old_ticket = TossTicket::decode(&session.ticket).unwrap();
    let new_addr = {
        let sessions = sender2.send_sessions.lock().unwrap();
        sessions.get(&session.transfer_id).unwrap().endpoint.addr()
    };
    assert_eq!(new_addr.id, old_ticket.addr.id, "restored share must keep its EndpointId");

    // Loopback tests have no relay/discovery to find the new port, so hand the receiver
    // the same ticket (same id, session and keys) carrying the restored socket address.
    session::pause_transfer(&receiver, &recv_id).await.unwrap();
    let paused = wait_for_done(&recv_sink, &recv_id, 20).await;
    assert_eq!(paused.status, ST_PAUSED);
    let refreshed_ticket = TossTicket {
        addr: new_addr,
        ..old_ticket
    }
    .encode()
    .unwrap();

    session::start_receive(
        &receiver,
        refreshed_ticket,
        dst_dir.to_string_lossy().to_string(),
        Some(recv_id.clone()),
        Some(pw.to_string()),
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while recv_sink.latest_done(&recv_id).map(|d| d.status) != Some(ST_COMPLETED.to_string()) {
        assert!(Instant::now() < deadline, "resumed download did not complete");
        let _ = tokio::time::timeout(Duration::from_millis(50), recv_sink.notify.notified()).await;
    }
    assert_eq!(
        hash_file(dst_dir.join("game_clip.bin")).await.unwrap(),
        expected_hash
    );

    // Finished shares are no longer restored on the next launch.
    sender2.shutdown().await;
    drop(sender2);
    let sender3 = Arc::new(
        TossEngine::init(send_app_dir.clone(), Arc::new(TestEventSink::default()), true).unwrap(),
    );
    assert!(session::restore_send_sessions(&sender3).await.is_empty());

    sender3.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Loopback throughput benchmark for one large file. Run with:
/// `cargo test --release --lib bench_large_file -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn bench_large_file_loopback_throughput() {
    let root = std::env::temp_dir().join(format!("toss-bench-large-{}", uuid::Uuid::new_v4()));
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();
    let size_mib: usize = std::env::var("TOSS_BENCH_MIB").ok().and_then(|v| v.parse().ok()).unwrap_or(1024);
    let src_file = src_dir.join("big.bin");
    write_deterministic_file(&src_file, size_mib * 1024 * 1024, 0x42);

    let sender = Arc::new(TossEngine::init(root.join("s"), Arc::new(TestEventSink::default()), true).unwrap());
    let recv_sink = Arc::new(TestEventSink::default());
    let receiver = Arc::new(TossEngine::init(root.join("r"), recv_sink.clone(), true).unwrap());
    let session = session::start_send(&sender, vec![src_file.to_string_lossy().to_string()], None)
        .await
        .unwrap();
    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        session.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    let done = wait_for_done(&recv_sink, &recv_id, 600).await;
    assert_eq!(done.status, ST_COMPLETED);
    let secs = t0.elapsed().as_secs_f64();
    println!(
        "BENCH_LARGE: {size_mib} MiB in {secs:.2}s = {:.1} MiB/s ({:.0} Mbit/s)",
        size_mib as f64 / secs,
        size_mib as f64 * 8.388_608 / secs
    );
    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Raw QUIC loopback ceiling (no disk, no hashing). Run with:
/// `cargo test --release --lib bench_raw_quic -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn bench_raw_quic_loopback() {
    const ALPN: &[u8] = b"toss-bench";
    let server = net_tune::bind_ephemeral_endpoint(true, None, true, vec![ALPN.to_vec()])
        .await
        .unwrap();
    let client = net_tune::bind_ephemeral_endpoint(true, None, true, Vec::new())
        .await
        .unwrap();
    let total: u64 = 1024 * 1024 * 1024;
    for streams in [1usize, 4] {
        let addr = server.addr();
        let srv = server.clone();
        let accept = tokio::spawn(async move {
            let conn = srv.accept().await.unwrap().await.unwrap();
            let mut tasks = Vec::new();
            for _ in 0..streams {
                let mut recv = conn.accept_uni().await.unwrap();
                tasks.push(tokio::spawn(async move {
                    let mut buf = vec![0u8; 1 << 20];
                    let mut n = 0u64;
                    while let Some(k) = recv.read(&mut buf).await.unwrap() {
                        n += k as u64;
                    }
                    n
                }));
            }
            let mut sum = 0;
            for t in tasks {
                sum += t.await.unwrap();
            }
            (conn, sum)
        });
        let conn = client.connect(addr, ALPN).await.unwrap();
        let t0 = Instant::now();
        let mut senders = Vec::new();
        for _ in 0..streams {
            let conn = conn.clone();
            senders.push(tokio::spawn(async move {
                let mut send = conn.open_uni().await.unwrap();
                let chunk = vec![7u8; 1 << 20];
                let per = total / streams as u64;
                let mut sent = 0u64;
                while sent < per {
                    send.write_all(&chunk).await.unwrap();
                    sent += chunk.len() as u64;
                }
                send.finish().unwrap();
                send.stopped().await.ok();
            }));
        }
        for s in senders {
            s.await.unwrap();
        }
        let (_c, got) = accept.await.unwrap();
        let secs = t0.elapsed().as_secs_f64();
        println!(
            "BENCH_RAW_QUIC streams={streams}: {} MiB in {secs:.2}s = {:.0} Mbit/s",
            got >> 20,
            got as f64 * 8.0 / 1e6 / secs
        );
        conn.close(0u32.into(), b"done");
    }
    client.close().await;
    server.close().await;
}
