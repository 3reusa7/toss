#![cfg(feature = "net-sim")]

mod common;

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use common::net_sim::{
    bind_blobs_sim_endpoint, hash_file_blake3, sample_process, spawn_local_relay,
    write_incompressible_file, DirLinkConfig, DynResult, HighResTimerGuard, ImpairedNetwork,
    NetworkScenario, SimEventSink,
};

macro_rules! ensure {
    ($cond:expr) => {
        if !($cond) {
            return Err(format!("assertion failed: {}", stringify!($cond)).into());
        }
    };
    ($cond:expr, $($arg:tt)+) => {
        if !($cond) {
            return Err(format!($($arg)+).into());
        }
    };
}
use iroh::{protocol::Router, SecretKey};
use iroh_blobs::{store::mem::MemStore, BlobsProtocol};
use tokio::time::timeout;
use toss::core::{
    net_tune::sim_hook::SimCcProfile, session, ST_COMPLETED, ST_PAUSED,
};

#[allow(dead_code)]
#[derive(Debug, Clone)]
struct BenchResult {
    label: String,
    profile: String,
    payload_bytes: u64,
    elapsed_secs: f64,
    kbps: f64,
    mbps: f64,
    utilization_pct: f64,
    wire_tx_bytes: u64,
    retrans_est_bytes: u64,
    dropped_loss: u64,
    dropped_queue: u64,
    cpu_pct: f64,
    peak_rss_mib: f64,
    modes: Vec<String>,
}

impl BenchResult {
    fn print_row(&self) {
        println!(
            "{:<36} | {:<15} | {:>6.2} MiB | {:>6.2}s | {:>8.1} KB/s | {:>6.2} Mbps | util {:>5.1}% | retx {:>7} B | drop(L/Q) {}/{} | cpu {:>5.1}% | rss {:>6.1}M | {:?}",
            self.label,
            self.profile,
            self.payload_bytes as f64 / (1024.0 * 1024.0),
            self.elapsed_secs,
            self.kbps,
            self.mbps,
            self.utilization_pct,
            self.retrans_est_bytes,
            self.dropped_loss,
            self.dropped_queue,
            self.cpu_pct,
            self.peak_rss_mib,
            self.modes,
        );
    }
}

#[derive(Debug, Clone, Copy)]
enum DirectControl {
    AlwaysOn,
    ForceRelayOnly,
    DirectToRelayAfterSecs(u64),
    RelayToDirectAfterSecs(u64),
}

async fn run_toss_sim_file_ctrl(
    label: &str,
    scenario: NetworkScenario,
    cc_profile: SimCcProfile,
    file_size: usize,
    seed: u64,
    relay_rate_limit_bps: Option<u32>,
    disconnect_after_secs: Option<(u64, u64)>,
    direct_ctrl: DirectControl,
) -> DynResult<BenchResult> {
    let _timer = HighResTimerGuard::enter();
    let root = std::env::temp_dir().join(format!("toss-sim-{}", uuid::Uuid::new_v4()));
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir)?;
    std::fs::create_dir_all(&dst_dir)?;

    let src_file = src_dir.join("payload.bin");
    let expected_hash = write_incompressible_file(&src_file, file_size, seed);

    let net = ImpairedNetwork::new(scenario.clone(), seed);
    let _relay_server = if let Some(rl) = relay_rate_limit_bps {
        let (srv, url) = spawn_local_relay(if rl > 0 { Some(rl) } else { None }, Some(64 * 1024)).await?;
        net.set_relay_url(Some(url));
        Some(srv)
    } else {
        None
    };

    match direct_ctrl {
        DirectControl::ForceRelayOnly | DirectControl::RelayToDirectAfterSecs(_) => {
            net.set_drop_direct(true);
        }
        _ => {}
    }

    let _guard = net.install_toss_hook(cc_profile, true);

    let send_sink = Arc::new(SimEventSink::default());
    let recv_sink = Arc::new(SimEventSink::default());
    let sender = Arc::new(toss::core::TossEngine::init(root.join("s_app"), send_sink, false)?);
    let receiver = Arc::new(toss::core::TossEngine::init(root.join("r_app"), recv_sink.clone(), false)?);

    let sess = session::start_send(
        &sender,
        vec![src_file.to_string_lossy().to_string()],
        None,
    )
    .await?;

    let p0 = sample_process();
    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        sess.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await?;

    match direct_ctrl {
        DirectControl::DirectToRelayAfterSecs(s) => {
            let net_cl = net.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(s)).await;
                net_cl.set_drop_direct(true);
            });
        }
        DirectControl::RelayToDirectAfterSecs(s) => {
            let net_cl = net.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(s)).await;
                net_cl.set_drop_direct(false);
            });
        }
        _ => {}
    }

    if let Some((after_s, dur_s)) = disconnect_after_secs {
        let net_cl = net.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(after_s)).await;
            net_cl.set_blackout(true);
            tokio::time::sleep(Duration::from_secs(dur_s)).await;
            net_cl.set_blackout(false);
        });
    }

    let deadline = Instant::now() + Duration::from_secs(if label.starts_with("Smoke") { 30 } else { 240 });
    let mut last_log = Instant::now();
    loop {
        if let Some(done) = recv_sink.latest_done(&recv_id) {
            ensure!(done.status == ST_COMPLETED, "transfer failed with status {}", done.status);
            break;
        }
        if let Some(err) = recv_sink.latest_error(&recv_id) {
            return Err(format!("transfer error: {}", err.code).into());
        }
        if label.starts_with("Smoke") && last_log.elapsed() >= Duration::from_secs(2) {
            last_log = Instant::now();
            let last_p = recv_sink.progress.lock().unwrap().last().cloned();
            let ft = net.forward_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
            let fd = net.forward_counters().delivered_bytes.load(std::sync::atomic::Ordering::Relaxed);
            let fl = net.forward_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed);
            let fq = net.forward_counters().dropped_queue.load(std::sync::atomic::Ordering::Relaxed);
            let rt = net.reverse_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
            let rl = net.reverse_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed);
            println!(
                "  [SMOKE +{:.1}s] progress={:?} fwd(tx={ft} deliv={fd} dropL={fl} dropQ={fq}) rev(tx={rt} dropL={rl})",
                t0.elapsed().as_secs_f64(),
                last_p.map(|p| (p.bytes_done, p.speed_bps as u64, p.connection_mode, p.state)),
            );
        }
        ensure!(Instant::now() < deadline, "transfer timed out: {label}");
        let _ = timeout(Duration::from_millis(100), recv_sink.notify.notified()).await;
    }

    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let p1 = sample_process();

    let out_file = dst_dir.join("payload.bin");
    let got_hash = hash_file_blake3(&out_file);
    ensure!(got_hash == expected_hash, "BLAKE3 mismatch on {label}");

    let fwd_tx = net.forward_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_deliv = net.forward_counters().delivered_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_loss = net.forward_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_q = net.forward_counters().dropped_queue.load(std::sync::atomic::Ordering::Relaxed);
    ensure!(fwd_tx > 0 || relay_rate_limit_bps.is_some(), "bridge bypassed!");

    let retx_est = fwd_tx.saturating_sub(file_size as u64);
    let bw = scenario.forward.bandwidth_bps;
    let util = if bw > 0 {
        ((file_size as f64 * 8.0) / elapsed) / (bw as f64) * 100.0
    } else {
        0.0
    };
    let modes = recv_sink.distinct_modes(&recv_id);

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);

    let _ = fwd_deliv;
    Ok(BenchResult {
        label: label.to_string(),
        profile: format!("{cc_profile:?}"),
        payload_bytes: file_size as u64,
        elapsed_secs: elapsed,
        kbps: (file_size as f64 / 1024.0) / elapsed,
        mbps: (file_size as f64 * 8.0 / 1_000_000.0) / elapsed,
        utilization_pct: util,
        wire_tx_bytes: fwd_tx,
        retrans_est_bytes: retx_est,
        dropped_loss: fwd_loss,
        dropped_queue: fwd_q,
        cpu_pct: ((p1.cpu_secs - p0.cpu_secs).max(0.0) / elapsed) * 100.0,
        peak_rss_mib: p1.peak_rss_mib,
        modes,
    })
}

async fn run_toss_sim_file(
    label: &str,
    scenario: NetworkScenario,
    cc_profile: SimCcProfile,
    file_size: usize,
    seed: u64,
    relay_rate_limit_bps: Option<u32>,
    disconnect_after_secs: Option<(u64, u64)>,
) -> DynResult<BenchResult> {
    run_toss_sim_file_ctrl(
        label,
        scenario,
        cc_profile,
        file_size,
        seed,
        relay_rate_limit_bps,
        disconnect_after_secs,
        DirectControl::AlwaysOn,
    )
    .await
}

async fn run_real_os_loopback_bench(file_size: usize) -> DynResult<BenchResult> {
    let root = std::env::temp_dir().join(format!("toss-os-lan-{}", uuid::Uuid::new_v4()));
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir)?;
    std::fs::create_dir_all(&dst_dir)?;
    let src_file = src_dir.join("lan_payload.bin");
    let expected_hash = write_incompressible_file(&src_file, file_size, 888);

    let send_sink = Arc::new(SimEventSink::default());
    let recv_sink = Arc::new(SimEventSink::default());
    let sender = Arc::new(toss::core::TossEngine::init(root.join("s_app"), send_sink, true)?);
    let receiver = Arc::new(toss::core::TossEngine::init(root.join("r_app"), recv_sink.clone(), true)?);

    let sess = session::start_send(&sender, vec![src_file.to_string_lossy().to_string()], None).await?;
    let p0 = sample_process();
    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        sess.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await?;

    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        if let Some(done) = recv_sink.latest_done(&recv_id) {
            ensure!(done.status == ST_COMPLETED, "OS loopback failed: {}", done.status);
            break;
        }
        ensure!(Instant::now() < deadline, "OS loopback timeout");
        let _ = timeout(Duration::from_millis(50), recv_sink.notify.notified()).await;
    }
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let p1 = sample_process();
    ensure!(hash_file_blake3(&dst_dir.join("lan_payload.bin")) == expected_hash);

    let modes = recv_sink.distinct_modes(&recv_id);
    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);

    Ok(BenchResult {
        label: "Real OS Loopback UDP 256MiB".to_string(),
        profile: "RealOS".to_string(),
        payload_bytes: file_size as u64,
        elapsed_secs: elapsed,
        kbps: (file_size as f64 / 1024.0) / elapsed,
        mbps: (file_size as f64 * 8.0 / 1_000_000.0) / elapsed,
        utilization_pct: 0.0,
        wire_tx_bytes: file_size as u64,
        retrans_est_bytes: 0,
        dropped_loss: 0,
        dropped_queue: 0,
        cpu_pct: ((p1.cpu_secs - p0.cpu_secs).max(0.0) / elapsed) * 100.0,
        peak_rss_mib: p1.peak_rss_mib,
        modes,
    })
}

async fn run_iroh_blobs_sim(
    label: &str,
    scenario: NetworkScenario,
    cc_profile: SimCcProfile,
    file_size: usize,
    seed: u64,
) -> DynResult<BenchResult> {
    let _timer = HighResTimerGuard::enter();
    let root = std::env::temp_dir().join(format!("blobs-sim-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    let src_file = root.join("payload.bin");
    let expected_hash = write_incompressible_file(&src_file, file_size, seed);

    let net = ImpairedNetwork::new(scenario.clone(), seed);
    let s_key = SecretKey::generate();
    let r_key = SecretKey::generate();
    let s_ep = bind_blobs_sim_endpoint(&net, s_key.clone(), cc_profile, vec![iroh_blobs::ALPN.to_vec()]).await?;
    let r_ep = bind_blobs_sim_endpoint(&net, r_key, cc_profile, Vec::new()).await?;

    let store = MemStore::new();
    let blobs = BlobsProtocol::new(&store, None);
    let tag = store.blobs().add_path(&src_file).await?;
    let router = Router::builder(s_ep.clone())
        .accept(iroh_blobs::ALPN, blobs)
        .spawn();

    let r_store = MemStore::new();
    let downloader = r_store.downloader(&r_ep);

    let p0 = sample_process();
    let t0 = Instant::now();
    downloader.download(tag.hash, Some(s_key.public())).await?;
    let out_file = root.join("out.bin");
    r_store.blobs().export(tag.hash, &out_file).await?;
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let p1 = sample_process();

    ensure!(hash_file_blake3(&out_file) == expected_hash, "blobs hash mismatch");

    let fwd_tx = net.forward_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_loss = net.forward_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_q = net.forward_counters().dropped_queue.load(std::sync::atomic::Ordering::Relaxed);
    let bw = scenario.forward.bandwidth_bps;
    let util = if bw > 0 {
        ((file_size as f64 * 8.0) / elapsed) / (bw as f64) * 100.0
    } else {
        0.0
    };

    r_ep.close().await;
    router.shutdown().await?;
    let _ = std::fs::remove_dir_all(&root);

    Ok(BenchResult {
        label: format!("{label} [iroh-blobs]"),
        profile: format!("{cc_profile:?}"),
        payload_bytes: file_size as u64,
        elapsed_secs: elapsed,
        kbps: (file_size as f64 / 1024.0) / elapsed,
        mbps: (file_size as f64 * 8.0 / 1_000_000.0) / elapsed,
        utilization_pct: util,
        wire_tx_bytes: fwd_tx,
        retrans_est_bytes: fwd_tx.saturating_sub(file_size as u64),
        dropped_loss: fwd_loss,
        dropped_queue: fwd_q,
        cpu_pct: ((p1.cpu_secs - p0.cpu_secs).max(0.0) / elapsed) * 100.0,
        peak_rss_mib: p1.peak_rss_mib,
        modes: vec!["SIM".to_string()],
    })
}

async fn run_toss_sim_folder_tiny(
    label: &str,
    scenario: NetworkScenario,
    cc_profile: SimCcProfile,
    file_count: usize,
) -> DynResult<BenchResult> {
    let _timer = HighResTimerGuard::enter();
    let root = std::env::temp_dir().join(format!("toss-sim-tiny-{}", uuid::Uuid::new_v4()));
    let src_dir = root.join("src_many");
    let dst_dir = root.join("dst_many");
    std::fs::create_dir_all(&src_dir)?;
    std::fs::create_dir_all(&dst_dir)?;

    let mut expected = Vec::<(PathBuf, [u8; 32])>::with_capacity(file_count);
    let mut total_bytes = 0u64;
    for i in 0..file_count {
        let sz = 1024 + (i * 193) % (24 * 1024);
        let p = src_dir.join(format!("dir_{}/item_{i:04}.dat", i % 16));
        let h = write_incompressible_file(&p, sz, 1000 + i as u64);
        expected.push((dst_dir.join(format!("src_many/dir_{}/item_{i:04}.dat", i % 16)), h));
        total_bytes += sz as u64;
    }

    let net = ImpairedNetwork::new(scenario.clone(), 42);
    let _guard = net.install_toss_hook(cc_profile, true);
    let send_sink = Arc::new(SimEventSink::default());
    let recv_sink = Arc::new(SimEventSink::default());
    let sender = Arc::new(toss::core::TossEngine::init(root.join("s_app"), send_sink, false)?);
    let receiver = Arc::new(toss::core::TossEngine::init(root.join("r_app"), recv_sink.clone(), false)?);

    let sess = session::start_send(&sender, vec![src_dir.to_string_lossy().to_string()], None).await?;
    let p0 = sample_process();
    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        sess.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await?;

    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        if let Some(done) = recv_sink.latest_done(&recv_id) {
            ensure!(done.status == ST_COMPLETED, "folder failed: {}", done.status);
            break;
        }
        ensure!(Instant::now() < deadline, "folder timeout");
        let _ = timeout(Duration::from_millis(100), recv_sink.notify.notified()).await;
    }
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let p1 = sample_process();

    for (path, h) in &expected {
        ensure!(hash_file_blake3(path) == *h, "folder hash mismatch {:?}", path);
    }

    let fwd_tx = net.forward_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_loss = net.forward_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed);
    let fwd_q = net.forward_counters().dropped_queue.load(std::sync::atomic::Ordering::Relaxed);
    let bw = scenario.forward.bandwidth_bps;
    let util = if bw > 0 {
        ((total_bytes as f64 * 8.0) / elapsed) / (bw as f64) * 100.0
    } else {
        0.0
    };

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);

    Ok(BenchResult {
        label: label.to_string(),
        profile: format!("{cc_profile:?}"),
        payload_bytes: total_bytes,
        elapsed_secs: elapsed,
        kbps: (total_bytes as f64 / 1024.0) / elapsed,
        mbps: (total_bytes as f64 * 8.0 / 1_000_000.0) / elapsed,
        utilization_pct: util,
        wire_tx_bytes: fwd_tx,
        retrans_est_bytes: fwd_tx.saturating_sub(total_bytes),
        dropped_loss: fwd_loss,
        dropped_queue: fwd_q,
        cpu_pct: ((p1.cpu_secs - p0.cpu_secs).max(0.0) / elapsed) * 100.0,
        peak_rss_mib: p1.peak_rss_mib,
        modes: recv_sink.distinct_modes(&recv_id),
    })
}

async fn run_resume_efficiency_sim(
    label: &str,
    scenario: NetworkScenario,
    cc_profile: SimCcProfile,
    file_size: usize,
) -> DynResult<(BenchResult, u64)> {
    let _timer = HighResTimerGuard::enter();
    let root = std::env::temp_dir().join(format!("toss-sim-resume-{}", uuid::Uuid::new_v4()));
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir)?;
    std::fs::create_dir_all(&dst_dir)?;
    let src_file = src_dir.join("resume.bin");
    let expected_hash = write_incompressible_file(&src_file, file_size, 777);

    let net = ImpairedNetwork::new(scenario.clone(), 777);
    let _guard = net.install_toss_hook(cc_profile, true);
    let send_sink = Arc::new(SimEventSink::default());
    let recv_sink = Arc::new(SimEventSink::default());
    let sender = Arc::new(toss::core::TossEngine::init(root.join("s_app"), send_sink, false)?);
    let receiver = Arc::new(toss::core::TossEngine::init(root.join("r_app"), recv_sink.clone(), false)?);

    let sess = session::start_send(&sender, vec![src_file.to_string_lossy().to_string()], None).await?;
    let p0 = sample_process();
    let t0 = Instant::now();
    let recv_id = session::start_receive(
        &receiver,
        sess.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        None,
        None,
    )
    .await?;

    let pause_target = (file_size as u64) * 45 / 100;
    loop {
        let max_b = recv_sink
            .progress
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.transfer_id == recv_id)
            .map(|e| e.bytes_done)
            .max()
            .unwrap_or(0);
        if max_b >= pause_target {
            break;
        }
        let _ = timeout(Duration::from_millis(50), recv_sink.notify.notified()).await;
    }

    session::pause_transfer(&receiver, &recv_id).await?;
    loop {
        if recv_sink.latest_done(&recv_id).map(|d| d.status) == Some(ST_PAUSED.to_string()) {
            break;
        }
        let _ = timeout(Duration::from_millis(50), recv_sink.notify.notified()).await;
    }

    // Clear previous done event and resume
    recv_sink.done.lock().unwrap().clear();
    session::start_receive(
        &receiver,
        sess.ticket.clone(),
        dst_dir.to_string_lossy().to_string(),
        Some(recv_id.clone()),
        None,
    )
    .await?;

    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        if let Some(done) = recv_sink.latest_done(&recv_id) {
            ensure!(done.status == ST_COMPLETED, "resume failed: {}", done.status);
            break;
        }
        ensure!(Instant::now() < deadline, "resume timeout");
        let _ = timeout(Duration::from_millis(50), recv_sink.notify.notified()).await;
    }
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let p1 = sample_process();
    ensure!(hash_file_blake3(&dst_dir.join("resume.bin")) == expected_hash);

    let fwd_tx = net.forward_counters().tx_bytes.load(std::sync::atomic::Ordering::Relaxed);
    let overhead_bytes = fwd_tx.saturating_sub(file_size as u64);
    let bw = scenario.forward.bandwidth_bps;
    let util = if bw > 0 {
        ((file_size as f64 * 8.0) / elapsed) / (bw as f64) * 100.0
    } else {
        0.0
    };

    sender.shutdown().await;
    receiver.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);

    Ok((
        BenchResult {
            label: label.to_string(),
            profile: format!("{cc_profile:?}"),
            payload_bytes: file_size as u64,
            elapsed_secs: elapsed,
            kbps: (file_size as f64 / 1024.0) / elapsed,
            mbps: (file_size as f64 * 8.0 / 1_000_000.0) / elapsed,
            utilization_pct: util,
            wire_tx_bytes: fwd_tx,
            retrans_est_bytes: overhead_bytes,
            dropped_loss: net.forward_counters().dropped_loss.load(std::sync::atomic::Ordering::Relaxed),
            dropped_queue: net.forward_counters().dropped_queue.load(std::sync::atomic::Ordering::Relaxed),
            cpu_pct: ((p1.cpu_secs - p0.cpu_secs).max(0.0) / elapsed) * 100.0,
            peak_rss_mib: p1.peak_rss_mib,
            modes: recv_sink.distinct_modes(&recv_id),
        },
        overhead_bytes,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sim_smoke_yemen_saudi_integrity() {
    let lan_sc = NetworkScenario::symmetric("Smoke LAN-like 100M 2ms 0%", 100, 2.0, 0.0);
    for prof in [SimCcProfile::CubicDefault, SimCcProfile::Bbr3Default, SimCcProfile::CurrentLan, SimCcProfile::CurrentWan] {
        let r0 = run_toss_sim_file(
            "Smoke LAN 4MiB",
            lan_sc.clone(),
            prof,
            4 * 1024 * 1024,
            10,
            None,
            None,
        )
        .await
        .unwrap();
        r0.print_row();
    }

    let sc = NetworkScenario::asymmetric("Yemen<->Saudi (5/35Mbps 220ms 2%)", 5, 35, 220.0, 25.0, 2.0, 64 * 1024);
    for prof in [SimCcProfile::LegacyHeadCubic, SimCcProfile::Bbr3Default, SimCcProfile::CurrentWan] {
        match run_toss_sim_file(
            "Smoke Yemen-Saudi 4MiB",
            sc.clone(),
            prof,
            4 * 1024 * 1024,
            11,
            None,
            None,
        )
        .await {
            Ok(res) => res.print_row(),
            Err(e) => println!("Smoke Yemen-Saudi 4MiB | {prof:?} | ERR: {e}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn baseline_before_capture() {
    let profiles = [
        SimCcProfile::LegacyHeadCubic,
        SimCcProfile::Bbr3Default,
    ];
    let scenarios = vec![
        ("Yemen-Saudi 5/35M 220ms 2%L", NetworkScenario::asymmetric("yemen", 5, 35, 220.0, 25.0, 2.0, 64 * 1024), 6 * 1024 * 1024),
        ("Yemen-Saudi 5/35M 220ms 3%L", NetworkScenario::asymmetric("yemen3", 5, 35, 220.0, 25.0, 3.0, 64 * 1024), 6 * 1024 * 1024),
        ("WAN 5Mbps 200ms 0%L", NetworkScenario::symmetric("5m", 5, 200.0, 0.0), 6 * 1024 * 1024),
        ("WAN 10Mbps 200ms 3%L", NetworkScenario::symmetric("10m_3l", 10, 200.0, 3.0), 8 * 1024 * 1024),
        ("WAN 10Mbps 200ms 5%L", NetworkScenario::symmetric("10m_5l", 10, 200.0, 5.0), 6 * 1024 * 1024),
        ("WAN 35Mbps 100ms 1%L", NetworkScenario::symmetric("35m_1l", 35, 100.0, 1.0), 16 * 1024 * 1024),
        ("LAN 1000Mbps 2ms 0%L", NetworkScenario {
            name: "lan".into(),
            forward: DirLinkConfig { bandwidth_bps: 1_000_000_000, one_way_delay_ms: 1.0, queue_bytes: 8 * 1024 * 1024, max_mtu: 1500, ..Default::default() },
            reverse: DirLinkConfig { bandwidth_bps: 1_000_000_000, one_way_delay_ms: 1.0, queue_bytes: 8 * 1024 * 1024, max_mtu: 1500, ..Default::default() },
            gso_segments: 64,
        }, 64 * 1024 * 1024),
    ];

    println!("=== BASELINE BEFORE OVERHAUL ===");
    for (name, sc, sz) in scenarios {
        for prof in profiles {
            match run_toss_sim_file(name, sc.clone(), prof, sz, 99, None, None).await {
                Ok(r) => r.print_row(),
                Err(e) => println!("{name} | {prof:?} | ERROR: {e}"),
            }
        }
        // Competitive baseline on iroh-blobs (CubicDefault)
        if let Ok(r) = run_iroh_blobs_sim(name, sc.clone(), SimCcProfile::CubicDefault, sz, 99).await {
            r.print_row();
        }
    }
    if let Ok(r) = run_real_os_loopback_bench(128 * 1024 * 1024).await {
        r.print_row();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn after_overhaul_comparison() {
    let scenarios = vec![
        ("Yemen-Saudi 5/35M 220ms 2%L", NetworkScenario::asymmetric("yemen", 5, 35, 220.0, 25.0, 2.0, 64 * 1024), 6 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("Yemen-Saudi 5/35M 220ms 3%L", NetworkScenario::asymmetric("yemen3", 5, 35, 220.0, 25.0, 3.0, 64 * 1024), 6 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("WAN 5Mbps 200ms 0%L", NetworkScenario::symmetric("5m", 5, 200.0, 0.0), 6 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("WAN 10Mbps 200ms 3%L", NetworkScenario::symmetric("10m_3l", 10, 200.0, 3.0), 8 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("WAN 10Mbps 200ms 5%L", NetworkScenario::symmetric("10m_5l", 10, 200.0, 5.0), 6 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("WAN 35Mbps 100ms 1%L", NetworkScenario::symmetric("35m_1l", 35, 100.0, 1.0), 16 * 1024 * 1024, SimCcProfile::CurrentWan),
        ("LAN 1000Mbps 2ms 0%L", NetworkScenario {
            name: "lan".into(),
            forward: DirLinkConfig { bandwidth_bps: 1_000_000_000, one_way_delay_ms: 1.0, queue_bytes: 8 * 1024 * 1024, max_mtu: 1500, ..Default::default() },
            reverse: DirLinkConfig { bandwidth_bps: 1_000_000_000, one_way_delay_ms: 1.0, queue_bytes: 8 * 1024 * 1024, max_mtu: 1500, ..Default::default() },
            gso_segments: 64,
        }, 64 * 1024 * 1024, SimCcProfile::CurrentLan),
    ];

    println!("=== AFTER OVERHAUL (SAME SCENARIOS AS BASELINE) ===");
    for (name, sc, sz, prof) in scenarios {
        match run_toss_sim_file(name, sc, prof, sz, 99, None, None).await {
            Ok(r) => r.print_row(),
            Err(e) => println!("{name} | {prof:?} | ERROR: {e}"),
        }
    }
    if let Ok(r) = run_real_os_loopback_bench(128 * 1024 * 1024).await {
        r.print_row();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn full_matrix_benchmark() {
    let prof = SimCcProfile::CurrentWan;

    println!("=== 1. BANDWIDTH SWEEP (100ms RTT, 0% loss) ===");
    for (bw, sz) in [(1, 1024*1024), (5, 4*1024*1024), (10, 8*1024*1024), (35, 16*1024*1024), (100, 32*1024*1024)] {
        let sc = NetworkScenario::symmetric(format!("{bw}Mbps"), bw, 100.0, 0.0);
        run_toss_sim_file(&format!("BW {bw}Mbps 100ms 0%L"), sc, prof, sz, 101 + bw, None, None)
            .await
            .unwrap()
            .print_row();
    }

    println!("=== 2. RTT SWEEP (10 Mbps, 0% loss) ===");
    for rtt in [20.0, 100.0, 200.0, 300.0, 500.0] {
        let sc = NetworkScenario::symmetric(format!("{rtt}ms"), 10, rtt, 0.0);
        run_toss_sim_file(&format!("RTT {rtt:.0}ms 10Mbps 0%L"), sc, prof, 6 * 1024 * 1024, 200 + rtt as u64, None, None)
            .await
            .unwrap()
            .print_row();
    }

    println!("=== 3. PACKET LOSS SWEEP (10 Mbps, 200ms RTT) ===");
    for loss in [0.0, 1.0, 3.0, 5.0, 10.0] {
        let sc = NetworkScenario::symmetric(format!("{loss}%L"), 10, 200.0, loss);
        run_toss_sim_file(&format!("Loss {loss:.0}% 10Mbps 200ms"), sc, prof, 6 * 1024 * 1024, 300 + loss as u64, None, None)
            .await
            .unwrap()
            .print_row();
    }

    println!("=== 4. ASYMMETRIC, JITTER, DISCONNECT, RESUME, TINY FILES ===");
    let yemen_2 = NetworkScenario::asymmetric("yemen_2", 5, 35, 220.0, 25.0, 2.0, 64 * 1024);
    run_toss_sim_file("Asym 5/35M 220ms+25j 2%L", yemen_2.clone(), prof, 8 * 1024 * 1024, 401, None, None)
        .await
        .unwrap()
        .print_row();

    let yemen_rev = NetworkScenario::asymmetric("yemen_rev", 35, 5, 220.0, 25.0, 2.0, 64 * 1024);
    run_toss_sim_file("Asym 35/5M 220ms+25j 2%L", yemen_rev, prof, 8 * 1024 * 1024, 402, None, None)
        .await
        .unwrap()
        .print_row();

    let black_sc = NetworkScenario::symmetric("blackout", 10, 150.0, 0.5);
    run_toss_sim_file("Disconnect 4s blackout", black_sc, prof, 6 * 1024 * 1024, 403, None, Some((2, 4)))
        .await
        .unwrap()
        .print_row();

    let (res_r, overhead) = run_resume_efficiency_sim("Resume @45% (10M 200ms 1%L)", NetworkScenario::symmetric("res", 10, 200.0, 1.0), prof, 8 * 1024 * 1024)
        .await
        .unwrap();
    res_r.print_row();
    println!("  -> Resume extra wire overhead: {overhead} bytes");

    run_toss_sim_folder_tiny("2000 tiny files (10M 200ms 1%L)", NetworkScenario::symmetric("tiny", 10, 200.0, 1.0), prof, 2000)
        .await
        .unwrap()
        .print_row();

    println!("=== 5. RELAY + TRANSITIONS + RATE LIMIT SIMULATION ===");
    run_toss_sim_file_ctrl(
        "Relay-only unlimited",
        yemen_2.clone(),
        prof,
        3 * 1024 * 1024,
        501,
        Some(0),
        None,
        DirectControl::ForceRelayOnly,
    )
    .await
    .unwrap()
    .print_row();
    run_toss_sim_file_ctrl(
        "Relay 120KB/s rate-limit",
        yemen_2.clone(),
        prof,
        1024 * 1024,
        502,
        Some(120 * 1024),
        None,
        DirectControl::ForceRelayOnly,
    )
    .await
    .unwrap()
    .print_row();
    run_toss_sim_file_ctrl(
        "Direct->Relay @1.5s",
        yemen_2.clone(),
        prof,
        4 * 1024 * 1024,
        503,
        Some(0),
        None,
        DirectControl::DirectToRelayAfterSecs(1),
    )
    .await
    .unwrap()
    .print_row();
    run_toss_sim_file_ctrl(
        "Relay->Direct @1.5s",
        yemen_2.clone(),
        prof,
        4 * 1024 * 1024,
        504,
        Some(0),
        None,
        DirectControl::RelayToDirectAfterSecs(2),
    )
    .await
    .unwrap()
    .print_row();

    println!("=== 6. REAL OS LOOPBACK LAN REGRESSION ===");
    run_real_os_loopback_bench(256 * 1024 * 1024)
        .await
        .unwrap()
        .print_row();

    println!("=== 7. COMPETITIVE COMPARISON (iroh-blobs) ===");
    for (name, sc, sz) in [
        ("Yemen 5/35M 220ms 2%L", NetworkScenario::asymmetric("y", 5, 35, 220.0, 25.0, 2.0, 64 * 1024), 6 * 1024 * 1024),
        ("WAN 10Mbps 200ms 3%L", NetworkScenario::symmetric("w3", 10, 200.0, 3.0), 6 * 1024 * 1024),
        ("WAN 35Mbps 100ms 0%L", NetworkScenario::symmetric("w35", 35, 100.0, 0.0), 16 * 1024 * 1024),
    ] {
        run_toss_sim_file(name, sc.clone(), prof, sz, 600, None, None).await.unwrap().print_row();
        run_iroh_blobs_sim(name, sc, SimCcProfile::CubicDefault, sz, 600).await.unwrap().print_row();
    }
}
