use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use iroh::{
    address_lookup::AddrFilter,
    endpoint::{presets, AckFrequencyConfig, MtuDiscoveryConfig, PortmapperConfig, QuicTransportConfig, VarInt},
    Endpoint, RelayMode,
};
use noq_proto::congestion::{Bbr3Config, CubicConfig};
use tokio_util::sync::CancellationToken;
use toss_core::{
    adaptive_cc::AdaptiveControllerFactory,
    receive_ticket, start_send, ArchiveStore, NetConfig, NoopEvents,
};

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "toss_v2_bench_{label}_{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).expect("mkdir");
        Self(dir)
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_rand_file(path: &Path, size: usize, seed: u64) {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).expect("mkdir parent");
    }
    let mut f = File::create(path).expect("create");
    let mut st = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut buf = vec![0u8; 64 * 1024];
    let mut rem = size;
    while rem > 0 {
        let take = rem.min(buf.len());
        for c in buf[..take].chunks_mut(8) {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            let b = st.to_le_bytes();
            c.copy_from_slice(&b[..c.len()]);
        }
        f.write_all(&buf[..take]).expect("write");
        rem -= take;
    }
    f.flush().expect("flush");
}

async fn run_raw_quic(label: &str, cfg: QuicTransportConfig, total_bytes: usize, streams: usize) {
    const ALPN: &[u8] = b"bench/raw";
    let s_ep = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .addr_filter(AddrFilter::ip_only())
        .portmapper_config(PortmapperConfig::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .transport_config(cfg.clone())
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .unwrap();

    let r_ep = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .addr_filter(AddrFilter::ip_only())
        .portmapper_config(PortmapperConfig::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .transport_config(cfg)
        .bind()
        .await
        .unwrap();

    let s_addr = s_ep.addr();
    let per_stream = total_bytes / streams;
    let payload = Arc::new(vec![0xABu8; 1024 * 1024]);

    let s_task = tokio::spawn(async move {
        let conn = s_ep.accept().await.unwrap().await.unwrap();
        let mut hs = Vec::new();
        for _ in 0..streams {
            let (mut send, _recv) = conn.accept_bi().await.unwrap();
            let p = payload.clone();
            hs.push(tokio::spawn(async move {
                let mut rem = per_stream;
                while rem > 0 {
                    let n = rem.min(p.len());
                    send.write_all(&p[..n]).await.unwrap();
                    rem -= n;
                }
                let _ = send.finish();
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
        conn.closed().await;
        s_ep.close().await;
    });

    let conn = r_ep.connect(s_addr, ALPN).await.unwrap();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for _ in 0..streams {
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(&[1]).await.unwrap();
        let _ = send.finish();
        hs.push(tokio::spawn(async move {
            let mut buf = vec![0u8; 1024 * 1024];
            let mut got = 0usize;
            while got < per_stream {
                let want = (per_stream - got).min(buf.len());
                recv.read_exact(&mut buf[..want]).await.unwrap();
                got += want;
            }
        }));
    }
    for h in hs {
        h.await.unwrap();
    }
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
    let mbps = (total_bytes as f64 * 8.0 / 1_000_000.0) / elapsed;
    println!(
        "{:<42} | s={streams} | {:>5.2}s | {:>6.1} MiB/s | {:>7.1} Mbps",
        label, elapsed, mb_s, mbps
    );
    conn.close(0u32.into(), b"done");
    r_ep.close().await;
    s_task.await.unwrap();
}

fn make_cfg(cc: &str, stream_win_mb: u32, ack_freq: bool, gso: bool) -> QuicTransportConfig {
    let mut b = QuicTransportConfig::builder();
    match cc {
        "bbr3" => {
            b = b.congestion_controller_factory(Arc::new(Bbr3Config::default()));
        }
        "adaptive_lan" => {
            b = b.congestion_controller_factory(Arc::new(AdaptiveControllerFactory::new(true)));
        }
        "cubic_32k" => {
            let mut c = CubicConfig::default();
            c.initial_window(32 * 1024);
            b = b.congestion_controller_factory(Arc::new(c));
        }
        "cubic_256k" => {
            let mut c = CubicConfig::default();
            c.initial_window(256 * 1024);
            b = b.congestion_controller_factory(Arc::new(c));
        }
        "cubic_512k" => {
            let mut c = CubicConfig::default();
            c.initial_window(512 * 1024);
            b = b.congestion_controller_factory(Arc::new(c));
        }
        _ => unreachable!(),
    }
    if ack_freq {
        let mut a = AckFrequencyConfig::default();
        a.ack_eliciting_threshold(VarInt::from_u32(8))
            .max_ack_delay(Some(Duration::from_millis(20)))
            .reordering_threshold(VarInt::from_u32(4));
        b = b.ack_frequency_config(Some(a));
    }
    b.stream_receive_window(VarInt::from_u32(stream_win_mb * 1024 * 1024))
        .receive_window(VarInt::from_u32(128 * 1024 * 1024))
        .send_window(64 * 1024 * 1024)
        .initial_mtu(1200)
        .min_mtu(1200)
        .mtu_discovery_config(Some(MtuDiscoveryConfig::default()))
        .enable_segmentation_offload(gso)
        .max_concurrent_bidi_streams(VarInt::from_u32(128))
        .build()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn bench_raw_quic_ablation() {
    let sz = 128 * 1024 * 1024;
    for (label, cc, win, af, gso, s) in [
        ("bbr3 32M no_af gso=1", "bbr3", 32, false, true, 6),
        ("bbr3 2M no_af gso=1", "bbr3", 2, false, true, 6),
        ("adaptive_lan 2M af=1 gso=1", "adaptive_lan", 2, true, true, 6),
        ("adaptive_lan 2M no_af gso=1", "adaptive_lan", 2, false, true, 6),
        ("adaptive_lan 8M no_af gso=1", "adaptive_lan", 8, false, true, 6),
        ("adaptive_lan 32M no_af gso=1", "adaptive_lan", 32, false, true, 6),
        ("adaptive_lan 32M af=1 gso=1", "adaptive_lan", 32, true, true, 6),
        ("cubic_512k 32M no_af gso=1", "cubic_512k", 32, false, true, 6),
        ("cubic_512k 2M no_af gso=1", "cubic_512k", 2, false, true, 6),
        ("cubic_512k 8M no_af gso=1", "cubic_512k", 8, false, true, 6),
        ("adaptive_lan 32M no_af gso=1", "adaptive_lan", 32, false, true, 1),
        ("adaptive_lan 32M no_af gso=1", "adaptive_lan", 32, false, true, 4),
        ("bbr3 32M no_af gso=1", "bbr3", 32, false, true, 1),
        ("bbr3 32M no_af gso=1", "bbr3", 32, false, true, 4),
    ] {
        run_raw_quic(label, make_cfg(cc, win, af, gso), sz, s).await;
    }

    // Also run toss-core full e2e 128 MiB once for comparison.
    let root = TempDirGuard::new("e2e");
    let d1 = root.0.join("large_128m");
    write_rand_file(&d1.join("big.bin"), sz, 1);
    let tmp = TempDirGuard::new("out");
    let net_cfg = NetConfig {
        lan_only: false,
        custom_relay_url: None,
        loopback_only: true,
    };
    let sender = start_send(vec![d1], None, net_cfg.clone(), Arc::new(NoopEvents))
        .await
        .unwrap();
    let archive = ArchiveStore::open(&tmp.0.join("a.db")).unwrap();
    let t0 = Instant::now();
    receive_ticket(
        &sender.ticket,
        tmp.0.join("o"),
        None,
        None,
        net_cfg,
        archive,
        Arc::new(NoopEvents),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let e = t0.elapsed().as_secs_f64();
    println!(
        "{:<42} | e2e | {:>5.2}s | {:>6.1} MiB/s | {:>7.1} Mbps",
        "toss-core e2e 128 MiB",
        e,
        (sz as f64 / (1024.0 * 1024.0)) / e,
        (sz as f64 * 8.0 / 1_000_000.0) / e
    );
    sender.shutdown().await;
}
