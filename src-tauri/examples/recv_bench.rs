use std::{
    fs::File,
    io::Write,
    path::PathBuf,
    sync::Arc,
    time::Instant,
};

use iroh::{
    address_lookup::AddrFilter,
    endpoint::{presets, MtuDiscoveryConfig, QuicTransportConfig, VarInt},
    Endpoint, RelayMode, SecretKey,
};
use noq_proto::congestion::CubicConfig;

const BENCH_ALPN: &[u8] = b"/toss/bench/1";
const TOTAL_BYTES: usize = 64 * 1024 * 1024;
const CHUNK_SIZE: usize = 1024 * 1024;

fn tuned_config() -> QuicTransportConfig {
    let mut cubic = CubicConfig::default();
    cubic.initial_window(64 * 1024);
    QuicTransportConfig::builder()
        .congestion_controller_factory(Arc::new(cubic))
        .stream_receive_window(VarInt::from_u32(64 * 1024 * 1024))
        .receive_window(VarInt::from_u32(128 * 1024 * 1024))
        .send_window(64 * 1024 * 1024)
        .mtu_discovery_config(Some(MtuDiscoveryConfig::default()))
        .enable_segmentation_offload(true)
        .build()
}

#[tokio::main]
async fn main() {
    let base = std::env::temp_dir().join("toss-recv-bench-v2");
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("mkdir");
    let src_path: PathBuf = base.join("bench.bin");
    let block = vec![0xA5u8; CHUNK_SIZE];
    {
        let mut f = File::create(&src_path).expect("create");
        for _ in 0..(TOTAL_BYTES / CHUNK_SIZE) {
            f.write_all(&block).expect("write");
        }
    }

    let ep_a = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::generate())
        .relay_mode(RelayMode::Disabled)
        .addr_filter(AddrFilter::ip_only())
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .expect("bind_addr a")
        .transport_config(tuned_config())
        .alpns(vec![BENCH_ALPN.to_vec()])
        .bind()
        .await
        .expect("bind a");

    let ep_b = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::generate())
        .relay_mode(RelayMode::Disabled)
        .addr_filter(AddrFilter::ip_only())
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .expect("bind_addr b")
        .transport_config(tuned_config())
        .bind()
        .await
        .expect("bind b");

    let addr_a = ep_a.addr();
    let srv_path = src_path.clone();
    let srv = tokio::spawn(async move {
        let incoming = ep_a.accept().await.expect("incoming");
        let conn = incoming.accept().expect("accept").await.expect("conn");
        let (mut send, mut recv) = conn.accept_bi().await.expect("bi");
        let mut marker = [0u8; 1];
        let _ = recv.read_exact(&mut marker).await;
        let data = std::fs::read(&srv_path).expect("read");
        for chunk in data.chunks(CHUNK_SIZE) {
            send.write_all(chunk).await.expect("send");
        }
        send.finish().expect("finish");
        conn.closed().await;
    });

    let conn = ep_b.connect(addr_a, BENCH_ALPN).await.expect("connect");
    let start = Instant::now();
    let (mut send, mut recv) = conn.open_bi().await.expect("open_bi");
    send.write_all(&[1u8]).await.expect("hello");
    let _ = send.finish();

    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut read_total = 0usize;
    while let Some(n) = recv.read(&mut buf).await.expect("read") {
        if n == 0 {
            break;
        }
        read_total += n;
    }
    let elapsed = start.elapsed().as_secs_f64().max(0.0001);
    let mbps = (read_total as f64 / (1024.0 * 1024.0)) / elapsed;
    println!("CUBIC 64 MiB loopback stream: {mbps:.1} MB/s ({elapsed:.3}s)");
    conn.close(0u32.into(), b"done");
    let _ = srv.await;
    ep_b.close().await;
    let _ = std::fs::remove_dir_all(&base);
}
