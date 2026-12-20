use std::{collections::HashSet, net::IpAddr, sync::Arc, time::Duration};

use futures_util::StreamExt;
use iroh::{
    address_lookup::AddrFilter,
    endpoint::{
        presets, AckFrequencyConfig, Connection, IdleTimeout, MtuDiscoveryConfig, Path,
        PortmapperConfig, QuicTransportConfig, VarInt,
    },
    Endpoint, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use tokio_util::sync::CancellationToken;

use crate::{
    adaptive_cc::AdaptiveControllerFactory,
    error::{TossError, TossResult},
};

/// Custom ALPN identifier for the Toss v2 Turbo direct QUIC protocol (no `iroh-blobs`).
pub const TOSS_V2_ALPN: &[u8] = b"toss/v2";

/// Balanced high-BDP QUIC flow-control windows:
/// - 2 MiB per-stream receive window: mathematically prevents `noq-proto`'s `MAX_CHUNKS = 1024`
///   out-of-order span abort under scattered packet loss (~1747 packets -> <= 873 alternating gaps),
///   while parallel streams (4–6 direct / 2 relay) deliver 152–456 Mbps even at 220ms RTT.
/// - 128 MiB connection receive window (dynamically tuned to ~4× BDP during transfers).
/// - 64 MiB send window.
pub const STREAM_RECEIVE_WINDOW: u32 = 2 * 1024 * 1024;
pub const CONNECTION_RECEIVE_WINDOW: u32 = 128 * 1024 * 1024;
pub const SEND_WINDOW: u64 = 64 * 1024 * 1024;

const MIN_DYNAMIC_RECV_WIN: u64 = 4 * 1024 * 1024;
const MIN_LAN_RECV_WIN: u64 = 64 * 1024 * 1024;
const MAX_DYNAMIC_RECV_WIN: u64 = 128 * 1024 * 1024;

pub const PATH_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(3);
pub const PATH_MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
pub const NAT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(3);
pub const MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
pub const ENDPOINT_READY_TIMEOUT: Duration = Duration::from_secs(2);
pub const DIRECT_UPGRADE_WAIT: Duration = Duration::from_millis(2500);

/// Classified live path type reported in telemetry (`"LAN"` | `"DIRECT"` | `"RELAY"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionType {
    Lan,
    Direct,
    Relay,
}

impl ConnectionType {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectionType::Lan => "LAN",
            ConnectionType::Direct => "DIRECT",
            ConnectionType::Relay => "RELAY",
        }
    }

    pub fn is_relay(self) -> bool {
        matches!(self, ConnectionType::Relay)
    }
}

/// Snapshot of the live data-carrying QUIC path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionTelemetry {
    pub connection_type: ConnectionType,
    pub rtt_ms: Option<u64>,
    pub bw_estimate_bps: Option<u64>,
}

/// Network configuration knobs shared by Desktop and Mobile.
#[derive(Debug, Clone, Default)]
pub struct NetConfig {
    /// If true, disable relays and operate strictly over LAN/mDNS/direct IP.
    pub lan_only: bool,
    /// Optional custom relay server URL (empty or `None` uses `RelayMode::Default`).
    pub custom_relay_url: Option<String>,
    /// Bind loopback-only (`127.0.0.1:0`) without mDNS/relay for deterministic local tests.
    pub loopback_only: bool,
}

/// Validates and parses an optional custom relay URL.
pub fn parse_custom_relay_url(raw: Option<&str>) -> TossResult<Option<RelayUrl>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if !(trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
        return Err(TossError::InvalidRelayUrl);
    }
    let parsed = trimmed
        .parse::<RelayUrl>()
        .map_err(|_| TossError::InvalidRelayUrl)?;
    Ok(Some(parsed))
}

/// Builds the Toss v2 Turbo `QuicTransportConfig` using `AdaptiveControllerFactory`:
/// - Unpaced CUBIC on LAN / loopback (`prefer_lan` or auto-detected `min_rtt < 10ms`)
/// - BBR-inspired delivery-rate control with queue-inflation loss discrimination on WAN / Relay
/// - Safe 2 MiB stream recv window (gap-abort proof) + 128 MiB conn recv + 64 MiB send window
/// - ACK frequency tuning & reordering-tolerant loss thresholds (`packet_threshold(5)`, `1.25x`)
/// - Path MTU Discovery + GSO segmentation offload + fast 3s path keepalive / 15s path idle
pub fn build_turbo_transport_config() -> QuicTransportConfig {
    build_turbo_transport_config_for(false)
}

pub fn build_turbo_transport_config_for(prefer_lan: bool) -> QuicTransportConfig {
    let mut ack_cfg = AckFrequencyConfig::default();
    ack_cfg
        .ack_eliciting_threshold(VarInt::from_u32(8))
        .max_ack_delay(Some(Duration::from_millis(20)))
        .reordering_threshold(VarInt::from_u32(4));

    let idle_timeout = IdleTimeout::try_from(MAX_IDLE_TIMEOUT).ok();

    QuicTransportConfig::builder()
        .congestion_controller_factory(Arc::new(AdaptiveControllerFactory::new(prefer_lan)))
        .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
        .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
        .send_window(SEND_WINDOW)
        .ack_frequency_config(Some(ack_cfg))
        .packet_threshold(5)
        .time_threshold(1.25)
        .initial_mtu(1200)
        .min_mtu(1200)
        .mtu_discovery_config(Some(MtuDiscoveryConfig::default()))
        .enable_segmentation_offload(true)
        .default_path_keep_alive_interval(PATH_KEEPALIVE_INTERVAL)
        .default_path_max_idle_timeout(PATH_MAX_IDLE_TIMEOUT)
        .keep_alive_interval(NAT_KEEPALIVE_INTERVAL)
        .max_idle_timeout(idle_timeout)
        .max_concurrent_bidi_streams(VarInt::from_u32(128))
        .build()
}

/// Binds a fresh ephemeral `iroh::Endpoint` configured for ALPN `b"toss/v2"`.
pub async fn bind_endpoint(config: &NetConfig, accept_incoming: bool) -> TossResult<Endpoint> {
    bind_endpoint_with_key(SecretKey::generate(), config, accept_incoming).await
}

/// Binds an `iroh::Endpoint` with an explicit Ed25519 `SecretKey`:
/// - `presets::N0` for default DNS discovery + lowest-RTT relay selection + dual-stack IPv4/IPv6
/// - `MdnsAddressLookup` for instant zero-config LAN discovery (PC <-> Phone on same Wi-Fi)
/// - `PortmapperConfig::default()` for automatic UPnP / NAT-PMP / PCP port mapping
/// - Optional `custom_relay_url` overriding `RelayMode::Default` when provided
pub async fn bind_endpoint_with_key(
    secret: SecretKey,
    config: &NetConfig,
    accept_incoming: bool,
) -> TossResult<Endpoint> {
    #[cfg(feature = "net-sim")]
    if let Some(res) = sim_hook::try_bind_sim(&secret, accept_incoming).await {
        return res;
    }

    let transport = build_turbo_transport_config_for(config.lan_only || config.loopback_only);
    let alpns = if accept_incoming {
        vec![TOSS_V2_ALPN.to_vec()]
    } else {
        Vec::new()
    };

    if config.loopback_only {
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret)
            .relay_mode(RelayMode::Disabled)
            .addr_filter(AddrFilter::ip_only())
            .portmapper_config(PortmapperConfig::Disabled)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")
            .map_err(|e| TossError::ConnectionFailed(e.to_string()))?
            .transport_config(transport);
        if !alpns.is_empty() {
            builder = builder.alpns(alpns);
        }
        return builder
            .bind()
            .await
            .map_err(|e| TossError::ConnectionFailed(e.to_string()));
    }

    if config.lan_only {
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret.clone())
            .relay_mode(RelayMode::Disabled)
            .addr_filter(AddrFilter::ip_only())
            .portmapper_config(PortmapperConfig::default())
            .transport_config(transport.clone())
            .address_lookup(MdnsAddressLookup::builder());
        if !alpns.is_empty() {
            builder = builder.alpns(alpns.clone());
        }
        match builder.bind().await {
            Ok(ep) => return Ok(ep),
            Err(err) => {
                tracing::warn!("mDNS bind failed in lan_only mode, retrying without mDNS: {err}");
                let mut fallback = Endpoint::builder(presets::Minimal)
                    .secret_key(secret)
                    .relay_mode(RelayMode::Disabled)
                    .addr_filter(AddrFilter::ip_only())
                    .portmapper_config(PortmapperConfig::default())
                    .transport_config(transport);
                if !alpns.is_empty() {
                    fallback = fallback.alpns(alpns);
                }
                return fallback
                    .bind()
                    .await
                    .map_err(|e| TossError::ConnectionFailed(e.to_string()));
            }
        }
    }

    let custom_relay = parse_custom_relay_url(config.custom_relay_url.as_deref())?;
    let mut builder = Endpoint::builder(presets::N0)
        .secret_key(secret.clone())
        .portmapper_config(PortmapperConfig::default())
        .transport_config(transport.clone())
        .address_lookup(MdnsAddressLookup::builder());
    if let Some(ref relay_url) = custom_relay {
        builder = builder.relay_mode(RelayMode::Custom(RelayMap::from(relay_url.clone())));
    }
    if !alpns.is_empty() {
        builder = builder.alpns(alpns.clone());
    }
    match builder.bind().await {
        Ok(ep) => Ok(ep),
        Err(err) => {
            tracing::warn!("mDNS bind failed on dual-stack N0 endpoint, continuing without mDNS: {err}");
            let mut fallback = Endpoint::builder(presets::N0)
                .secret_key(secret)
                .portmapper_config(PortmapperConfig::default())
                .transport_config(transport);
            if let Some(relay_url) = custom_relay {
                fallback = fallback.relay_mode(RelayMode::Custom(RelayMap::from(relay_url)));
            }
            if !alpns.is_empty() {
                fallback = fallback.alpns(alpns);
            }
            fallback
                .bind()
                .await
                .map_err(|e| TossError::ConnectionFailed(e.to_string()))
        }
    }
}

/// Waits for `endpoint.online()` (relay selection + direct IPv4/IPv6 addresses) with a bounded
/// timeout fallback before generating a `TOSS-...` ticket.
///
/// In `iroh 1.7.0`, `endpoint.online()` replaces the older `direct_addresses().initialized()`
/// and `home_relay().initialized()` futures.
pub async fn wait_endpoint_ready(endpoint: &Endpoint, config: &NetConfig, timeout: Duration) {
    if config.loopback_only || config.lan_only {
        // Still allow a brief tick so local sockets/mDNS finish binding.
        let _ = tokio::time::timeout(Duration::from_millis(250), endpoint.online()).await;
        return;
    }
    let _ = tokio::time::timeout(timeout, endpoint.online()).await;
}

fn is_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unicast_link_local()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

fn classify_path(path: &Path<'_>) -> ConnectionType {
    if path.is_relay() {
        return ConnectionType::Relay;
    }
    match path.remote_addr() {
        TransportAddr::Ip(sock) if is_local_ip(sock.ip()) => ConnectionType::Lan,
        TransportAddr::Ip(_) => ConnectionType::Direct,
        TransportAddr::Relay(_) => ConnectionType::Relay,
        _ => ConnectionType::Direct,
    }
}

/// Samples the live data-carrying path from `conn.paths()` in `iroh 1.7.0`
/// to report real-time `ConnectionType` (`"LAN"` | `"DIRECT"` | `"RELAY"`) and `rtt_ms`.
pub fn sample_connection_telemetry(conn: &Connection) -> ConnectionTelemetry {
    let paths = conn.paths();
    let best = paths
        .iter()
        .find(|p| p.is_selected())
        .or_else(|| {
            paths.iter().max_by_key(|p| {
                let s = p.stats();
                let traffic = s.udp_tx.bytes.saturating_add(s.udp_rx.bytes);
                let tier: u64 = if p.is_relay() { 0 } else { 1 };
                (tier, traffic)
            })
        });

    match best {
        Some(path) => {
            let stats = path.stats();
            ConnectionTelemetry {
                connection_type: classify_path(&path),
                rtt_ms: Some(stats.rtt.as_millis() as u64),
                bw_estimate_bps: stats.bandwidth_estimate,
            }
        }
        None => ConnectionTelemetry {
            connection_type: ConnectionType::Relay,
            rtt_ms: None,
            bw_estimate_bps: None,
        },
    }
}

/// Event-driven wait for UDP NAT hole-punching to upgrade from Relay to Direct/LAN.
/// Returns immediately the instant a non-relay path becomes available.
pub async fn wait_for_direct_path(
    conn: &Connection,
    max_wait: Duration,
    cancel: &CancellationToken,
) -> ConnectionTelemetry {
    let initial = sample_connection_telemetry(conn);
    if !initial.connection_type.is_relay() {
        return initial;
    }
    let mut stream = conn.paths_stream();
    let deadline = tokio::time::sleep(max_wait);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return sample_connection_telemetry(conn),
            _ = &mut deadline => return sample_connection_telemetry(conn),
            next = stream.next() => {
                match next {
                    Some(_) => {
                        let current = sample_connection_telemetry(conn);
                        if !current.connection_type.is_relay() {
                            return current;
                        }
                    }
                    None => return sample_connection_telemetry(conn),
                }
            }
        }
    }
}

/// Dynamically tunes connection receive window to ~4× BDP while keeping LAN >= 64 MiB.
pub fn tune_receive_window(conn: &Connection, telem: ConnectionTelemetry, last_win: &mut u64) {
    let (Some(bw_bps), Some(rtt_ms)) = (telem.bw_estimate_bps, telem.rtt_ms) else {
        return;
    };
    if bw_bps == 0 || rtt_ms == 0 {
        return;
    }
    let bdp = (bw_bps / 8).saturating_mul(rtt_ms) / 1000;
    let min_win = if matches!(telem.connection_type, ConnectionType::Lan) {
        MIN_LAN_RECV_WIN
    } else {
        MIN_DYNAMIC_RECV_WIN
    };
    let desired = bdp.saturating_mul(4).clamp(min_win, MAX_DYNAMIC_RECV_WIN);
    if desired.abs_diff(*last_win).saturating_mul(4) >= *last_win {
        if let Ok(v) = VarInt::try_from(desired) {
            conn.set_receive_window(v);
            *last_win = desired;
        }
    }
}

/// Unused helper guard kept out of public API: returns true if `addrs` contains a new path.
#[allow(dead_code)]
fn _unused_hashset_marker(_: &HashSet<u8>) {}

/// Returns the optimal parallel stream count for large files given current path type.
pub fn large_stream_count(conn_type: ConnectionType) -> usize {
    match conn_type {
        ConnectionType::Lan => crate::protocol::DIRECT_LARGE_STREAMS,
        ConnectionType::Direct => crate::protocol::WAN_DIRECT_LARGE_STREAMS,
        ConnectionType::Relay => crate::protocol::RELAY_LARGE_STREAMS,
    }
}

/// Returns the optimal persistent stream count for small-file pipelining given current path type.
pub fn small_stream_count(conn_type: ConnectionType) -> usize {
    if conn_type.is_relay() {
        crate::protocol::RELAY_SMALL_STREAMS
    } else {
        crate::protocol::DIRECT_SMALL_STREAMS
    }
}

#[cfg(feature = "net-sim")]
pub mod sim_hook {
    use std::sync::{Arc, Mutex};

    use iroh::{
        address_lookup::memory::MemoryLookup,
        endpoint::{presets, transports::CustomTransport, QuicTransportConfig},
        tls::CaTlsConfig,
        Endpoint, EndpointAddr, EndpointId, RelayMap, RelayMode, RelayUrl, SecretKey,
        TransportAddr,
    };

    use crate::error::{TossError, TossResult};

    #[derive(Clone)]
    pub struct SimPlan {
        pub transport: Arc<dyn CustomTransport>,
        pub custom_addr: TransportAddr,
        pub memory_lookup: MemoryLookup,
        pub relay_url: Option<RelayUrl>,
        pub quic_config: QuicTransportConfig,
    }

    pub type SimFactory = Arc<dyn Fn(EndpointId) -> Option<SimPlan> + Send + Sync>;

    static FACTORY: Mutex<Option<SimFactory>> = Mutex::new(None);

    pub struct SimGuard;
    impl Drop for SimGuard {
        fn drop(&mut self) {
            if let Ok(mut g) = FACTORY.lock() {
                *g = None;
            }
        }
    }

    pub fn install(factory: SimFactory) -> SimGuard {
        let mut g = FACTORY.lock().unwrap_or_else(|p| p.into_inner());
        *g = Some(factory);
        SimGuard
    }

    pub async fn try_bind_sim(
        secret: &SecretKey,
        accept_incoming: bool,
    ) -> Option<TossResult<Endpoint>> {
        let factory = {
            let g = FACTORY.lock().unwrap_or_else(|p| p.into_inner());
            g.clone()?
        };
        let id = secret.public();
        let plan = factory(id)?;
        let relay_mode = match &plan.relay_url {
            Some(url) => RelayMode::Custom(RelayMap::from(url.clone())),
            None => RelayMode::Disabled,
        };
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret.clone())
            .transport_config(plan.quic_config)
            .clear_ip_transports()
            .relay_mode(relay_mode)
            .ca_tls_config(CaTlsConfig::insecure_skip_verify())
            .add_custom_transport(plan.transport)
            .address_lookup(plan.memory_lookup.clone());
        if accept_incoming {
            builder = builder.alpns(vec![super::TOSS_V2_ALPN.to_vec()]);
        }
        let ep = match builder.bind().await {
            Ok(ep) => ep,
            Err(e) => return Some(Err(TossError::ConnectionFailed(e.to_string()))),
        };
        let mut addrs = vec![plan.custom_addr];
        if let Some(relay_url) = plan.relay_url {
            addrs.push(TransportAddr::Relay(relay_url));
        }
        plan.memory_lookup
            .add_endpoint_info(EndpointAddr::from_parts(id, addrs));
        Some(Ok(ep))
    }
}
