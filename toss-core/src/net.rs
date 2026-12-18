use std::{net::IpAddr, sync::Arc, time::Duration};

use iroh::{
    address_lookup::AddrFilter,
    endpoint::{
        presets, Connection, IdleTimeout, MtuDiscoveryConfig, Path, PortmapperConfig,
        QuicTransportConfig, VarInt,
    },
    Endpoint, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use noq_proto::congestion::Bbr3Config;

use crate::error::{TossError, TossResult};

/// Custom ALPN identifier for the Toss v2 Turbo direct QUIC protocol (no `iroh-blobs`).
pub const TOSS_V2_ALPN: &[u8] = b"toss/v2";

/// High-BDP window tuning requested for Starlink / fiber / high-RTT links:
/// - 32 MiB stream receive window
/// - 64 MiB connection receive window
/// - 32 MiB send window
///
/// Note on `noq-proto 1.7.0`: each stream tracks up to 1024 disjoint out-of-order spans.
/// Keeping multiple parallel streams reduces per-stream gap pressure under heavy scattered loss.
pub const STREAM_RECEIVE_WINDOW: u32 = 32 * 1024 * 1024;
pub const CONNECTION_RECEIVE_WINDOW: u32 = 64 * 1024 * 1024;
pub const SEND_WINDOW: u64 = 32 * 1024 * 1024;

pub const NAT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
pub const MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
pub const ENDPOINT_READY_TIMEOUT: Duration = Duration::from_secs(2);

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

/// Builds the Toss v2 Turbo `QuicTransportConfig` using `iroh 1.7.0` / `noq-proto 1.7.0`:
/// - `Bbr3Config::default()` (nearest BBR implementation in `noq-proto 1.7.0`)
/// - High-BDP windows: 32 MiB stream recv, 64 MiB conn recv, 32 MiB send
/// - 5s NAT keepalive inside a 45s idle timeout
/// - Path MTU Discovery + GSO segmentation offload enabled
pub fn build_turbo_transport_config() -> QuicTransportConfig {
    let idle_timeout = IdleTimeout::try_from(MAX_IDLE_TIMEOUT).ok();

    QuicTransportConfig::builder()
        .congestion_controller_factory(Arc::new(Bbr3Config::default()))
        .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
        .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
        .send_window(SEND_WINDOW)
        .keep_alive_interval(NAT_KEEPALIVE_INTERVAL)
        .max_idle_timeout(idle_timeout)
        .mtu_discovery_config(Some(MtuDiscoveryConfig::default()))
        .enable_segmentation_offload(true)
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
    let transport = build_turbo_transport_config();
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
            }
        }
        None => ConnectionTelemetry {
            connection_type: ConnectionType::Relay,
            rtt_ms: None,
        },
    }
}

/// Returns the optimal parallel stream count for large files given current path type.
pub fn large_stream_count(conn_type: ConnectionType) -> usize {
    if conn_type.is_relay() {
        crate::protocol::RELAY_LARGE_STREAMS
    } else {
        crate::protocol::DIRECT_LARGE_STREAMS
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
