use std::{
    net::IpAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use iroh::{
    address_lookup::AddrFilter,
    endpoint::{presets, Connection, MtuDiscoveryConfig, QuicTransportConfig, VarInt},
    Endpoint, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use noq_proto::congestion::CubicConfig;
use socket2::{Domain, Protocol, Socket, Type};
use tokio_util::sync::CancellationToken;

use crate::core::error::{TossError, TossResult};

/// 2 MiB per-stream receive window, 128 MiB connection receive window, 64 MiB send window.
///
/// The QUIC stack aborts the whole connection ("too many gaps in stream buffer") once a
/// single stream holds more than 1024 disjoint out-of-order spans. With a 64 MiB window,
/// scattered loss on a busy link easily crosses that and drops every transfer mid-way.
/// 2 MiB keeps the worst case (alternating loss, ~1200-byte packets) under ~900 spans;
/// throughput comes from running several streams in parallel instead.
const STREAM_RECEIVE_WINDOW: u32 = 2 * 1024 * 1024;
const CONNECTION_RECEIVE_WINDOW: u32 = 128 * 1024 * 1024;
const SEND_WINDOW: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionMode {
    Local,
    Direct,
    Relay,
    Reconnecting,
}

impl ConnectionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectionMode::Local => "LOCAL",
            ConnectionMode::Direct => "DIRECT",
            ConnectionMode::Relay => "RELAY",
            ConnectionMode::Reconnecting => "RECONNECTING",
        }
    }

    pub fn is_relay(self) -> bool {
        matches!(self, ConnectionMode::Relay)
    }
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

/// Classifies the currently selected QUIC path as Local, Direct P2P, or Relay.
pub fn classify_connection_mode(connection: &Connection) -> ConnectionMode {
    let paths = connection.paths();
    let selected = paths
        .iter()
        .find(|path| path.is_selected())
        .or_else(|| paths.iter().next());
    match selected {
        Some(path) if path.is_relay() => ConnectionMode::Relay,
        Some(path) => match path.remote_addr() {
            TransportAddr::Ip(sock) if is_local_ip(sock.ip()) => ConnectionMode::Local,
            TransportAddr::Ip(_) => ConnectionMode::Direct,
            TransportAddr::Relay(_) => ConnectionMode::Relay,
            _ => ConnectionMode::Direct,
        },
        None => ConnectionMode::Direct,
    }
}

/// Validates and parses an optional custom relay URL (`""` -> `None`, invalid -> `TossError::InvalidRelayUrl`).
pub fn parse_custom_relay_url(raw: &str) -> TossResult<Option<RelayUrl>> {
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

/// Waits briefly for UDP NAT hole-punching to upgrade from Relay to Direct/Local before bulk transfer.
pub async fn wait_for_direct_path(
    connection: &Connection,
    max_wait: Duration,
    token: &CancellationToken,
) -> ConnectionMode {
    let initial = classify_connection_mode(connection);
    if !initial.is_relay() {
        return initial;
    }
    let deadline = Instant::now() + max_wait;
    loop {
        if Instant::now() >= deadline {
            return classify_connection_mode(connection);
        }
        tokio::select! {
            _ = token.cancelled() => return classify_connection_mode(connection),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        let current = classify_connection_mode(connection);
        if !current.is_relay() {
            return current;
        }
    }
}

/// Builds a high-BDP QUIC transport configuration using CUBIC, PMTUD, and UDP GSO.
pub fn build_transport_config() -> QuicTransportConfig {
    let mut cubic = CubicConfig::default();
    cubic.initial_window(512 * 1024);
    QuicTransportConfig::builder()
        .congestion_controller_factory(Arc::new(cubic))
        .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
        .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
        .send_window(SEND_WINDOW)
        .mtu_discovery_config(Some(MtuDiscoveryConfig::default()))
        .enable_segmentation_offload(true)
        .keep_alive_interval(std::time::Duration::from_secs(5))
        .max_concurrent_bidi_streams(VarInt::from_u32(128))
        .build()
}

/// Probes OS UDP socket buffer limits (targeting 16 MiB, falling back to 8 MiB).
pub fn probe_udp_socket_buffers() -> (usize, usize) {
    let Ok(sock) = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)) else {
        return (0, 0);
    };
    for target in [16 * 1024 * 1024, 8 * 1024 * 1024] {
        if sock.set_recv_buffer_size(target).is_ok() {
            break;
        }
    }
    for target in [16 * 1024 * 1024, 8 * 1024 * 1024] {
        if sock.set_send_buffer_size(target).is_ok() {
            break;
        }
    }
    let rcv = sock.recv_buffer_size().unwrap_or(0);
    let snd = sock.send_buffer_size().unwrap_or(0);
    tracing::info!("UDP socket buffer probe: SO_RCVBUF={rcv} SO_SNDBUF={snd}");
    (rcv, snd)
}

/// Binds a fresh ephemeral Ed25519 Iroh endpoint per transfer session using ONLY
/// free public Iroh defaults (`RelayMode::Default`, mDNS, DnsDiscovery) or an optional
/// user-configured self-hosted `custom_relay_url` (zero API keys, zero telemetry).
pub async fn bind_ephemeral_endpoint(
    lan_only: bool,
    custom_relay_url: Option<&str>,
    force_local_test: bool,
    alpns: Vec<Vec<u8>>,
) -> TossResult<Endpoint> {
    bind_endpoint_with_key(SecretKey::generate(), lan_only, custom_relay_url, force_local_test, alpns)
        .await
}

/// Binds an endpoint with a caller-supplied identity. A sender persists this key so that,
/// after the app restarts, its share comes back under the same EndpointId and the old ticket
/// still reaches it.
pub async fn bind_endpoint_with_key(
    secret: SecretKey,
    lan_only: bool,
    custom_relay_url: Option<&str>,
    force_local_test: bool,
    alpns: Vec<Vec<u8>>,
) -> TossResult<Endpoint> {
    let transport = build_transport_config();

    if force_local_test {
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret)
            .relay_mode(RelayMode::Disabled)
            .addr_filter(AddrFilter::ip_only())
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")
            .map_err(TossError::engine)?
            .transport_config(transport);
        if !alpns.is_empty() {
            builder = builder.alpns(alpns);
        }
        return builder.bind().await.map_err(TossError::engine);
    }

    if lan_only {
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret.clone())
            .relay_mode(RelayMode::Disabled)
            .addr_filter(AddrFilter::ip_only())
            .transport_config(transport.clone())
            .address_lookup(MdnsAddressLookup::builder());
        if !alpns.is_empty() {
            builder = builder.alpns(alpns.clone());
        }
        match builder.bind().await {
            Ok(ep) => return Ok(ep),
            Err(err) => {
                tracing::warn!("mDNS bind failed, falling back to direct IP only: {err}");
                let mut fallback = Endpoint::builder(presets::Minimal)
                    .secret_key(secret)
                    .relay_mode(RelayMode::Disabled)
                    .addr_filter(AddrFilter::ip_only())
                    .transport_config(transport);
                if !alpns.is_empty() {
                    fallback = fallback.alpns(alpns);
                }
                return fallback.bind().await.map_err(TossError::engine);
            }
        }
    }

    let custom_relay = match custom_relay_url {
        Some(raw) => parse_custom_relay_url(raw)?,
        None => None,
    };

    let mut builder = Endpoint::builder(presets::N0)
        .secret_key(secret.clone())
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
            tracing::warn!("mDNS bind failed on N0 endpoint, continuing without mDNS: {err}");
            let mut fallback = Endpoint::builder(presets::N0)
                .secret_key(secret)
                .transport_config(transport);
            if let Some(relay_url) = custom_relay {
                fallback = fallback.relay_mode(RelayMode::Custom(RelayMap::from(relay_url)));
            }
            if !alpns.is_empty() {
                fallback = fallback.alpns(alpns);
            }
            fallback.bind().await.map_err(TossError::engine)
        }
    }
}
