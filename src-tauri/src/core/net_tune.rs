use std::{net::IpAddr, sync::Arc, time::Duration};

use futures_util::StreamExt;
use iroh::{
    address_lookup::AddrFilter,
    endpoint::{
        presets, AckFrequencyConfig, Connection, IdleTimeout, MtuDiscoveryConfig, Path,
        QuicTransportConfig, VarInt,
    },
    Endpoint, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use socket2::{Domain, Protocol, Socket, Type};
use tokio_util::sync::CancellationToken;

use crate::core::{
    adaptive_cc::AdaptiveControllerFactory,
    error::{TossError, TossResult},
};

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

fn classify_path(path: &Path<'_>) -> ConnectionMode {
    if path.is_relay() {
        return ConnectionMode::Relay;
    }
    match path.remote_addr() {
        TransportAddr::Ip(sock) if is_local_ip(sock.ip()) => ConnectionMode::Local,
        TransportAddr::Ip(_) => ConnectionMode::Direct,
        TransportAddr::Relay(_) => ConnectionMode::Relay,
        _ => ConnectionMode::Direct,
    }
}

/// Classifies the currently active data-carrying QUIC path as Local, Direct P2P, Relay, or Reconnecting.
pub fn classify_connection_mode(connection: &Connection) -> ConnectionMode {
    let paths = connection.paths();
    if let Some(selected) = paths.iter().find(|path| path.is_selected()) {
        return classify_path(&selected);
    }
    // Transiently no path is marked selected: choose the open path carrying the most traffic,
    // preferring primary IP paths over backup relay rather than picking arbitrarily.
    let best = paths.iter().max_by_key(|p| {
        let s = p.stats();
        let traffic = s.udp_tx.bytes.saturating_add(s.udp_rx.bytes);
        let tier: u64 = if p.is_relay() { 0 } else { 1 };
        (tier, traffic)
    });
    match best {
        Some(path) => classify_path(&path),
        None => ConnectionMode::Reconnecting,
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

/// Waits briefly for UDP NAT hole-punching to upgrade from Relay/Reconnecting to Direct/Local.
///
/// Uses `connection.paths_stream()` for immediate event-driven wakeup instead of polling.
pub async fn wait_for_direct_path(
    connection: &Connection,
    max_wait: Duration,
    token: &CancellationToken,
) -> ConnectionMode {
    let initial = classify_connection_mode(connection);
    if matches!(initial, ConnectionMode::Direct | ConnectionMode::Local) {
        return initial;
    }
    let mut stream = connection.paths_stream();
    let deadline = tokio::time::sleep(max_wait);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = token.cancelled() => return classify_connection_mode(connection),
            _ = &mut deadline => return classify_connection_mode(connection),
            next = stream.next() => {
                match next {
                    Some(_paths) => {
                        let current = classify_connection_mode(connection);
                        if matches!(current, ConnectionMode::Direct | ConnectionMode::Local) {
                            return current;
                        }
                    }
                    None => return classify_connection_mode(connection),
                }
            }
        }
    }
}

/// Builds Toss's adaptive QUIC transport configuration:
/// - Per-path hybrid congestion control (`AdaptiveControllerFactory`): unpaced CUBIC on low-RTT/low-loss
///   LAN links (`prefer_lan` or detected `min_rtt < 12ms`), BBR-style ACK-clocked delivery rate +
///   queue-inflation loss discrimination on WAN/cellular/CGNAT/relay links.
/// - Reordering-tolerant loss thresholds (`packet_threshold(5)`, `time_threshold(1.25)`) & ACK frequency
///   extension (`ack_eliciting_threshold(8)`, `max_ack_delay(20ms)`, `reordering_threshold(4)`).
/// - Fast path keep-alive (3s) & per-path idle timeout (15s) inside a 45s connection idle window so
///   NAT bindings survive without session resets while dead direct paths fail over to Relay quickly.
pub fn build_transport_config(lan: bool) -> QuicTransportConfig {
    let mut ack_cfg = AckFrequencyConfig::default();
    ack_cfg
        .ack_eliciting_threshold(VarInt::from_u32(8))
        .max_ack_delay(Some(Duration::from_millis(20)))
        .reordering_threshold(VarInt::from_u32(4));

    let idle_timeout = IdleTimeout::try_from(Duration::from_secs(45)).ok();

    QuicTransportConfig::builder()
        .congestion_controller_factory(Arc::new(AdaptiveControllerFactory::new(lan)))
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
        .default_path_keep_alive_interval(Duration::from_secs(3))
        .default_path_max_idle_timeout(Duration::from_secs(15))
        .keep_alive_interval(Duration::from_secs(3))
        .max_idle_timeout(idle_timeout)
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

#[cfg(feature = "net-sim")]
pub mod sim_hook {
    use std::sync::{Arc, Mutex};

    use iroh::{
        address_lookup::memory::MemoryLookup,
        endpoint::{transports::CustomTransport, presets, QuicTransportConfig, VarInt},
        tls::CaTlsConfig,
        Endpoint, EndpointAddr, EndpointId, RelayMap, RelayMode, RelayUrl, SecretKey,
        TransportAddr,
    };
    use noq_proto::congestion::{Bbr3Config, CubicConfig};

    use super::{CONNECTION_RECEIVE_WINDOW, SEND_WINDOW, STREAM_RECEIVE_WINDOW};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum SimCcProfile {
        /// HEAD (ba9ca4e) baseline: CUBIC with 512 KiB initial window.
        LegacyHeadCubic,
        /// Uncommitted partial fix baseline: BBRv3 default.
        Bbr3Default,
        /// Standard noq CUBIC default (small IW).
        CubicDefault,
        /// Current build_transport_config(lan=false).
        CurrentWan,
        /// Current build_transport_config(lan=true).
        CurrentLan,
    }

    #[derive(Clone)]
    pub struct SimEndpointPlan {
        pub custom_transport: Arc<dyn CustomTransport>,
        pub custom_addr: TransportAddr,
        pub memory_lookup: MemoryLookup,
        pub relay_url: Option<RelayUrl>,
        pub cc_profile: SimCcProfile,
        pub register_addr_immediately: bool,
    }

    pub type SimFactoryFn = Arc<dyn Fn(EndpointId) -> Option<SimEndpointPlan> + Send + Sync>;

    static SIM_FACTORY: Mutex<Option<SimFactoryFn>> = Mutex::new(None);

    pub struct SimGuard;

    impl Drop for SimGuard {
        fn drop(&mut self) {
            if let Ok(mut g) = SIM_FACTORY.lock() {
                *g = None;
            }
        }
    }

    pub fn install(factory: SimFactoryFn) -> SimGuard {
        let mut g = SIM_FACTORY.lock().unwrap_or_else(|p| p.into_inner());
        *g = Some(factory);
        SimGuard
    }

    pub fn build_sim_transport(profile: SimCcProfile) -> QuicTransportConfig {
        match profile {
            SimCcProfile::LegacyHeadCubic => {
                let mut cubic = CubicConfig::default();
                cubic.initial_window(512 * 1024);
                QuicTransportConfig::builder()
                    .congestion_controller_factory(Arc::new(cubic))
                    .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
                    .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
                    .send_window(SEND_WINDOW)
                    .mtu_discovery_config(Some(super::MtuDiscoveryConfig::default()))
                    .enable_segmentation_offload(true)
                    .keep_alive_interval(std::time::Duration::from_secs(5))
                    .max_concurrent_bidi_streams(VarInt::from_u32(128))
                    .build()
            }
            SimCcProfile::Bbr3Default => QuicTransportConfig::builder()
                .congestion_controller_factory(Arc::new(Bbr3Config::default()))
                .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
                .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
                .send_window(SEND_WINDOW)
                .mtu_discovery_config(Some(super::MtuDiscoveryConfig::default()))
                .enable_segmentation_offload(true)
                .keep_alive_interval(std::time::Duration::from_secs(5))
                .max_concurrent_bidi_streams(VarInt::from_u32(128))
                .build(),
            SimCcProfile::CubicDefault => QuicTransportConfig::builder()
                .congestion_controller_factory(Arc::new(CubicConfig::default()))
                .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
                .receive_window(VarInt::from_u32(CONNECTION_RECEIVE_WINDOW))
                .send_window(SEND_WINDOW)
                .mtu_discovery_config(Some(super::MtuDiscoveryConfig::default()))
                .enable_segmentation_offload(true)
                .keep_alive_interval(std::time::Duration::from_secs(5))
                .max_concurrent_bidi_streams(VarInt::from_u32(128))
                .build(),
            SimCcProfile::CurrentWan => super::build_transport_config(false),
            SimCcProfile::CurrentLan => super::build_transport_config(true),
        }
    }

    pub async fn try_bind_sim(
        secret: &SecretKey,
        alpns: &[Vec<u8>],
    ) -> Option<crate::core::error::TossResult<Endpoint>> {
        let factory = {
            let g = SIM_FACTORY.lock().unwrap_or_else(|p| p.into_inner());
            g.clone()?
        };
        let id = secret.public();
        let plan = factory(id)?;
        let transport = build_sim_transport(plan.cc_profile);
        let relay_mode = match &plan.relay_url {
            Some(url) => RelayMode::Custom(RelayMap::from(url.clone())),
            None => RelayMode::Disabled,
        };
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(secret.clone())
            .transport_config(transport)
            .clear_ip_transports()
            .relay_mode(relay_mode)
            .ca_tls_config(CaTlsConfig::insecure_skip_verify())
            .add_custom_transport(plan.custom_transport)
            .address_lookup(plan.memory_lookup.clone());
        if !alpns.is_empty() {
            builder = builder.alpns(alpns.to_vec());
        }
        let ep = match builder.bind().await {
            Ok(ep) => ep,
            Err(e) => return Some(Err(crate::core::error::TossError::engine(e))),
        };
        if plan.register_addr_immediately {
            let mut addrs = vec![plan.custom_addr];
            if let Some(relay_url) = plan.relay_url {
                addrs.push(TransportAddr::Relay(relay_url));
            }
            plan.memory_lookup
                .add_endpoint_info(EndpointAddr::from_parts(id, addrs));
        }
        Some(Ok(ep))
    }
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
    #[cfg(feature = "net-sim")]
    if let Some(res) = sim_hook::try_bind_sim(&secret, &alpns).await {
        return res;
    }

    let transport = build_transport_config(lan_only || force_local_test);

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
