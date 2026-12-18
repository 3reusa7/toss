use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    fs::File,
    io::{self, Write},
    net::Ipv4Addr,
    num::NonZeroU32,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use bytes::Bytes;
use iroh::{
    address_lookup::memory::MemoryLookup,
    endpoint::{
        transports::{CustomEndpoint, CustomSender, CustomTransport, RecvInfo, Transmit},
        presets,
    },
    tls::CaTlsConfig,
    Endpoint, EndpointAddr, EndpointId, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
};
use iroh_base::CustomAddr;
use iroh_relay::server::{
    testing::self_signed_tls_certs_and_config, AllowAll, CertConfig, ClientRateLimit, Limits,
    QuicConfig, RelayConfig as RelayServerConfig, RelayUrls, Server, ServerConfig, TlsConfig,
};
use rand::{rngs::SmallRng, RngExt, SeedableRng};
use tokio::sync::Notify;
use toss::core::{
    net_tune::sim_hook::{self, SimCcProfile, SimEndpointPlan, SimGuard},
    EventSink, FileReadyEvent, ProgressEvent, SendPrepEvent, TransferDoneEvent,
    TransferErrorEvent,
};

pub const IMPAIRED_TRANSPORT_ID: u64 = 0x544F_5353; // "TOSS"

#[derive(Debug, Clone)]
pub struct DirLinkConfig {
    /// Link capacity in bits per second (0 = unlimited).
    pub bandwidth_bps: u64,
    /// Base one-way propagation delay in milliseconds.
    pub one_way_delay_ms: f64,
    /// Uniform jitter added on top of one_way_delay_ms (0..=jitter_ms).
    pub jitter_ms: f64,
    /// Random uniform packet loss percentage (0.0..=100.0).
    pub loss_pct: f64,
    /// Probability that a loss starts a short burst of `burst_len` dropped packets.
    pub burst_loss_prob: f64,
    pub burst_len: usize,
    /// Maximum router queue depth in bytes (0 = auto 2*BDP, min 64 KiB).
    pub queue_bytes: usize,
    /// Max UDP datagram payload+headers size before drop (0 = unlimited / 1500 default).
    pub max_mtu: usize,
}

impl Default for DirLinkConfig {
    fn default() -> Self {
        Self {
            bandwidth_bps: 10_000_000,
            one_way_delay_ms: 50.0,
            jitter_ms: 0.0,
            loss_pct: 0.0,
            burst_loss_prob: 0.0,
            burst_len: 1,
            queue_bytes: 0,
            max_mtu: 0,
        }
    }
}

impl DirLinkConfig {
    pub fn effective_queue_bytes(&self) -> usize {
        if self.queue_bytes > 0 {
            return self.queue_bytes;
        }
        if self.bandwidth_bps == 0 {
            return 8 * 1024 * 1024;
        }
        let rtt_secs = (self.one_way_delay_ms * 2.0) / 1000.0;
        let bdp_bytes = ((self.bandwidth_bps as f64 / 8.0) * rtt_secs) as usize;
        (bdp_bytes * 2).max(64 * 1024)
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct NetworkScenario {
    pub name: String,
    pub forward: DirLinkConfig, // sender -> receiver
    pub reverse: DirLinkConfig, // receiver -> sender
    pub gso_segments: usize,
}

impl NetworkScenario {
    pub fn symmetric(name: impl Into<String>, bw_mbps: u64, rtt_ms: f64, loss_pct: f64) -> Self {
        let bw = bw_mbps * 1_000_000;
        let dir = DirLinkConfig {
            bandwidth_bps: bw,
            one_way_delay_ms: rtt_ms / 2.0,
            jitter_ms: 0.0,
            loss_pct,
            burst_loss_prob: 0.0,
            burst_len: 1,
            queue_bytes: 0,
            max_mtu: 1500,
        };
        Self {
            name: name.into(),
            forward: dir.clone(),
            reverse: dir,
            gso_segments: 64,
        }
    }

    pub fn asymmetric(
        name: impl Into<String>,
        fwd_mbps: u64,
        rev_mbps: u64,
        rtt_ms: f64,
        jitter_ms: f64,
        loss_pct: f64,
        queue_bytes: usize,
    ) -> Self {
        Self {
            name: name.into(),
            forward: DirLinkConfig {
                bandwidth_bps: fwd_mbps * 1_000_000,
                one_way_delay_ms: rtt_ms / 2.0,
                jitter_ms,
                loss_pct,
                burst_loss_prob: 0.0,
                burst_len: 1,
                queue_bytes,
                max_mtu: 1500,
            },
            reverse: DirLinkConfig {
                bandwidth_bps: rev_mbps * 1_000_000,
                one_way_delay_ms: rtt_ms / 2.0,
                jitter_ms,
                loss_pct,
                burst_loss_prob: 0.0,
                burst_len: 1,
                queue_bytes,
                max_mtu: 1500,
            },
            gso_segments: 64,
        }
    }
}

#[derive(Debug, Default)]
pub struct LinkCounters {
    pub tx_packets: AtomicU64,
    pub tx_bytes: AtomicU64,
    pub delivered_packets: AtomicU64,
    pub delivered_bytes: AtomicU64,
    pub dropped_loss: AtomicU64,
    pub dropped_queue: AtomicU64,
    pub dropped_mtu: AtomicU64,
    pub dropped_blackout: AtomicU64,
}

#[derive(Debug)]
struct DeliveryItem {
    deliver_at: Instant,
    seq: u64,
    from: EndpointId,
    to: EndpointId,
    data: Bytes,
}

impl PartialEq for DeliveryItem {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at == other.deliver_at && self.seq == other.seq
    }
}
impl Eq for DeliveryItem {}
impl PartialOrd for DeliveryItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for DeliveryItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deliver_at
            .cmp(&other.deliver_at)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

#[derive(Debug)]
struct RecvQueue {
    ready: std::collections::VecDeque<(EndpointId, Bytes)>,
    waker: Option<Waker>,
    closed: bool,
}

impl RecvQueue {
    fn new() -> Self {
        Self {
            ready: std::collections::VecDeque::new(),
            waker: None,
            closed: false,
        }
    }

    fn push(&mut self, from: EndpointId, data: Bytes) {
        if self.closed {
            return;
        }
        self.ready.push_back((from, data));
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }
}

struct DirState {
    cfg: Mutex<DirLinkConfig>,
    next_wire_free: Mutex<Instant>,
    burst_rem: Mutex<usize>,
    rng: Mutex<SmallRng>,
    counters: Arc<LinkCounters>,
    seq: AtomicU64,
    in_flight: Mutex<BinaryHeap<Reverse<DeliveryItem>>>,
    notify: Notify,
}

impl DirState {
    fn new(cfg: DirLinkConfig, seed: u64) -> Self {
        Self {
            cfg: Mutex::new(cfg),
            next_wire_free: Mutex::new(Instant::now()),
            burst_rem: Mutex::new(0),
            rng: Mutex::new(SmallRng::seed_from_u64(seed)),
            counters: Arc::new(LinkCounters::default()),
            seq: AtomicU64::new(0),
            in_flight: Mutex::new(BinaryHeap::new()),
            notify: Notify::new(),
        }
    }
}

struct NetInner {
    endpoints: Mutex<HashMap<EndpointId, Arc<Mutex<RecvQueue>>>>,
    sender_id: Mutex<Option<EndpointId>>,
    forward: Arc<DirState>,
    reverse: Arc<DirState>,
    blackout: AtomicBool,
    drop_direct: AtomicBool,
    gso_segments: usize,
    lookup: MemoryLookup,
    relay_url: Mutex<Option<RelayUrl>>,
    shutdown: AtomicBool,
}

impl std::fmt::Debug for NetInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetInner")
            .field("gso_segments", &self.gso_segments)
            .finish()
    }
}

#[derive(Clone)]
pub struct ImpairedNetwork {
    inner: Arc<NetInner>,
    _tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl Drop for ImpairedNetwork {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) <= 2 {
            self.inner.shutdown.store(true, Ordering::Release);
            self.inner.forward.notify.notify_waiters();
            self.inner.reverse.notify.notify_waiters();
            if let Ok(mut tasks) = self._tasks.lock() {
                for handle in tasks.drain(..) {
                    handle.abort();
                }
            }
        }
    }
}

impl ImpairedNetwork {
    pub fn new(scenario: NetworkScenario, seed: u64) -> Self {
        let inner = Arc::new(NetInner {
            endpoints: Mutex::new(HashMap::new()),
            sender_id: Mutex::new(None),
            forward: Arc::new(DirState::new(scenario.forward, seed)),
            reverse: Arc::new(DirState::new(scenario.reverse, seed ^ 0x9E37_79B9_7F4A_7C15)),
            blackout: AtomicBool::new(false),
            drop_direct: AtomicBool::new(false),
            gso_segments: scenario.gso_segments.max(1),
            lookup: MemoryLookup::new(),
            relay_url: Mutex::new(None),
            shutdown: AtomicBool::new(false),
        });

        let t1 = tokio::spawn(run_dir_delivery(inner.clone(), inner.forward.clone()));
        let t2 = tokio::spawn(run_dir_delivery(inner.clone(), inner.reverse.clone()));

        Self {
            inner,
            _tasks: Arc::new(Mutex::new(vec![t1, t2])),
        }
    }

    pub fn set_relay_url(&self, url: Option<RelayUrl>) {
        *self.inner.relay_url.lock().unwrap() = url;
    }

    pub fn relay_url(&self) -> Option<RelayUrl> {
        self.inner.relay_url.lock().unwrap().clone()
    }

    pub fn memory_lookup(&self) -> MemoryLookup {
        self.inner.lookup.clone()
    }

    pub fn set_blackout(&self, active: bool) {
        self.inner.blackout.store(active, Ordering::Release);
    }

    pub fn set_drop_direct(&self, active: bool) {
        self.inner.drop_direct.store(active, Ordering::Release);
    }

    pub fn forward_counters(&self) -> &LinkCounters {
        &self.inner.forward.counters
    }

    #[allow(dead_code)]
    pub fn reverse_counters(&self) -> &LinkCounters {
        &self.inner.reverse.counters
    }

    pub fn register_role(&self, id: EndpointId, is_sender: bool) -> Arc<ImpairedTransport> {
        if is_sender {
            *self.inner.sender_id.lock().unwrap() = Some(id);
        }
        let mut map = self.inner.endpoints.lock().unwrap();
        let queue = map
            .entry(id)
            .or_insert_with(|| Arc::new(Mutex::new(RecvQueue::new())))
            .clone();
        Arc::new(ImpairedTransport {
            id,
            addr_watch: n0_watcher::Watchable::new(vec![to_custom_addr(id)]),
            queue,
            net: self.inner.clone(),
        })
    }

    pub fn advertise_endpoint(&self, id: EndpointId) {
        let mut addrs = vec![TransportAddr::Custom(to_custom_addr(id))];
        if let Some(url) = self.relay_url() {
            addrs.push(TransportAddr::Relay(url));
        }
        self.inner
            .lookup
            .add_endpoint_info(EndpointAddr::from_parts(id, addrs));
    }

    /// Installs the `net_tune::sim_hook` so `TossEngine` sessions use this network automatically.
    /// The first newly bound endpoint in a Toss session with ALPN `TOSS_ALPN` is sender, or callers
    /// can pass `explicit_sender` if known. Here we determine role lazily: `start_send` always binds
    /// BEFORE `start_receive`!
    pub fn install_toss_hook(
        &self,
        cc_profile: SimCcProfile,
        register_immediately: bool,
    ) -> SimGuard {
        let net = self.clone();
        let sender_assigned = Arc::new(AtomicBool::new(false));
        sim_hook::install(Arc::new(move |id: EndpointId| {
            let is_sender = !sender_assigned.swap(true, Ordering::AcqRel);
            let transport = net.register_role(id, is_sender);
            Some(SimEndpointPlan {
                custom_transport: transport,
                custom_addr: TransportAddr::Custom(to_custom_addr(id)),
                memory_lookup: net.memory_lookup(),
                relay_url: net.relay_url(),
                cc_profile,
                register_addr_immediately: register_immediately,
            })
        }))
    }
}

async fn run_dir_delivery(net: Arc<NetInner>, dir: Arc<DirState>) {
    loop {
        if net.shutdown.load(Ordering::Acquire) {
            break;
        }
        let next_due = {
            let mut heap = dir.in_flight.lock().unwrap();
            let now = Instant::now();
            while let Some(Reverse(item)) = heap.peek() {
                if item.deliver_at <= now {
                    let Reverse(pkt) = heap.pop().unwrap();
                    dir.counters.delivered_packets.fetch_add(1, Ordering::Relaxed);
                    dir.counters
                        .delivered_bytes
                        .fetch_add(pkt.data.len() as u64, Ordering::Relaxed);
                    drop(heap);
                    if let Some(q) = net.endpoints.lock().unwrap().get(&pkt.to).cloned() {
                        q.lock().unwrap().push(pkt.from, pkt.data);
                    }
                    heap = dir.in_flight.lock().unwrap();
                    continue;
                } else {
                    break;
                }
            }
            heap.peek().map(|Reverse(i)| i.deliver_at)
        };

        if let Some(deadline) = next_due {
            tokio::select! {
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {}
                _ = dir.notify.notified() => {}
            }
        } else {
            dir.notify.notified().await;
        }
    }
}

#[derive(Debug)]
pub struct ImpairedTransport {
    id: EndpointId,
    addr_watch: n0_watcher::Watchable<Vec<CustomAddr>>,
    queue: Arc<Mutex<RecvQueue>>,
    net: Arc<NetInner>,
}

impl CustomTransport for ImpairedTransport {
    fn bind(&self) -> io::Result<Box<dyn CustomEndpoint>> {
        Ok(Box::new(ImpairedEndpointHandle {
            id: self.id,
            addr_watch: self.addr_watch.clone(),
            queue: self.queue.clone(),
            net: self.net.clone(),
        }))
    }
}

#[derive(Debug)]
struct ImpairedEndpointHandle {
    id: EndpointId,
    addr_watch: n0_watcher::Watchable<Vec<CustomAddr>>,
    queue: Arc<Mutex<RecvQueue>>,
    net: Arc<NetInner>,
}

impl CustomEndpoint for ImpairedEndpointHandle {
    fn watch_local_addrs(&self) -> n0_watcher::Direct<Vec<CustomAddr>> {
        self.addr_watch.watch()
    }

    fn create_sender(&self) -> Arc<dyn CustomSender> {
        Arc::new(ImpairedSender {
            from: self.id,
            net: self.net.clone(),
        })
    }

    fn max_transmit_segments(&self) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(self.net.gso_segments).unwrap_or(std::num::NonZeroUsize::MIN)
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context,
        bufs: &mut [io::IoSliceMut<'_>],
        metas: &mut [noq_udp::RecvMeta],
        recv_infos: &mut [RecvInfo],
    ) -> Poll<io::Result<usize>> {
        let mut q = self.queue.lock().unwrap();
        if q.closed {
            return Poll::Ready(Err(io::Error::other("transport closed")));
        }
        if q.ready.is_empty() {
            q.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let max_slots = bufs.len().min(metas.len()).min(recv_infos.len());
        let mut count = 0usize;
        while count < max_slots {
            let Some((_from, data)) = q.ready.front() else {
                break;
            };
            if bufs[count].len() < data.len() {
                break;
            }
            let (from, data) = q.ready.pop_front().unwrap();
            let len = data.len();
            bufs[count][..len].copy_from_slice(&data);
            metas[count].len = len;
            metas[count].stride = len;
            recv_infos[count] =
                RecvInfo::new(to_custom_addr(from), Some(to_custom_addr(self.id)));
            count += 1;
        }
        if count > 0 {
            Poll::Ready(Ok(count))
        } else {
            q.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[derive(Debug)]
struct ImpairedSender {
    from: EndpointId,
    net: Arc<NetInner>,
}

impl CustomSender for ImpairedSender {
    fn is_valid_send_addr(&self, addr: &CustomAddr) -> bool {
        addr.id() == IMPAIRED_TRANSPORT_ID
    }

    fn poll_send(
        &self,
        _cx: &mut Context,
        dst: &CustomAddr,
        _src: Option<&CustomAddr>,
        transmit: &Transmit<'_>,
    ) -> Poll<io::Result<()>> {
        let Ok(dst_id) = parse_custom_addr(dst) else {
            return Poll::Ready(Err(io::Error::other("invalid custom addr")));
        };
        let sender_id = *self.net.sender_id.lock().unwrap();
        let dir = if Some(self.from) == sender_id {
            &self.net.forward
        } else {
            &self.net.reverse
        };

        let seg_size = transmit
            .segment_size
            .unwrap_or(transmit.contents.len())
            .max(1);
        let blackout = self.net.blackout.load(Ordering::Acquire)
            || self.net.drop_direct.load(Ordering::Acquire);

        let now = Instant::now();
        let cfg = dir.cfg.lock().unwrap().clone();
        let q_limit = cfg.effective_queue_bytes();

        for slice in transmit.contents.chunks(seg_size) {
            let wire_len = slice.len() + 28;
            dir.counters.tx_packets.fetch_add(1, Ordering::Relaxed);
            dir.counters
                .tx_bytes
                .fetch_add(slice.len() as u64, Ordering::Relaxed);

            if blackout {
                dir.counters.dropped_blackout.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if cfg.max_mtu > 0 && wire_len > cfg.max_mtu {
                dir.counters.dropped_mtu.fetch_add(1, Ordering::Relaxed);
                continue;
            }

            let lost = {
                let mut burst = dir.burst_rem.lock().unwrap();
                if *burst > 0 {
                    *burst -= 1;
                    true
                } else if cfg.loss_pct > 0.0 {
                    let mut rng = dir.rng.lock().unwrap();
                    let p: f64 = rng.random_range(0.0..100.0);
                    if p < cfg.loss_pct {
                        if cfg.burst_loss_prob > 0.0 && cfg.burst_len > 1 {
                            let bp: f64 = rng.random_range(0.0..1.0);
                            if bp < cfg.burst_loss_prob {
                                *burst = cfg.burst_len - 1;
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            };
            if lost {
                dir.counters.dropped_loss.fetch_add(1, Ordering::Relaxed);
                continue;
            }

            let depart_at = {
                let mut next_free = dir.next_wire_free.lock().unwrap();
                let backlog_dur = next_free.saturating_duration_since(now);
                if cfg.bandwidth_bps > 0 {
                    let backlog_bytes =
                        (backlog_dur.as_secs_f64() * (cfg.bandwidth_bps as f64) / 8.0) as usize;
                    if backlog_bytes + wire_len > q_limit {
                        dir.counters.dropped_queue.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }
                let start = (*next_free).max(now);
                let ser_dur = if cfg.bandwidth_bps > 0 {
                    let nanos = ((wire_len as f64 * 8.0) * 1e9) / (cfg.bandwidth_bps as f64);
                    Duration::from_nanos(nanos.round() as u64)
                } else {
                    Duration::ZERO
                };
                let finish = start + ser_dur;
                *next_free = finish;
                finish
            };

            let jitter = if cfg.jitter_ms > 0.0 {
                let mut rng = dir.rng.lock().unwrap();
                rng.random_range(0.0..=cfg.jitter_ms)
            } else {
                0.0
            };
            let prop_dur = Duration::from_secs_f64(((cfg.one_way_delay_ms + jitter) / 1000.0).max(0.0));
            let deliver_at = depart_at + prop_dur;
            let seq = dir.seq.fetch_add(1, Ordering::Relaxed);

            let should_notify = {
                let mut heap = dir.in_flight.lock().unwrap();
                let earlier = heap
                    .peek()
                    .is_none_or(|Reverse(top)| deliver_at < top.deliver_at);
                heap.push(Reverse(DeliveryItem {
                    deliver_at,
                    seq,
                    from: self.from,
                    to: dst_id,
                    data: Bytes::copy_from_slice(slice),
                }));
                earlier
            };
            if should_notify {
                dir.notify.notify_one();
            }
        }

        Poll::Ready(Ok(()))
    }
}

pub fn to_custom_addr(id: EndpointId) -> CustomAddr {
    CustomAddr::from((IMPAIRED_TRANSPORT_ID, &id.as_bytes()[..]))
}

fn parse_custom_addr(addr: &CustomAddr) -> io::Result<EndpointId> {
    if addr.id() != IMPAIRED_TRANSPORT_ID {
        return Err(io::Error::other("unexpected transport id"));
    }
    let bytes: &[u8; 32] = addr
        .data()
        .try_into()
        .map_err(|_| io::Error::other("invalid endpoint id bytes"))?;
    EndpointId::from_bytes(bytes).map_err(|_| io::Error::other("invalid endpoint id"))
}

pub type DynResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Spawns a real in-process TLS `iroh-relay` server on localhost with optional per-client rx limit.
pub async fn spawn_local_relay(
    rate_limit_bps: Option<u32>,
    burst_bytes: Option<u32>,
) -> DynResult<(Server, RelayUrl)> {
    let (_certs, server_config) = self_signed_tls_certs_and_config();
    let https_listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let tls = TlsConfig::from_https_listener(https_listener, CertConfig::Manual { server_config })?;
    let relay_url_str = format!("https://{}", tls.https_bind_addr);
    let mut relay = RelayServerConfig::new((Ipv4Addr::LOCALHOST, 0));
    relay.tls = Some(tls);
    relay.key_cache_capacity = Some(1024);
    relay.access = Arc::new(AllowAll);
    relay.relay_urls = Some(RelayUrls::new([relay_url_str.parse()?])?);
    if let Some(bps) = rate_limit_bps {
        let mut limits = Limits::default();
        if let Some(nz) = NonZeroU32::new(bps) {
            let mut rl = ClientRateLimit::new(nz);
            rl.max_burst_bytes = burst_bytes.and_then(NonZeroU32::new);
            limits.client_rx = Some(rl);
        }
        relay.limits = limits;
    }
    let mut cfg = ServerConfig::default();
    cfg.relay = Some(relay);
    cfg.quic = Some(QuicConfig::new((Ipv4Addr::LOCALHOST, 0)));
    let server = Server::spawn(cfg).await?;
    let url: RelayUrl = format!("https://{}", server.https_addr().expect("https configured"))
        .parse()?;
    Ok((server, url))
}

/// Builds a stand-alone iroh Endpoint (for iroh-blobs comparisons) on the same `ImpairedNetwork`.
pub async fn bind_blobs_sim_endpoint(
    net: &ImpairedNetwork,
    secret: SecretKey,
    cc_profile: SimCcProfile,
    alpns: Vec<Vec<u8>>,
) -> DynResult<Endpoint> {
    let id = secret.public();
    let transport = net.register_role(id, alpns.iter().any(|a| a == iroh_blobs::ALPN));
    let qcfg = sim_hook::build_sim_transport(cc_profile);
    let relay_mode = match net.relay_url() {
        Some(url) => RelayMode::Custom(RelayMap::from(url)),
        None => RelayMode::Disabled,
    };
    let mut builder = Endpoint::builder(presets::Minimal)
        .secret_key(secret)
        .transport_config(qcfg)
        .clear_ip_transports()
        .relay_mode(relay_mode)
        .ca_tls_config(CaTlsConfig::insecure_skip_verify())
        .add_custom_transport(transport)
        .address_lookup(net.memory_lookup());
    if !alpns.is_empty() {
        builder = builder.alpns(alpns);
    }
    let ep = builder.bind().await?;
    net.advertise_endpoint(id);
    Ok(ep)
}

/// Deterministic incompressible byte generator using BLAKE3 XOF.
pub fn write_incompressible_file(path: &Path, size: usize, seed: u64) -> [u8; 32] {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).unwrap();
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(&seed.to_le_bytes());
    let mut xof = hasher.finalize_xof();

    let mut file_hasher = blake3::Hasher::new();
    let mut f = File::create(path).unwrap();
    let mut remaining = size;
    let mut buf = vec![0u8; 256 * 1024];
    while remaining > 0 {
        let n = remaining.min(buf.len());
        xof.fill(&mut buf[..n]);
        file_hasher.update(&buf[..n]);
        f.write_all(&buf[..n]).unwrap();
        remaining -= n;
    }
    f.sync_all().unwrap();
    *file_hasher.finalize().as_bytes()
}

pub fn hash_file_blake3(path: &Path) -> [u8; 32] {
    let mut f = File::open(path).unwrap();
    let mut hasher = blake3::Hasher::new();
    std::io::copy(&mut f, &mut hasher).unwrap();
    *hasher.finalize().as_bytes()
}

#[derive(Default)]
pub struct SimEventSink {
    pub progress: Mutex<Vec<ProgressEvent>>,
    pub done: Mutex<Vec<TransferDoneEvent>>,
    pub errors: Mutex<Vec<TransferErrorEvent>>,
    pub ready: Mutex<Vec<FileReadyEvent>>,
    pub notify: Notify,
}

impl EventSink for SimEventSink {
    fn emit_progress(&self, payload: ProgressEvent) {
        self.progress.lock().unwrap().push(payload);
        self.notify.notify_waiters();
    }
    fn emit_send_prep(&self, _payload: SendPrepEvent) {}
    fn emit_file_ready(&self, payload: FileReadyEvent) {
        self.ready.lock().unwrap().push(payload);
        self.notify.notify_waiters();
    }
    fn emit_done(&self, payload: TransferDoneEvent) {
        self.done.lock().unwrap().push(payload);
        self.notify.notify_waiters();
    }
    fn emit_error(&self, payload: TransferErrorEvent) {
        self.errors.lock().unwrap().push(payload);
        self.notify.notify_waiters();
    }
}

impl SimEventSink {
    pub fn latest_done(&self, transfer_id: &str) -> Option<TransferDoneEvent> {
        self.done
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|e| e.transfer_id == transfer_id)
            .cloned()
    }
    pub fn latest_error(&self, transfer_id: &str) -> Option<TransferErrorEvent> {
        self.errors
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|e| e.transfer_id == transfer_id)
            .cloned()
    }
    pub fn distinct_modes(&self, transfer_id: &str) -> Vec<String> {
        let mut out = Vec::new();
        for e in self.progress.lock().unwrap().iter() {
            if e.transfer_id == transfer_id && out.last() != Some(&e.connection_mode) {
                out.push(e.connection_mode.clone());
            }
        }
        out
    }
}

/// RAII Win32 1ms timer period + process CPU/RAM snapshot helper.
pub struct HighResTimerGuard;
impl HighResTimerGuard {
    pub fn enter() -> Self {
        #[cfg(target_os = "windows")]
        unsafe {
            timeBeginPeriod(1);
        }
        Self
    }
}
impl Drop for HighResTimerGuard {
    fn drop(&mut self) {
        #[cfg(target_os = "windows")]
        unsafe {
            timeEndPeriod(1);
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub struct ProcSample {
    pub cpu_secs: f64,
    pub rss_mib: f64,
    pub peak_rss_mib: f64,
}

#[cfg(target_os = "windows")]
pub fn sample_process() -> ProcSample {
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }
    #[repr(C)]
    #[derive(Default)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    unsafe {
        let h = GetCurrentProcess();
        let (mut c, mut e, mut k, mut u) = (
            FileTime::default(),
            FileTime::default(),
            FileTime::default(),
            FileTime::default(),
        );
        let _ = GetProcessTimes(
            h,
            (&mut c as *mut FileTime).cast(),
            (&mut e as *mut FileTime).cast(),
            (&mut k as *mut FileTime).cast(),
            (&mut u as *mut FileTime).cast(),
        );
        let k100 = ((k.high as u64) << 32) | (k.low as u64);
        let u100 = ((u.high as u64) << 32) | (u.low as u64);
        let cpu_secs = (k100 + u100) as f64 / 10_000_000.0;

        let mut pmc = ProcessMemoryCounters {
            cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
            ..Default::default()
        };
        let _ = K32GetProcessMemoryInfo(
            h,
            (&mut pmc as *mut ProcessMemoryCounters).cast(),
            pmc.cb,
        );
        ProcSample {
            cpu_secs,
            rss_mib: pmc.working_set_size as f64 / (1024.0 * 1024.0),
            peak_rss_mib: pmc.peak_working_set_size as f64 / (1024.0 * 1024.0),
        }
    }
}

#[cfg(not(target_os = "windows"))]
pub fn sample_process() -> ProcSample {
    ProcSample {
        cpu_secs: 0.0,
        rss_mib: 0.0,
        peak_rss_mib: 0.0,
    }
}

#[cfg(target_os = "windows")]
#[link(name = "winmm")]
extern "system" {
    fn timeBeginPeriod(u_period: u32) -> u32;
    fn timeEndPeriod(u_period: u32) -> u32;
}

#[cfg(target_os = "windows")]
#[link(name = "kernel32")]
extern "system" {
    fn GetCurrentProcess() -> isize;
    fn GetProcessTimes(
        h_process: isize,
        creation_time: *mut std::ffi::c_void,
        exit_time: *mut std::ffi::c_void,
        kernel_time: *mut std::ffi::c_void,
        user_time: *mut std::ffi::c_void,
    ) -> i32;
    fn K32GetProcessMemoryInfo(
        process: isize,
        ppsmem_counters: *mut std::ffi::c_void,
        cb: u32,
    ) -> i32;
}
