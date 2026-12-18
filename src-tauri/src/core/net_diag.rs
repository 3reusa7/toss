use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::StreamExt;
use iroh::{
    endpoint::{Connection, Path, PathEvent, VarInt},
    Endpoint, TransportAddr,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core::{
    net_tune::ConnectionMode,
    TossEngine,
};

const SAMPLE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_PATH_HISTORY: usize = 20;
const MIN_RECV_WIN: u64 = 4 * 1024 * 1024;
const MIN_LOCAL_RECV_WIN: u64 = 64 * 1024 * 1024;
const MAX_RECV_WIN: u64 = 128 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PathChangeRecord {
    pub timestamp_ms: u64,
    pub from_mode: String,
    pub to_mode: String,
    pub reason: String,
    pub rtt_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetDiagnosticsSnapshot {
    pub transfer_id: String,
    pub connection_mode: String,
    pub ip_version: String,
    pub speed_bps: f64,
    pub rtt_ms: Option<u64>,
    pub min_rtt_ms: Option<u64>,
    pub jitter_ms: Option<u64>,
    pub loss_pct: Option<f64>,
    pub retransmitted_bytes: u64,
    pub cwnd_bytes: Option<u64>,
    pub bw_estimate_bps: Option<u64>,
    pub current_mtu: Option<u16>,
    pub bottleneck: String,
    pub relay_rate_limited: bool,
    pub active_streams: usize,
    pub path_changes: Vec<PathChangeRecord>,
    pub updated_at_ms: u64,
}

/// Lock-free shared link hints updated by [`PathMonitor`] and read by transfer scheduling
/// and hot sender/receiver loops without acquiring QUIC path locks per chunk.
#[derive(Debug)]
pub struct AdaptiveLinkHints {
    mode_code: AtomicU8,
    pub rtt_ms: AtomicU64,
    /// Loss percentage scaled by 100 (`250` = `2.50%`).
    pub loss_x100: AtomicU64,
    /// Estimated sustainable bandwidth in bits/sec (`0` if not yet measured).
    pub bw_est_bps: AtomicU64,
    /// Latest measured payload speed in bytes/sec.
    pub speed_bps: AtomicU64,
    pub relay_rate_limited: AtomicBool,
    pub active_streams: AtomicUsize,
}

impl Default for AdaptiveLinkHints {
    fn default() -> Self {
        Self::new(ConnectionMode::Direct)
    }
}

impl AdaptiveLinkHints {
    pub fn new(initial: ConnectionMode) -> Self {
        Self {
            mode_code: AtomicU8::new(mode_to_u8(initial)),
            rtt_ms: AtomicU64::new(0),
            loss_x100: AtomicU64::new(0),
            bw_est_bps: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
            relay_rate_limited: AtomicBool::new(false),
            active_streams: AtomicUsize::new(1),
        }
    }

    pub fn mode(&self) -> ConnectionMode {
        u8_to_mode(self.mode_code.load(Ordering::Acquire))
    }

    pub fn set_mode(&self, mode: ConnectionMode) {
        self.mode_code.store(mode_to_u8(mode), Ordering::Release);
    }

    pub fn set_speed_bps(&self, speed_bps: f64) {
        let clamped = if speed_bps.is_finite() && speed_bps > 0.0 {
            speed_bps as u64
        } else {
            0
        };
        self.speed_bps.store(clamped, Ordering::Release);
    }

    pub fn loss_pct(&self) -> f64 {
        self.loss_x100.load(Ordering::Acquire) as f64 / 100.0
    }
}

pub fn mode_to_u8(mode: ConnectionMode) -> u8 {
    match mode {
        ConnectionMode::Local => 0,
        ConnectionMode::Direct => 1,
        ConnectionMode::Relay => 2,
        ConnectionMode::Reconnecting => 3,
    }
}

pub fn u8_to_mode(code: u8) -> ConnectionMode {
    match code {
        0 => ConnectionMode::Local,
        1 => ConnectionMode::Direct,
        2 => ConnectionMode::Relay,
        _ => ConnectionMode::Reconnecting,
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn is_local_sock(sock: SocketAddr) -> bool {
    match sock.ip() {
        std::net::IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        std::net::IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unicast_link_local()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

fn classify_path_mode(path: &Path<'_>) -> (ConnectionMode, &'static str) {
    if path.is_relay() {
        return (ConnectionMode::Relay, "Relay");
    }
    match path.remote_addr() {
        TransportAddr::Ip(sock) => {
            let ip_ver = if sock.is_ipv6() { "IPv6" } else { "IPv4" };
            let mode = if is_local_sock(*sock) {
                ConnectionMode::Local
            } else {
                ConnectionMode::Direct
            };
            (mode, ip_ver)
        }
        TransportAddr::Relay(_) => (ConnectionMode::Relay, "Relay"),
        _ => (ConnectionMode::Direct, "Unknown"),
    }
}

/// Continuously monitors live QUIC path state, traffic deltas, RTT/jitter, loss/retransmissions,
/// and public relay rate-limiting; updates shared [`AdaptiveLinkHints`], tunes connection receive
/// window dynamically to BDP, and emits local-only [`NetDiagnosticsSnapshot`] updates.
pub struct PathMonitor;

impl PathMonitor {
    pub fn spawn(
        engine: Arc<TossEngine>,
        transfer_id: String,
        endpoint: Endpoint,
        connection: Connection,
        hints: Arc<AdaptiveLinkHints>,
        token: CancellationToken,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut path_events = connection.path_events();
            let mut prev_bytes_by_path: HashMap<noq_proto::PathId, u64> = HashMap::new();
            let mut history: VecDeque<PathChangeRecord> = VecDeque::with_capacity(MAX_PATH_HISTORY);

            let baseline_ratelimited = endpoint.metrics().socket.relay_conns_ratelimited.get();
            let mut current_mode = hints.mode();
            let mut prev_sent_pkts = 0u64;
            let mut prev_lost_pkts = 0u64;
            let mut prev_cong_events = 0u64;
            let mut min_rtt_ms: Option<u64> = None;
            let mut prev_rtt_ms: Option<u64> = None;
            let mut jitter_ms_ewma: f64 = 0.0;
            let mut last_recv_win: u64 = MAX_RECV_WIN;
            let mut low_relay_ticks: u32 = 0;

            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    evt = path_events.next() => {
                        match evt {
                            Some(PathEvent::Selected { remote_addr, .. }) => {
                                let new_mode = match remote_addr {
                                    TransportAddr::Ip(sock) if is_local_sock(sock) => ConnectionMode::Local,
                                    TransportAddr::Ip(_) => ConnectionMode::Direct,
                                    TransportAddr::Relay(_) => ConnectionMode::Relay,
                                    _ => ConnectionMode::Direct,
                                };
                                if new_mode != current_mode {
                                    if history.len() >= MAX_PATH_HISTORY {
                                        history.pop_front();
                                    }
                                    history.push_back(PathChangeRecord {
                                        timestamp_ms: now_epoch_ms(),
                                        from_mode: current_mode.as_str().to_string(),
                                        to_mode: new_mode.as_str().to_string(),
                                        reason: "path_selected".to_string(),
                                        rtt_ms: prev_rtt_ms,
                                    });
                                    current_mode = new_mode;
                                    hints.set_mode(new_mode);
                                }
                            }
                            Some(_) => {}
                            None => break,
                        }
                    }
                    _ = ticker.tick() => {
                        let paths = connection.paths();

                        // Identify the actual data-carrying path via byte delta since the last tick,
                        // falling back to path.is_selected() or non-relay active traffic.
                        let mut active_mode = ConnectionMode::Reconnecting;
                        let mut active_ip_ver = "Unknown";
                        let mut active_stats = None;
                        let mut best_score: Option<(u64, u8, u64)> = None;

                        let mut total_retrans_bytes = 0u64;
                        let mut total_sent_pkts = 0u64;
                        let mut total_lost_pkts = 0u64;
                        let mut total_cong_events = 0u64;

                        for p in paths.iter() {
                            let s = p.stats();
                            let total_b = s.udp_tx.bytes.saturating_add(s.udp_rx.bytes);
                            let prev_b = prev_bytes_by_path.insert(p.id(), total_b).unwrap_or(total_b);
                            let delta_b = total_b.saturating_sub(prev_b);

                            total_retrans_bytes = total_retrans_bytes.saturating_add(s.lost_bytes);
                            total_sent_pkts = total_sent_pkts.saturating_add(s.sent_packets);
                            total_lost_pkts = total_lost_pkts.saturating_add(s.lost_packets);
                            total_cong_events = total_cong_events.saturating_add(s.congestion_events);

                            // Score favors actual byte flow first, then Iroh's selected flag, then IP over Relay.
                            let selected_rank: u8 = if p.is_selected() { 2 } else if !p.is_relay() { 1 } else { 0 };
                            let score = (delta_b, selected_rank, total_b);
                            if best_score.is_none_or(|b| score > b) {
                                best_score = Some(score);
                                let (m, ip_v) = classify_path_mode(&p);
                                active_mode = m;
                                active_ip_ver = ip_v;
                                active_stats = Some(s);
                            }
                        }

                        if active_mode != current_mode {
                            if history.len() >= MAX_PATH_HISTORY {
                                history.pop_front();
                            }
                            history.push_back(PathChangeRecord {
                                timestamp_ms: now_epoch_ms(),
                                from_mode: current_mode.as_str().to_string(),
                                to_mode: active_mode.as_str().to_string(),
                                reason: if active_mode == ConnectionMode::Reconnecting {
                                    "no_active_path".to_string()
                                } else {
                                    "traffic_shift".to_string()
                                },
                                rtt_ms: active_stats.map(|s| s.rtt.as_millis() as u64),
                            });
                            current_mode = active_mode;
                        }
                        hints.set_mode(active_mode);

                        let (rtt_ms, cwnd_bytes, bw_est_bps, current_mtu) = if let Some(s) = active_stats {
                            let r = s.rtt.as_millis() as u64;
                            min_rtt_ms = Some(min_rtt_ms.map_or(r, |m| m.min(r)));
                            if let Some(pr) = prev_rtt_ms {
                                let diff = r.abs_diff(pr) as f64;
                                jitter_ms_ewma = if jitter_ms_ewma == 0.0 {
                                    diff
                                } else {
                                    jitter_ms_ewma * 0.75 + diff * 0.25
                                };
                            }
                            prev_rtt_ms = Some(r);
                            hints.rtt_ms.store(r, Ordering::Release);
                            if let Some(bw) = s.bandwidth_estimate {
                                hints.bw_est_bps.store(bw, Ordering::Release);
                            }
                            (
                                Some(r),
                                Some(s.cwnd),
                                s.bandwidth_estimate,
                                Some(s.current_mtu),
                            )
                        } else {
                            (None, None, None, None)
                        };

                        // Dynamically adapt connection receive window to ~4x BDP; keep Local >= 64 MiB
                        // so fast LAN/loopback transfers never hit shrink-debt starvation.
                        if let (Some(bw_bps), Some(r_ms)) = (bw_est_bps, rtt_ms) {
                            if bw_bps > 0 && r_ms > 0 {
                                let bdp = (bw_bps / 8).saturating_mul(r_ms) / 1000;
                                let min_win = if active_mode == ConnectionMode::Local {
                                    MIN_LOCAL_RECV_WIN
                                } else {
                                    MIN_RECV_WIN
                                };
                                let desired = bdp.saturating_mul(4).clamp(min_win, MAX_RECV_WIN);
                                let diff = desired.abs_diff(last_recv_win);
                                if diff.saturating_mul(4) >= last_recv_win {
                                    if let Ok(v) = VarInt::try_from(desired) {
                                        connection.set_receive_window(v);
                                        last_recv_win = desired;
                                    }
                                }
                            }
                        }

                        // Interval packet loss & congestion deltas
                        let d_sent = total_sent_pkts.saturating_sub(prev_sent_pkts);
                        let d_lost = total_lost_pkts.saturating_sub(prev_lost_pkts);
                        let d_cong = total_cong_events.saturating_sub(prev_cong_events);
                        prev_sent_pkts = total_sent_pkts;
                        prev_lost_pkts = total_lost_pkts;
                        prev_cong_events = total_cong_events;

                        let loss_pct = if d_sent >= 5 {
                            let pct = (d_lost as f64 / d_sent as f64) * 100.0;
                            hints.loss_x100.store((pct * 100.0).round() as u64, Ordering::Release);
                            Some(pct)
                        } else if total_sent_pkts >= 10 {
                            let pct = (total_lost_pkts as f64 / total_sent_pkts as f64) * 100.0;
                            Some(pct)
                        } else {
                            None
                        };

                        let speed_bps = hints.speed_bps.load(Ordering::Acquire) as f64;
                        let metric_rl = endpoint.metrics().socket.relay_conns_ratelimited.get()
                            > baseline_ratelimited;

                        if active_mode == ConnectionMode::Relay
                            && speed_bps > 1024.0
                            && speed_bps < 220.0 * 1024.0
                            && d_cong > 0
                        {
                            low_relay_ticks = low_relay_ticks.saturating_add(1);
                        } else if active_mode != ConnectionMode::Relay || speed_bps >= 300.0 * 1024.0 {
                            low_relay_ticks = 0;
                        }
                        let relay_rate_limited = metric_rl || low_relay_ticks >= 4;
                        hints.relay_rate_limited.store(relay_rate_limited, Ordering::Release);

                        let bottleneck = if active_mode == ConnectionMode::Reconnecting {
                            "connecting"
                        } else if relay_rate_limited {
                            "relay_throttled"
                        } else if loss_pct.is_some_and(|l| l >= 2.0) {
                            "packet_loss"
                        } else if rtt_ms.is_some_and(|r| r >= 250) {
                            "high_rtt"
                        } else if d_cong > 0 && active_mode != ConnectionMode::Local {
                            "congestion"
                        } else {
                            "none"
                        };

                        let snap = NetDiagnosticsSnapshot {
                            transfer_id: transfer_id.clone(),
                            connection_mode: active_mode.as_str().to_string(),
                            ip_version: active_ip_ver.to_string(),
                            speed_bps,
                            rtt_ms,
                            min_rtt_ms,
                            jitter_ms: if rtt_ms.is_some() {
                                Some(jitter_ms_ewma.round() as u64)
                            } else {
                                None
                            },
                            loss_pct,
                            retransmitted_bytes: total_retrans_bytes,
                            cwnd_bytes,
                            bw_estimate_bps: bw_est_bps,
                            current_mtu,
                            bottleneck: bottleneck.to_string(),
                            relay_rate_limited,
                            active_streams: hints.active_streams.load(Ordering::Acquire),
                            path_changes: history.iter().cloned().collect(),
                            updated_at_ms: now_epoch_ms(),
                        };

                        engine.record_net_diagnostics(snap);
                    }
                }
            }
        })
    }
}
