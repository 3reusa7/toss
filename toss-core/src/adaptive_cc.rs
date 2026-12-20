use std::{
    any::Any,
    cmp,
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use noq_proto::{
    congestion::{Controller, ControllerFactory, ControllerMetrics, Cubic, CubicConfig},
    RttEstimator,
};

const MAX_SENT_TRACKED: usize = 8192;
const BW_WINDOW_ROUNDS: usize = 10;
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
const PROBE_RTT_DURATION: Duration = Duration::from_millis(200);
const MAX_WAN_CWND: u64 = 16 * 1024 * 1024;
const MIN_PROBE_SAMPLE_INTERVAL: Duration = Duration::from_millis(12);
const HIGH_BW_QUANTUM: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Regime {
    Lan,
    Wan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WanPhase {
    Startup,
    Drain,
    Cruise,
    ProbeUp,
    ProbeRtt,
}

#[derive(Debug, Clone)]
struct SentPacketRecord {
    pn: u64,
    sent_at: Instant,
    prior_delivered: u64,
    prior_delivered_time: Option<Instant>,
    prior_first_sent_time: Option<Instant>,
}

#[derive(Debug, Clone)]
struct WanRecoverySnapshot {
    cwnd: u64,
    phase: WanPhase,
    rate_cap_bps: Option<u64>,
    max_bw_floor_bps: u64,
}

/// Constructs per-path [`AdaptiveController`] instances for Toss QUIC connections.
#[derive(Debug, Clone, Default)]
pub struct AdaptiveControllerFactory {
    pub prefer_lan: bool,
}

impl AdaptiveControllerFactory {
    pub fn new(prefer_lan: bool) -> Self {
        Self { prefer_lan }
    }
}

impl ControllerFactory for AdaptiveControllerFactory {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(AdaptiveController::new(self.prefer_lan, now, current_mtu))
    }
}

/// Per-path hybrid congestion controller:
/// - **LAN regime** (`min_rtt < 12ms` and loss < 0.5%): delegates to unpaced CUBIC for full
///   wire-speed throughput with minimal CPU overhead.
/// - **WAN / Impaired / Relay regime**: BBR-inspired delivery-rate estimator with explicit
///   queue-inflation loss discrimination so random/wireless packet loss on high-BDP or CGNAT links
///   does not collapse the congestion window while real queue overflow backs off smoothly.
#[derive(Debug, Clone)]
pub struct AdaptiveController {
    prefer_lan: bool,
    regime: Regime,
    current_mtu: u64,
    cubic: Cubic,

    // Delivery rate & flight accounting (O(log N) lookup via monotonic PN tracking).
    sent_packets: VecDeque<SentPacketRecord>,
    last_sent_pn: Option<u64>,
    sent_sorted: bool,
    in_flight: u64,
    delivered_bytes: u64,
    delivered_time: Option<Instant>,
    first_sent_time: Option<Instant>,

    // RTT & queuing delay tracking
    min_rtt: Duration,
    min_rtt_stamp: Instant,
    latest_rtt: Duration,
    smoothed_rtt: Duration,
    rtt_samples: u32,

    // Bandwidth estimation across rounds
    round_count: u64,
    next_round_delivered: u64,
    bw_rounds: VecDeque<(u64, u64)>,
    max_bw_bps: u64,
    rate_cap_bps: Option<u64>,

    // Loss rate & discrimination state
    round_acked_bytes: u64,
    round_lost_bytes: u64,
    smoothed_loss: f64,
    loss_events_in_round: u32,

    // WAN state machine
    phase: WanPhase,
    cwnd: u64,
    init_cwnd: u64,
    startup_bw_anchor: u64,
    startup_plateau_rounds: u32,
    cruise_rounds: u32,
    probe_rtt_done_at: Option<Instant>,
    recovery_until: Option<Instant>,
    prior_snapshot: Option<WanRecoverySnapshot>,
}

impl AdaptiveController {
    pub fn new(prefer_lan: bool, now: Instant, current_mtu: u16) -> Self {
        let mtu = (current_mtu as u64).max(1200);
        let init_cwnd = if prefer_lan {
            (32 * mtu).max(38_400)
        } else {
            (10 * mtu).max(12_000)
        };

        let mut cubic_cfg = CubicConfig::default();
        cubic_cfg.initial_window(32 * 1024);
        let cubic = Cubic::new(Arc::new(cubic_cfg), now, current_mtu);

        Self {
            prefer_lan,
            regime: if prefer_lan { Regime::Lan } else { Regime::Wan },
            current_mtu: mtu,
            cubic,
            sent_packets: VecDeque::with_capacity(256),
            last_sent_pn: None,
            sent_sorted: true,
            in_flight: 0,
            delivered_bytes: 0,
            delivered_time: None,
            first_sent_time: None,
            min_rtt: Duration::from_secs(60),
            min_rtt_stamp: now,
            latest_rtt: Duration::from_millis(100),
            smoothed_rtt: Duration::from_millis(100),
            rtt_samples: 0,
            round_count: 0,
            next_round_delivered: init_cwnd,
            bw_rounds: VecDeque::with_capacity(BW_WINDOW_ROUNDS + 2),
            max_bw_bps: 0,
            rate_cap_bps: None,
            round_acked_bytes: 0,
            round_lost_bytes: 0,
            smoothed_loss: 0.0,
            loss_events_in_round: 0,
            phase: WanPhase::Startup,
            cwnd: init_cwnd,
            init_cwnd,
            startup_bw_anchor: 0,
            startup_plateau_rounds: 0,
            cruise_rounds: 0,
            probe_rtt_done_at: None,
            recovery_until: None,
            prior_snapshot: None,
        }
    }

    fn find_sent_idx(&self, pn: u64, sent: Option<Instant>) -> Option<usize> {
        if self.sent_packets.is_empty() {
            return None;
        }
        if self.sent_sorted {
            let idx = self.sent_packets.binary_search_by_key(&pn, |r| r.pn).ok()?;
            if let Some(ts) = sent {
                if self.sent_packets[idx].sent_at == ts {
                    return Some(idx);
                }
                if let Some(prev) = idx.checked_sub(1) {
                    if self.sent_packets[prev].pn == pn && self.sent_packets[prev].sent_at == ts {
                        return Some(prev);
                    }
                }
                if let Some(next) = self.sent_packets.get(idx + 1) {
                    if next.pn == pn && next.sent_at == ts {
                        return Some(idx + 1);
                    }
                }
            }
            return Some(idx);
        }
        if let Some(ts) = sent {
            self.sent_packets
                .iter()
                .position(|r| r.pn == pn && r.sent_at == ts)
                .or_else(|| self.sent_packets.iter().position(|r| r.pn == pn))
        } else {
            self.sent_packets.iter().position(|r| r.pn == pn)
        }
    }

    fn min_cwnd(&self) -> u64 {
        4 * self.current_mtu
    }

    fn estimated_bdp_bytes(&self) -> u64 {
        if self.max_bw_bps == 0 {
            return self.cwnd;
        }
        // Floor RTT at 5ms so sub-millisecond loopback/jitter samples do not collapse BDP.
        let rtt = self
            .min_rtt
            .min(self.smoothed_rtt)
            .max(Duration::from_millis(5));
        ((self.max_bw_bps as u128 * rtt.as_nanos()) / 1_000_000_000) as u64
    }

    fn effective_bw_bps(&self) -> u64 {
        match self.rate_cap_bps {
            Some(cap) if self.max_bw_bps > 0 => self.max_bw_bps.min(cap),
            _ => self.max_bw_bps,
        }
    }

    fn queuing_delay(&self) -> Duration {
        self.latest_rtt.saturating_sub(self.min_rtt)
    }

    fn is_queue_inflated(&self) -> bool {
        if self.rtt_samples < 4 {
            return false;
        }
        // Only treat RTT spikes exceeding jitter headroom (max(min_rtt/3, 35ms)) as queue build-up.
        let threshold = cmp::max(self.min_rtt / 3, Duration::from_millis(35));
        self.queuing_delay() > threshold
    }

    fn update_bw_filter(&mut self, sample_bps: u64) {
        if sample_bps == 0 {
            return;
        }
        if let Some((round, best)) = self.bw_rounds.back_mut() {
            if *round == self.round_count {
                if sample_bps > *best {
                    *best = sample_bps;
                }
            } else {
                self.bw_rounds.push_back((self.round_count, sample_bps));
            }
        } else {
            self.bw_rounds.push_back((self.round_count, sample_bps));
        }
        while self.bw_rounds.len() > BW_WINDOW_ROUNDS {
            self.bw_rounds.pop_front();
        }
        self.max_bw_bps = self
            .bw_rounds
            .iter()
            .map(|&(_, bw)| bw)
            .max()
            .unwrap_or(sample_bps);
    }

    fn update_regime(&mut self) {
        if self.rtt_samples < 3 {
            return;
        }
        match self.regime {
            Regime::Lan => {
                let should_switch = if self.prefer_lan {
                    // Require sustained WAN-like RTT or notable loss before leaving LAN mode so
                    // transient handshake/CPU jitter on loopback or Wi-Fi does not flip to WAN.
                    self.rtt_samples >= 12
                        && ((self.min_rtt >= Duration::from_millis(20)
                            && self.smoothed_rtt >= Duration::from_millis(20))
                            || self.smoothed_loss >= 0.02)
                } else {
                    self.min_rtt >= Duration::from_millis(15) || self.smoothed_loss >= 0.005
                };
                if should_switch {
                    self.regime = Regime::Wan;
                    // Seed WAN bandwidth estimate from the CUBIC window / RTT so transition is smooth.
                    let cubic_w = self.cubic.window();
                    let rtt_secs = self.smoothed_rtt.as_secs_f64().max(0.001);
                    let est = (cubic_w as f64 / rtt_secs) as u64;
                    self.update_bw_filter(est.max(64 * 1024));
                    self.cwnd = cubic_w.clamp(self.min_cwnd(), MAX_WAN_CWND);
                    self.phase = WanPhase::Cruise;
                    self.cruise_rounds = 0;
                }
            }
            Regime::Wan => {
                if self.min_rtt < Duration::from_millis(10)
                    && self.smoothed_loss < 0.002
                    && self.rtt_samples >= 8
                {
                    self.regime = Regime::Lan;
                }
            }
        }
    }

    fn pacing_gain(&self) -> f64 {
        if self.regime == Regime::Lan {
            return 1.0;
        }
        let loss_comp = if !self.is_queue_inflated() {
            // Add modest headroom equal to random loss (capped at 10%) so payload rate stays full.
            1.0 + self.smoothed_loss.clamp(0.0, 0.10)
        } else {
            1.0
        };
        match self.phase {
            WanPhase::Startup => 1.5,
            WanPhase::Drain => 0.75,
            WanPhase::Cruise => 1.0 * loss_comp,
            WanPhase::ProbeUp => 1.25 * loss_comp,
            WanPhase::ProbeRtt => 1.0,
        }
    }

    fn target_wan_cwnd(&self) -> u64 {
        let bdp = self.estimated_bdp_bytes();
        let gain = match self.phase {
            WanPhase::Startup => 2.0,
            WanPhase::Drain => 1.75,
            WanPhase::Cruise => 2.0,
            WanPhase::ProbeUp => 2.5,
            WanPhase::ProbeRtt => 0.6,
        };
        let target = ((bdp as f64) * gain) as u64;
        // Include extra loss headroom floor when random loss exists so SACK recovery stays pipe-full.
        let loss_floor = if !self.is_queue_inflated() && bdp > 0 {
            (bdp as f64 * (1.75 + self.smoothed_loss.min(0.15))) as u64
        } else {
            0
        };
        let floor = if self.phase == WanPhase::ProbeRtt {
            self.min_cwnd()
        } else {
            // Keep a healthy baseline floor outside ProbeRtt so low-RTT links cannot collapse
            // to 4 * MTU (5808 B) and self-limit against the 20ms ACK delay timer.
            let safe_floor = (32 * 1024).max(8 * self.current_mtu);
            safe_floor.max(loss_floor)
        };
        target.max(floor).clamp(self.min_cwnd(), MAX_WAN_CWND)
    }

    fn advance_wan_round(&mut self, now: Instant, in_flight: u64) {
        if self.round_acked_bytes > 0 || self.round_lost_bytes > 0 {
            let total = (self.round_acked_bytes + self.round_lost_bytes) as f64;
            let sample_loss = (self.round_lost_bytes as f64) / total;
            self.smoothed_loss = if self.round_count <= 1 {
                sample_loss
            } else {
                self.smoothed_loss * 0.7 + sample_loss * 0.3
            };
        }
        self.round_acked_bytes = 0;
        self.round_lost_bytes = 0;
        self.loss_events_in_round = 0;

        // Release stale conservative rate cap during ProbeUp so we can reclaim capacity.
        if self.phase == WanPhase::ProbeUp {
            self.rate_cap_bps = None;
        }

        match self.phase {
            WanPhase::Startup => {
                if self.max_bw_bps > 0 {
                    if self.startup_bw_anchor == 0
                        || (self.max_bw_bps as f64) >= (self.startup_bw_anchor as f64) * 1.20
                    {
                        self.startup_bw_anchor = self.max_bw_bps;
                        self.startup_plateau_rounds = 0;
                    } else {
                        self.startup_plateau_rounds += 1;
                        if self.startup_plateau_rounds >= 3 {
                            self.phase = WanPhase::Drain;
                        }
                    }
                }
            }
            WanPhase::Drain => {
                if in_flight <= self.estimated_bdp_bytes().saturating_add(4 * self.current_mtu)
                    || now.saturating_duration_since(self.min_rtt_stamp) < Duration::from_secs(1)
                {
                    self.phase = WanPhase::Cruise;
                    self.cruise_rounds = 0;
                }
            }
            WanPhase::Cruise => {
                self.cruise_rounds += 1;
                // Periodically probe upward for extra capacity.
                if self.cruise_rounds >= 5 {
                    self.phase = WanPhase::ProbeUp;
                    self.cruise_rounds = 0;
                }
            }
            WanPhase::ProbeUp => {
                self.phase = WanPhase::Cruise;
                self.cruise_rounds = 0;
            }
            WanPhase::ProbeRtt => {
                if self.probe_rtt_done_at.is_some_and(|done| now >= done) {
                    self.probe_rtt_done_at = None;
                    self.min_rtt_stamp = now;
                    self.phase = WanPhase::Cruise;
                    self.cruise_rounds = 0;
                }
            }
        }

        // Trigger a brief ProbeRtt if min_rtt hasn't refreshed in MIN_RTT_WINDOW.
        if self.phase != WanPhase::ProbeRtt
            && self.phase != WanPhase::Startup
            && now.saturating_duration_since(self.min_rtt_stamp) > MIN_RTT_WINDOW
        {
            self.phase = WanPhase::ProbeRtt;
            self.probe_rtt_done_at = Some(now + PROBE_RTT_DURATION);
        }

        if self.max_bw_bps > 0 && self.phase != WanPhase::Startup {
            self.cwnd = self.target_wan_cwnd();
        }
    }
}

impl Controller for AdaptiveController {
    fn on_sent(&mut self, now: Instant, bytes: u64, largest_pn: u64) {
        self.cubic.on_sent(now, bytes, largest_pn);
    }

    fn on_packet_sent(&mut self, now: Instant, bytes: u16, pn: u64) {
        self.cubic.on_packet_sent(now, bytes, pn);
        if self.in_flight == 0 {
            self.first_sent_time = Some(now);
            self.delivered_time = Some(now);
        }
        let b = bytes as u64;
        self.in_flight = self.in_flight.saturating_add(b);
        if self.sent_packets.is_empty() {
            self.sent_sorted = true;
            self.last_sent_pn = None;
        }
        if self.sent_packets.len() >= MAX_SENT_TRACKED {
            self.sent_packets.pop_front();
        }
        if self.last_sent_pn.is_some_and(|prev| pn < prev) {
            self.sent_sorted = false;
        }
        self.last_sent_pn = Some(pn);
        self.sent_packets.push_back(SentPacketRecord {
            pn,
            sent_at: now,
            prior_delivered: self.delivered_bytes,
            prior_delivered_time: self.delivered_time,
            prior_first_sent_time: self.first_sent_time,
        });
    }

    fn on_cwnd_limited(&mut self) {
        self.cubic.on_cwnd_limited();
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        pn: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        self.cubic.on_ack(now, sent, bytes, pn, app_limited, rtt);

        let rtt_sample = now
            .saturating_duration_since(sent)
            .max(Duration::from_micros(200));
        self.latest_rtt = rtt_sample;
        self.smoothed_rtt = rtt.get().max(Duration::from_micros(200));
        self.rtt_samples = self.rtt_samples.saturating_add(1);

        if rtt_sample <= self.min_rtt
            || now.saturating_duration_since(self.min_rtt_stamp) > MIN_RTT_WINDOW
        {
            self.min_rtt = rtt_sample;
            self.min_rtt_stamp = now;
        }

        self.delivered_bytes = self.delivered_bytes.saturating_add(bytes);
        self.round_acked_bytes = self.round_acked_bytes.saturating_add(bytes);
        self.in_flight = self.in_flight.saturating_sub(bytes);

        if let Some(idx) = self.find_sent_idx(pn, Some(sent)) {
            if let Some(rec) = self.sent_packets.remove(idx) {
                let delivered_delta = self.delivered_bytes.saturating_sub(rec.prior_delivered);
                let send_elapsed = rec
                    .sent_at
                    .saturating_duration_since(rec.prior_first_sent_time.unwrap_or(rec.sent_at));
                let ack_elapsed = now
                    .saturating_duration_since(rec.prior_delivered_time.unwrap_or(rec.sent_at));
                let interval = send_elapsed.max(ack_elapsed);

                if interval >= MIN_PROBE_SAMPLE_INTERVAL
                    && delivered_delta >= (2 * self.current_mtu)
                {
                    let sample_bps =
                        ((delivered_delta as u128 * 1_000_000_000) / interval.as_nanos()) as u64;
                    if !app_limited || sample_bps > self.max_bw_bps {
                        self.update_bw_filter(sample_bps);
                    }
                }
            }
            // Prune very old unacked records ahead of idx to keep deque compact.
            while self.sent_packets.len() > 2048
                && self
                    .sent_packets
                    .front()
                    .is_some_and(|f| f.pn + 1024 < pn)
            {
                self.sent_packets.pop_front();
            }
            if self.sent_packets.is_empty() {
                self.sent_sorted = true;
                self.last_sent_pn = None;
            }
        }

        self.first_sent_time = Some(sent);
        self.delivered_time = Some(now);

        if self.regime == Regime::Wan {
            if self.phase == WanPhase::Startup {
                if self.max_bw_bps == 0 {
                    // Safe initial slow start capped below massive queue blasts until first BW sample.
                    self.cwnd = self.cwnd.saturating_add(bytes).min(256 * 1024);
                } else {
                    let cap = self.target_wan_cwnd().max(self.cwnd);
                    self.cwnd = self.cwnd.saturating_add(bytes).min(cap).min(MAX_WAN_CWND);
                }
            } else if self.max_bw_bps > 0 {
                let target = self.target_wan_cwnd();
                if self.cwnd < target {
                    self.cwnd = self.cwnd.saturating_add(bytes).min(target);
                } else {
                    self.cwnd = target;
                }
            }
        }
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        self.cubic
            .on_end_acks(now, in_flight, app_limited, largest_packet_num_acked);
        self.in_flight = in_flight;
        self.update_regime();

        if self.delivered_bytes >= self.next_round_delivered {
            self.round_count = self.round_count.saturating_add(1);
            let step = self.cwnd.max(8 * self.current_mtu);
            self.next_round_delivered = self.delivered_bytes.saturating_add(step);
            if self.regime == Regime::Wan {
                self.advance_wan_round(now, in_flight);
            } else {
                // Keep loss filter fresh in LAN mode too so transitions detect sudden loss spikes.
                if self.round_acked_bytes > 0 || self.round_lost_bytes > 0 {
                    let total = (self.round_acked_bytes + self.round_lost_bytes) as f64;
                    let sample_loss = (self.round_lost_bytes as f64) / total;
                    self.smoothed_loss = self.smoothed_loss * 0.7 + sample_loss * 0.3;
                }
                self.round_acked_bytes = 0;
                self.round_lost_bytes = 0;
            }
        }
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        is_ecn: bool,
        lost_bytes: u64,
        largest_lost_pn: u64,
    ) {
        self.cubic.on_congestion_event(
            now,
            sent,
            is_persistent_congestion,
            is_ecn,
            lost_bytes,
            largest_lost_pn,
        );

        if self.regime == Regime::Lan {
            return;
        }

        // Only react once per RTT recovery episode unless persistent congestion strikes.
        if !is_persistent_congestion && self.recovery_until.is_some_and(|until| sent <= until) {
            return;
        }

        self.prior_snapshot = Some(WanRecoverySnapshot {
            cwnd: self.cwnd,
            phase: self.phase,
            rate_cap_bps: self.rate_cap_bps,
            max_bw_floor_bps: self.max_bw_bps,
        });

        self.loss_events_in_round = self.loss_events_in_round.saturating_add(1);
        let queue_inflated = self.is_queue_inflated();

        if is_persistent_congestion {
            let bdp = self.estimated_bdp_bytes();
            self.cwnd = (bdp / 2).max(self.min_cwnd());
            self.max_bw_bps = (self.max_bw_bps * 7) / 10;
            if let Some((_, best)) = self.bw_rounds.back_mut() {
                *best = (*best * 7) / 10;
            }
            self.rate_cap_bps = (self.max_bw_bps > 0).then_some(self.max_bw_bps);
            self.phase = WanPhase::Cruise;
            self.recovery_until = Some(now);
            return;
        }

        if is_ecn || queue_inflated {
            // Genuine buffer saturation: step back cleanly by 15% and drain the queue.
            self.cwnd = ((self.cwnd * 85) / 100).max(self.min_cwnd());
            if self.max_bw_bps > 0 {
                let capped = ((self.max_bw_bps * 85) / 100).max(16 * 1024);
                self.rate_cap_bps = Some(match self.rate_cap_bps {
                    Some(prev) => prev.min(capped),
                    None => capped,
                });
            }
            if self.phase == WanPhase::Startup {
                self.phase = WanPhase::Drain;
            } else if self.phase == WanPhase::ProbeUp {
                self.phase = WanPhase::Cruise;
            }
            self.recovery_until = Some(now);
        } else {
            // Random/wireless loss on an uninflated queue: do NOT collapse cwnd or max_bw!
            // Apply only a gentle 5% safety damper if heavy loss (>15% or repeated burst losses).
            if self.smoothed_loss > 0.15 || self.loss_events_in_round > 3 {
                let floor = (2 * self.estimated_bdp_bytes()).max(8 * self.current_mtu);
                self.cwnd = ((self.cwnd * 95) / 100).max(floor.min(self.cwnd));
            }
            self.recovery_until = Some(now);
        }
    }

    fn on_packet_lost(&mut self, lost_bytes: u16, pn: u64, now: Instant) {
        self.cubic.on_packet_lost(lost_bytes, pn, now);
        let b = lost_bytes as u64;
        self.in_flight = self.in_flight.saturating_sub(b);
        self.round_lost_bytes = self.round_lost_bytes.saturating_add(b);
        if let Some(idx) = self.find_sent_idx(pn, None) {
            self.sent_packets.remove(idx);
            if self.sent_packets.is_empty() {
                self.sent_sorted = true;
                self.last_sent_pn = None;
            }
        }
    }

    fn on_spurious_congestion_event(&mut self) {
        self.cubic.on_spurious_congestion_event();
        if self.regime == Regime::Wan {
            if let Some(snap) = self.prior_snapshot.take() {
                self.cwnd = self.cwnd.max(snap.cwnd);
                self.phase = snap.phase;
                self.rate_cap_bps = snap.rate_cap_bps;
                if snap.max_bw_floor_bps > self.max_bw_bps {
                    self.max_bw_bps = snap.max_bw_floor_bps;
                }
            }
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.cubic.on_mtu_update(new_mtu);
        self.current_mtu = (new_mtu as u64).max(1200);
        if self.cwnd < self.min_cwnd() {
            self.cwnd = self.min_cwnd();
        }
    }

    fn on_ack_frequency_update(
        &mut self,
        ack_eliciting_threshold: u64,
        requested_max_ack_delay: Duration,
    ) {
        self.cubic
            .on_ack_frequency_update(ack_eliciting_threshold, requested_max_ack_delay);
    }

    fn window(&self) -> u64 {
        match self.regime {
            Regime::Lan => self.cubic.window(),
            Regime::Wan => self.cwnd.max(self.min_cwnd()),
        }
    }

    fn metrics(&self) -> ControllerMetrics {
        if self.regime == Regime::Lan {
            let mut m = self.cubic.metrics();
            // Explicitly unpaced in LAN mode so 1 Gbps+ stays wire-rate without timer jitter.
            m.pacing_rate = None;
            return m;
        }
        let mut m = ControllerMetrics::default();
        m.congestion_window = self.window();
        let bw = self.effective_bw_bps();
        if bw > 0 {
            let paced = ((bw as f64) * self.pacing_gain()) as u64;
            let paced_clamped = paced.max(32 * 1024);
            m.pacing_rate = Some(paced_clamped);
            m.bandwidth_estimate = Some(bw.saturating_mul(8));
            let quantum = cmp::min(
                HIGH_BW_QUANTUM,
                cmp::max(2 * self.current_mtu, paced_clamped / 1000),
            );
            m.send_quantum = Some(quantum);
        } else {
            m.pacing_rate = None;
        }
        m
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.init_cwnd
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lan_mode_uses_unpaced_cubic() {
        let t0 = Instant::now();
        let ctrl = AdaptiveController::new(true, t0, 1452);
        assert_eq!(ctrl.regime, Regime::Lan);
        assert!(ctrl.metrics().pacing_rate.is_none());
        assert!(ctrl.window() >= 32 * 1024);
    }

    #[test]
    fn random_loss_without_queue_inflation_preserves_window() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(false, t0, 1200);
        ctrl.min_rtt = Duration::from_millis(200);
        ctrl.latest_rtt = Duration::from_millis(205);
        ctrl.smoothed_rtt = Duration::from_millis(202);
        ctrl.rtt_samples = 20;
        ctrl.phase = WanPhase::Cruise;
        ctrl.update_bw_filter(625_000);
        ctrl.cwnd = 250_000;
        ctrl.smoothed_loss = 0.03;

        ctrl.on_congestion_event(
            t0 + Duration::from_secs(1),
            t0 + Duration::from_millis(800),
            false,
            false,
            2400,
            100,
        );

        assert!(
            ctrl.window() >= 240_000,
            "random loss collapsed cwnd unexpectedly: {}",
            ctrl.window()
        );
        assert!(ctrl.rate_cap_bps.is_none());
    }

    #[test]
    fn queue_inflated_loss_backs_off_cleanly() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(false, t0, 1200);
        ctrl.min_rtt = Duration::from_millis(120);
        ctrl.latest_rtt = Duration::from_millis(240);
        ctrl.smoothed_rtt = Duration::from_millis(200);
        ctrl.rtt_samples = 20;
        ctrl.phase = WanPhase::ProbeUp;
        ctrl.update_bw_filter(1_000_000);
        ctrl.cwnd = 200_000;

        ctrl.on_congestion_event(
            t0 + Duration::from_secs(1),
            t0 + Duration::from_millis(800),
            false,
            false,
            2400,
            100,
        );

        assert!(ctrl.window() < 200_000);
        assert!(ctrl.rate_cap_bps.is_some());
        assert_eq!(ctrl.phase, WanPhase::Cruise);

        ctrl.on_spurious_congestion_event();
        assert!(ctrl.window() >= 200_000);
        assert!(ctrl.rate_cap_bps.is_none());
    }

    #[test]
    fn persistent_congestion_halves_to_safe_bdp_floor() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(false, t0, 1200);
        ctrl.min_rtt = Duration::from_millis(200);
        ctrl.smoothed_rtt = Duration::from_millis(200);
        ctrl.rtt_samples = 20;
        ctrl.update_bw_filter(1_000_000);
        ctrl.cwnd = 400_000;

        ctrl.on_congestion_event(
            t0 + Duration::from_secs(2),
            t0 + Duration::from_millis(500),
            true,
            false,
            12_000,
            200,
        );

        assert_eq!(ctrl.phase, WanPhase::Cruise);
        assert!(ctrl.window() <= 110_000);
        assert_eq!(ctrl.max_bw_bps, 700_000);
    }

    #[test]
    fn prefer_lan_ignores_transient_handshake_rtt_spike_and_recovers() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(true, t0, 1452);
        ctrl.min_rtt = Duration::from_millis(19);
        ctrl.latest_rtt = Duration::from_millis(19);
        ctrl.smoothed_rtt = Duration::from_millis(19);
        ctrl.rtt_samples = 4;
        ctrl.update_regime();
        assert_eq!(ctrl.regime, Regime::Lan);

        ctrl.rtt_samples = 16;
        ctrl.smoothed_loss = 0.03;
        ctrl.update_regime();
        assert_eq!(ctrl.regime, Regime::Wan);

        ctrl.min_rtt = Duration::from_millis(1);
        ctrl.smoothed_rtt = Duration::from_millis(2);
        ctrl.smoothed_loss = 0.0;
        ctrl.rtt_samples = 24;
        ctrl.update_regime();
        assert_eq!(ctrl.regime, Regime::Lan);
    }

    #[test]
    fn wan_low_rtt_does_not_collapse_cwnd_to_four_mtu() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(false, t0, 1452);
        ctrl.min_rtt = Duration::from_millis(1);
        ctrl.latest_rtt = Duration::from_millis(1);
        ctrl.smoothed_rtt = Duration::from_millis(1);
        ctrl.rtt_samples = 20;
        ctrl.phase = WanPhase::Cruise;
        ctrl.update_bw_filter(272_500);
        let target = ctrl.target_wan_cwnd();
        assert!(
            target >= 32 * 1024,
            "expected safe WAN cwnd floor >= 32 KiB, got {target}"
        );
    }

    #[test]
    fn sent_packets_binary_search_handles_sorted_and_unsorted() {
        let t0 = Instant::now();
        let mut ctrl = AdaptiveController::new(true, t0, 1452);
        for pn in [1u64, 3, 5, 7] {
            ctrl.on_packet_sent(t0 + Duration::from_millis(pn), 1200, pn);
        }
        assert!(ctrl.sent_sorted);
        assert_eq!(ctrl.find_sent_idx(5, Some(t0 + Duration::from_millis(5))), Some(2));
        assert_eq!(ctrl.find_sent_idx(4, None), None);

        ctrl.on_packet_sent(t0 + Duration::from_millis(2), 1200, 2);
        assert!(!ctrl.sent_sorted);
        assert_eq!(ctrl.find_sent_idx(2, Some(t0 + Duration::from_millis(2))), Some(4));
    }
}
