//! Deterministic, fixed-stack online concurrency (`in_flight_slots`) tuner.

mod window;

use memento_hash::NodeId;

use self::window::{PeerReport, PeerTracker, TailWindow, smooth_u64, smooth_u128};
use crate::proposal::Slot;

const MAX_LADDER: usize = 8;
const MAX_SAMPLES: usize = 64;
const MAX_BACKOFF: u32 = 32;
const SATURATION_HOLD_WINDOWS: u32 = 6;
const FLOOR_JUMP_STREAK: u8 = 2;
const DISTRESS_BACKOFF_STREAK: u8 = 2;
const DISTRESS_HOLD_WINDOWS: u32 = 2;
const REGIME_SHIFT_STREAK: u8 = 2;
const MIN_SLOTS: u32 = 8;
const MIN_LOW_RATE_SLOTS: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
  Warmup,
  Exploit,
  DrainProbe {
    origin: u32,
    origin_score: u64,
    origin_lag: u64,
  },
  Probe {
    origin: u32,
    origin_score: u64,
    origin_lag: u64,
  },
}

/// Deterministic, single-core, fixed-stack adaptive concurrency tuner over `1..=max_w`.
#[derive(Clone, Debug)]
pub(crate) struct PipelineTuner {
  ladder: [u32; MAX_LADDER],
  ladder_len: usize,
  max_w: u32,
  max_payload_bytes: u32,
  unit_tick: u64,
  current: u32,
  mode: Mode,
  drain_left: u32,
  baseline_score: u64,
  baseline_lag: u64,
  baseline_bpr: u128,
  min_rtt: u64,
  up_backoff: u32,
  down_backoff: u32,
  up_wait: u32,
  down_wait: u32,
  saturation_hold: u32,
  distress_hold: u32,
  last_sat_step: Option<u64>,
  shift_streak: u8,
  floor_streak: u8,
  distress_streak: u8,
  win_start: u64,
  win_slots: u32,
  win_bytes: u64,
  win_distress: bool,
  high_res_streak: u8,
  residences: TailWindow<MAX_SAMPLES>,
  peers: PeerTracker,
}

impl PipelineTuner {
  pub(crate) fn new(max_w: u32, max_payload_bytes: u32, unit_tick: u64, now: u64) -> Self {
    let max_w = max_w.max(1);
    let (ladder, ladder_len) = build_ladder(max_w);
    Self {
      ladder,
      ladder_len,
      max_w,
      max_payload_bytes: max_payload_bytes.max(64),
      unit_tick: unit_tick.max(1),
      current: 1,
      mode: Mode::Warmup,
      drain_left: 0,
      baseline_score: 0,
      baseline_lag: 0,
      baseline_bpr: 0,
      min_rtt: 0,
      up_backoff: 1,
      down_backoff: 1,
      up_wait: 0,
      down_wait: 0,
      saturation_hold: 0,
      distress_hold: 0,
      last_sat_step: None,
      shift_streak: 0,
      floor_streak: 0,
      distress_streak: 0,
      win_start: now,
      win_slots: 0,
      win_bytes: 0,
      win_distress: false,
      high_res_streak: 0,
      residences: TailWindow::new(),
      peers: PeerTracker::new(),
    }
  }

  #[inline]
  pub(crate) const fn current(&self) -> u32 {
    self.current
  }

  pub(crate) fn reset(&mut self, w: u32, now: u64) {
    self.current = w.clamp(1, self.max_w);
    self.mode = Mode::Warmup;
    self.drain_left = 0;
    self.baseline_score = 0;
    self.baseline_lag = 0;
    self.baseline_bpr = 0;
    self.min_rtt = 0;
    self.up_backoff = 1;
    self.down_backoff = 1;
    self.up_wait = 0;
    self.down_wait = 0;
    self.saturation_hold = 0;
    self.distress_hold = 0;
    self.last_sat_step = None;
    self.shift_streak = 0;
    self.floor_streak = 0;
    self.distress_streak = 0;
    self.peers.clear_peers();
    self.reset_window(now);
  }

  #[inline]
  pub(crate) fn note_decided(&mut self, slot: Slot, now: u64) {
    self.peers.note_decided(slot, now);
  }

  pub(crate) fn on_saturated(&mut self, now: u64) -> Option<u32> {
    if self.win_distress || self.distress_streak > 0 || self.distress_hold > 0 {
      return None;
    }
    self.saturation_hold = SATURATION_HOLD_WINDOWS;
    if let Some(prev) = self.last_sat_step
      && now.saturating_sub(prev) < self.unit_tick
    {
      return None;
    }
    let next = next_rung(&self.ladder[..self.ladder_len], self.max_w, self.current);
    if next == self.current {
      return None;
    }
    self.last_sat_step = Some(now);
    self.jump_up(next, now);
    Some(next)
  }

  pub(crate) fn on_distress(&mut self, now: u64) -> Option<u32> {
    self.win_distress = true;
    if let Mode::Probe { origin, .. } = self.mode
      && self.current > origin
    {
      return Some(self.abort_upward_probe(origin, now));
    }
    None
  }

  pub(crate) fn on_peer_commit(
    &mut self,
    peer: NodeId,
    peer_committed: u64,
    local_committed: u64,
    now: u64,
    silence_limit: u64,
  ) -> Option<u32> {
    let upward_probe = match self.mode {
      Mode::Probe {
        origin, origin_lag, ..
      } if self.current > origin => {
        let slack = (origin_lag / 2).max(self.unit_tick);
        Some((origin, origin_lag.saturating_add(slack)))
      }
      _ => None,
    };
    let streak = self.peers.observe(
      PeerReport {
        peer,
        committed: peer_committed,
        local_committed,
        now,
        silence_limit,
      },
      upward_probe.map(|(_, limit)| limit),
    )?;
    if let Some((origin, _)) = upward_probe
      && streak >= 3
    {
      return Some(self.abort_upward_probe(origin, now));
    }
    None
  }

  pub(crate) fn on_slot_committed(
    &mut self,
    weight: u32,
    residence: u64,
    slot_rtt: u64,
    now: u64,
  ) -> Option<u32> {
    if self.ladder_len <= 1 {
      return None;
    }
    if self.drain_left > 0 {
      self.drain_left -= 1;
      if self.drain_left == 0 {
        if let Mode::DrainProbe {
          origin,
          origin_score,
          origin_lag,
        } = self.mode
        {
          self.mode = Mode::Probe {
            origin,
            origin_score,
            origin_lag,
          };
        }
        self.reset_window(now);
      }
      return None;
    }
    let max_win = self.unit_tick.saturating_mul(16).max(16);
    if self.win_slots == 0 && now.saturating_sub(self.win_start) > max_win {
      self.win_start = now;
    }
    self.residences.push(residence);
    self.win_bytes = self.win_bytes.saturating_add(u64::from(weight));
    self.win_slots = self.win_slots.saturating_add(1);

    if let Mode::Probe {
      origin,
      origin_score,
      ..
    } = self.mode
      && self.current > origin
      && self.win_slots >= 4
    {
      let res_limit = origin_score.saturating_mul(3) / 2 + self.unit_tick;
      if residence > res_limit {
        self.high_res_streak = self.high_res_streak.saturating_add(1);
        if self.high_res_streak >= 3 {
          return Some(self.abort_upward_probe(origin, now));
        }
      } else {
        self.high_res_streak = 0;
      }
    }

    let elapsed = now.saturating_sub(self.win_start);
    let min_dur = self.min_window_duration(slot_rtt);
    let ready = (self.win_slots >= MIN_SLOTS && elapsed >= min_dur)
      || (self.win_slots >= MIN_LOW_RATE_SLOTS && elapsed >= max_win);
    if !ready {
      return None;
    }
    self.finish_window(elapsed, slot_rtt, now)
  }

  fn min_window_duration(&self, slot_rtt: u64) -> u64 {
    match self.mode {
      Mode::Probe { .. } => slot_rtt.saturating_mul(4).clamp(
        self.unit_tick.saturating_mul(2),
        self.unit_tick.saturating_mul(8),
      ),
      Mode::Warmup | Mode::Exploit | Mode::DrainProbe { .. } => slot_rtt.saturating_mul(6).clamp(
        self.unit_tick.saturating_mul(4),
        self.unit_tick.saturating_mul(12),
      ),
    }
  }

  fn finish_window(&mut self, elapsed: u64, slot_rtt: u64, now: u64) -> Option<u32> {
    let score = self.residences.p90();
    let peer_lag = self.peers.max_lag_ticks();
    let distress = self.win_distress;
    let raw_rtt = if slot_rtt > 0 { slot_rtt } else { score.max(1) };
    self.min_rtt = update_min_rtt(self.min_rtt, raw_rtt, distress);
    let (bpr, needed) = demand_bpr_and_needed(
      self.win_bytes,
      self.min_rtt,
      elapsed,
      self.max_payload_bytes,
      self.max_w,
    );
    let w_floor = ceil_rung(&self.ladder[..self.ladder_len], self.max_w, needed);
    self
      .peers
      .prune(now, self.unit_tick.saturating_mul(128).max(128));

    self.distress_streak = if distress {
      self.distress_streak.saturating_add(1)
    } else {
      0
    };
    if !distress {
      self.distress_hold = self.distress_hold.saturating_sub(1);
    }

    if matches!(self.mode, Mode::Warmup | Mode::Exploit)
      && self.distress_streak >= DISTRESS_BACKOFF_STREAK
      && self.current > w_floor
    {
      let old = self.current;
      let prev = prev_rung(&self.ladder[..self.ladder_len], old).max(w_floor);
      self.current = prev;
      self.mode = Mode::Warmup;
      self.drain_left = old;
      self.saturation_hold = 0;
      self.distress_hold = DISTRESS_HOLD_WINDOWS;
      self.distress_streak = 0;
      self.floor_streak = 0;
      self.up_backoff = self.up_backoff.saturating_mul(2).clamp(4, MAX_BACKOFF);
      self.up_wait = 0;
      self.down_wait = 0;
      self.shift_streak = 0;
      self.reset_window(now);
      return Some(prev);
    }

    if !distress && w_floor > self.current {
      self.floor_streak = self.floor_streak.saturating_add(1);
      if self.floor_streak >= FLOOR_JUMP_STREAK {
        self.jump_up(w_floor, now);
        return Some(w_floor);
      }
    } else {
      self.floor_streak = 0;
    }

    let changed = match self.mode {
      Mode::Warmup => {
        self.enter_exploit(score, peer_lag, bpr);
        None
      }
      Mode::Exploit => {
        if regime_shifted(
          score,
          self.baseline_score,
          bpr,
          self.baseline_bpr,
          self.unit_tick,
        ) {
          self.shift_streak = self.shift_streak.saturating_add(1);
          if self.shift_streak >= REGIME_SHIFT_STREAK {
            self.up_backoff = 1;
            self.down_backoff = 1;
            self.shift_streak = 0;
          }
        } else {
          self.shift_streak = 0;
        }
        self.baseline_score = smooth_u64(self.baseline_score, score);
        self.baseline_lag = smooth_u64(self.baseline_lag, peer_lag);
        self.baseline_bpr = smooth_u128(self.baseline_bpr, bpr);
        self.saturation_hold = self.saturation_hold.saturating_sub(1);
        self.up_wait = self.up_wait.saturating_add(1);
        self.down_wait = self.down_wait.saturating_add(1);

        let can_down = self.current > w_floor && self.saturation_hold == 0;
        if can_down && self.down_wait >= self.down_backoff {
          self.down_wait = 0;
          self.start_probe(prev_rung(&self.ladder[..self.ladder_len], self.current))
        } else if !distress && self.current < self.max_w && self.up_wait >= self.up_backoff {
          self.up_wait = 0;
          self.start_probe(next_rung(
            &self.ladder[..self.ladder_len],
            self.max_w,
            self.current,
          ))
        } else {
          None
        }
      }
      Mode::DrainProbe { .. } => None,
      Mode::Probe {
        origin,
        origin_score,
        origin_lag,
      } => {
        let upward = self.current > origin;
        let lag_slack = (origin_lag.saturating_mul(30) / 100).max(self.unit_tick);
        let lag_ok = peer_lag <= origin_lag.saturating_add(lag_slack);
        let won = if upward {
          let gain_req = (origin_score.saturating_mul(8) / 100).max(1);
          !distress && lag_ok && score.saturating_add(gain_req) <= origin_score
        } else {
          let tol = (origin_score.saturating_mul(5) / 100).max(1);
          !distress
            && lag_ok
            && self.current >= w_floor
            && score <= origin_score.saturating_add(tol)
        };
        if won {
          if upward {
            self.up_backoff = 1;
            self.down_backoff = 4;
          } else {
            self.down_backoff = 1;
            self.up_backoff = 4;
          }
          self.enter_exploit(score, peer_lag, bpr);
          None
        } else {
          Some(self.revert_probe(origin, upward))
        }
      }
    };

    self.reset_window(now);
    changed
  }

  fn jump_up(&mut self, target: u32, now: u64) {
    self.current = target;
    self.mode = Mode::Warmup;
    self.drain_left = target;
    self.saturation_hold = SATURATION_HOLD_WINDOWS;
    self.up_backoff = 1;
    self.down_backoff = 4;
    self.up_wait = 0;
    self.down_wait = 0;
    self.shift_streak = 0;
    self.floor_streak = 0;
    self.distress_streak = 0;
    self.reset_window(now);
  }

  fn enter_exploit(&mut self, score: u64, peer_lag: u64, bpr: u128) {
    self.baseline_score = score;
    self.baseline_lag = peer_lag;
    self.baseline_bpr = bpr;
    self.mode = Mode::Exploit;
    self.up_wait = 0;
    self.down_wait = 0;
    self.shift_streak = 0;
  }

  fn start_probe(&mut self, candidate: u32) -> Option<u32> {
    if candidate == self.current {
      return None;
    }
    let origin = self.current;
    self.current = candidate;
    self.drain_left = origin.max(candidate);
    self.mode = Mode::DrainProbe {
      origin,
      origin_score: self.baseline_score,
      origin_lag: self.baseline_lag,
    };
    Some(candidate)
  }

  fn revert_probe(&mut self, origin: u32, upward: bool) -> u32 {
    let old = self.current;
    self.current = origin;
    if upward {
      self.up_backoff = self.up_backoff.saturating_mul(2).clamp(4, MAX_BACKOFF);
      self.up_wait = 0;
    } else {
      self.down_backoff = self.down_backoff.saturating_mul(2).clamp(4, MAX_BACKOFF);
      self.down_wait = 0;
    }
    self.drain_left = old;
    self.mode = Mode::Exploit;
    origin
  }

  fn abort_upward_probe(&mut self, origin: u32, now: u64) -> u32 {
    self.revert_probe(origin, true);
    self.reset_window(now);
    origin
  }

  fn reset_window(&mut self, now: u64) {
    self.win_start = now;
    self.win_slots = 0;
    self.win_bytes = 0;
    self.win_distress = false;
    self.high_res_streak = 0;
    self.residences.reset();
    self.peers.reset_window();
  }
}

fn update_min_rtt(min_rtt: u64, raw_rtt: u64, distress: bool) -> u64 {
  if min_rtt == 0 || raw_rtt < min_rtt {
    raw_rtt.max(1)
  } else if !distress {
    min_rtt.saturating_add((raw_rtt - min_rtt) / 32).max(1)
  } else {
    min_rtt
  }
}

fn demand_bpr_and_needed(
  win_bytes: u64,
  min_rtt: u64,
  elapsed: u64,
  max_payload_bytes: u32,
  max_w: u32,
) -> (u128, u32) {
  let bpr =
    (u128::from(win_bytes).saturating_mul(u128::from(min_rtt))) / u128::from(elapsed.max(1));
  let target_fill = ((u128::from(max_payload_bytes) * 3) / 8).max(64);
  let needed = bpr.div_ceil(target_fill).max(1).min(u128::from(max_w)) as u32;
  (bpr, needed)
}

fn regime_shifted(
  score: u64,
  baseline_score: u64,
  bpr: u128,
  baseline_bpr: u128,
  unit_tick: u64,
) -> bool {
  let score_shifted = score.abs_diff(baseline_score) > (baseline_score / 2).max(unit_tick);
  let bpr_shifted = bpr.abs_diff(baseline_bpr) > 32_768
    && (bpr > baseline_bpr.saturating_mul(2) || baseline_bpr > bpr.saturating_mul(2));
  score_shifted || bpr_shifted
}

fn build_ladder(max_w: u32) -> ([u32; MAX_LADDER], usize) {
  let mut ladder = [0u32; MAX_LADDER];
  let mut len = 0usize;
  let mut r = 1u32;
  while r <= max_w && len < MAX_LADDER {
    ladder[len] = r;
    len += 1;
    match r.checked_mul(2) {
      Some(next) => r = next,
      None => break,
    }
  }
  if len > 0 && ladder[len - 1] < max_w && len < MAX_LADDER {
    ladder[len] = max_w;
    len += 1;
  }
  (ladder, len)
}

fn next_rung(ladder: &[u32], max_w: u32, w: u32) -> u32 {
  ladder.iter().copied().find(|&r| r > w).unwrap_or(max_w)
}

fn prev_rung(ladder: &[u32], w: u32) -> u32 {
  ladder
    .iter()
    .copied()
    .take_while(|&r| r < w)
    .last()
    .unwrap_or(1)
}

fn ceil_rung(ladder: &[u32], max_w: u32, needed: u32) -> u32 {
  ladder
    .iter()
    .copied()
    .find(|&r| r >= needed)
    .unwrap_or(max_w)
}
