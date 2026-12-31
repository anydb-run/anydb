//! Per-slot hybrid AIMD concurrency state machine with in-stream anchor,
//! congestion epoch deduplication, TTFT gradient guard, and cooldown pacing.

use std::time::Duration;

use crate::min_win::MinWin;

/// Congestion control phase of a single `(api, token)` slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
  Idle,
  Fast,
  Probe,
  Cruise,
  Cool,
  Recover,
  Dead,
}

/// Read-only runtime snapshot of a single slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSnap {
  pub phase: Phase,
  pub cwnd: u16,
  pub in_flight: u16,
  pub in_stream: u16,
  pub cool_rem: Option<Duration>,
  pub dead_code: Option<u16>,
  pub tok: u64,
}

/// Millisecond-precision configuration derived from [`crate::Cfg`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotCfg {
  pub(crate) max_conc: u16,
  pub(crate) probe_step_ms: u64,
  pub(crate) base_cool_ms: u64,
  pub(crate) max_cool_ms: u64,
  pub(crate) pace_gap_ms: u64,
}

/// Bundled congestion telemetry passed to [`Slot::on_congest`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Congest {
  pub(crate) issue_epoch: u64,
  pub(crate) in_stream: bool,
  pub(crate) severity: f32,
  pub(crate) retry_after_ms: Option<u64>,
  pub(crate) tok_add: u32,
}

/// Per-token adaptive concurrency state machine.
#[derive(Debug)]
pub(crate) struct Slot {
  pub(crate) phase: Phase,
  pub(crate) cwnd: f64,
  pub(crate) ssthresh: f64,
  pub(crate) in_flight: u16,
  pub(crate) in_stream: u16,
  pub(crate) err_ewma: f32,
  ttft_min: MinWin,
  ttft_ewma_ms: f32,
  pub(crate) cool_until_ms: u64,
  pub(crate) next_pace_ms: u64,
  pub(crate) last_step_ms: u64,
  streak: u8,
  pub(crate) epoch: u64,
  pub(crate) probed: bool,
  pub(crate) dead_code: Option<u16>,
  pub(crate) tok: u64,
}

impl Slot {
  pub(crate) fn new(max_conc: u16) -> Self {
    let max_f = f64::from(max_conc.max(1));
    Self {
      phase: Phase::Idle,
      cwnd: 1.0,
      ssthresh: max_f,
      in_flight: 0,
      in_stream: 0,
      err_ewma: 0.0,
      ttft_min: MinWin::default(),
      ttft_ewma_ms: 0.0,
      cool_until_ms: 0,
      next_pace_ms: 0,
      last_step_ms: 0,
      streak: 0,
      epoch: 0,
      probed: false,
      dead_code: None,
      tok: 0,
    }
  }

  /// Effective integer concurrency limit of this slot (0 when dead).
  #[inline]
  pub(crate) fn cap(&self) -> u16 {
    if self.phase == Phase::Dead {
      0
    } else {
      (self.cwnd.floor() as u16).max(1)
    }
  }

  /// Transition `Cool` -> `Recover` once cooldown deadline passes.
  #[inline]
  pub(crate) fn refresh(&mut self, now_ms: u64) {
    if self.phase == Phase::Cool && now_ms >= self.cool_until_ms {
      self.phase = Phase::Recover;
    }
  }

  /// Whether this slot can accept a new request right now.
  #[inline]
  pub(crate) fn can_dispatch(&self, now_ms: u64) -> bool {
    if self.phase == Phase::Dead || now_ms < self.cool_until_ms || now_ms < self.next_pace_ms {
      return false;
    }
    let cap = self.cap();
    if self.in_flight >= cap {
      return false;
    }
    // During Fast, Cool and Recover allow at most one unconfirmed request awaiting its first data
    if matches!(self.phase, Phase::Fast | Phase::Cool | Phase::Recover) {
      return self.in_flight <= self.in_stream;
    }
    true
  }

  /// Earliest timestamp when a currently blocked slot might accept work (cooldown or pacing expiry).
  pub(crate) fn ready_at_ms(&self, now_ms: u64) -> Option<u64> {
    if self.phase == Phase::Dead {
      return None;
    }
    if self.phase == Phase::Cool {
      if self.in_flight >= self.cap() {
        return None;
      }
      let t = self.cool_until_ms.max(self.next_pace_ms);
      return (t > now_ms).then_some(t);
    }
    if self.in_flight < self.cap()
      && (!matches!(self.phase, Phase::Fast | Phase::Recover) || self.in_flight <= self.in_stream)
      && self.next_pace_ms > now_ms
    {
      return Some(self.next_pace_ms);
    }
    None
  }

  /// Available immediate dispatch count for this slot at `now_ms`.
  #[inline]
  pub(crate) fn avail_now(&self, now_ms: u64, pace_gap_ms: u64) -> usize {
    if !self.can_dispatch(now_ms) {
      return 0;
    }
    if pace_gap_ms > 0 || matches!(self.phase, Phase::Fast | Phase::Recover) {
      1
    } else {
      usize::from(self.cap().saturating_sub(self.in_flight))
    }
  }

  /// Whether this slot's local state permits data-gated Fast/Probe expansion (ignoring queue demand).
  #[inline]
  pub(crate) fn probe_eligible(&self, now_ms: u64, cfg: SlotCfg, global_in_flight: u16) -> bool {
    let is_fast = self.phase == Phase::Fast;
    if (!is_fast && self.phase != Phase::Probe)
      || global_in_flight >= cfg.max_conc
      || self.cap() >= cfg.max_conc
    {
      return false;
    }
    // Require every in-flight request to have received data before expanding concurrency
    if self.in_stream == 0 || self.in_flight > self.in_stream {
      return false;
    }
    let sat = self.in_flight >= self.cap() || (cfg.probe_step_ms > 0 && now_ms < self.next_pace_ms);
    sat && (is_fast || self.ttft_healthy(now_ms))
  }

  /// Whether a probe step period has elapsed and this slot is locally eligible to expand.
  #[inline]
  pub(crate) fn probe_due(&self, now_ms: u64, cfg: SlotCfg, global_in_flight: u16) -> bool {
    now_ms.saturating_sub(self.last_step_ms) >= cfg.probe_step_ms
      && self.probe_eligible(now_ms, cfg, global_in_flight)
  }

  /// Earliest timestamp when this slot is due for its next Fast or Probe expansion.
  pub(crate) fn next_probe_ms(
    &self,
    now_ms: u64,
    cfg: SlotCfg,
    global_in_flight: u16,
    has_demand: bool,
  ) -> Option<u64> {
    if !has_demand || !self.probe_eligible(now_ms, cfg, global_in_flight) {
      return None;
    }
    Some(self.last_step_ms.saturating_add(cfg.probe_step_ms))
  }

  /// Advance data-gated Fast or Probe window when saturated, healthy, and one probe step has elapsed.
  pub(crate) fn tick_probe(
    &mut self,
    now_ms: u64,
    cfg: SlotCfg,
    global_in_flight: u16,
    has_demand: bool,
  ) -> bool {
    if !has_demand || !self.probe_due(now_ms, cfg, global_in_flight) {
      return false;
    }
    self.last_step_ms = now_ms;
    let is_fast = self.phase == Phase::Fast;
    let max_f = f64::from(cfg.max_conc);
    let step = if is_fast || self.cwnd < 32.0 {
      1.0
    } else if self.probed && self.err_ewma < 0.01 {
      (1.0 + ((self.cwnd - 32.0) / 32.0).floor()).min(4.0)
    } else {
      1.0
    };
    let next = (self.cwnd + step).min(max_f);
    let grown = (next.floor() as u16) > self.cap();
    self.cwnd = next;
    // Fast keeps ramping +1/step continuously until congestion or error; only Probe finishes into Cruise
    if !is_fast && self.cwnd >= self.ssthresh && self.ssthresh < max_f {
      self.phase = Phase::Cruise;
    }
    grown
  }

  /// Dispatch one request on this slot; returns the current congestion epoch.
  pub(crate) fn dispatch(&mut self, now_ms: u64, cfg: SlotCfg) -> u64 {
    let old_in_flight = self.in_flight;
    if self.phase == Phase::Idle {
      self.phase = Phase::Fast;
      self.last_step_ms = now_ms;
    }
    self.in_flight = self.in_flight.saturating_add(1);
    // Reset probe step timer only when leaving an idle period on the slot
    if matches!(self.phase, Phase::Fast | Phase::Probe)
      && old_in_flight == 0
      && now_ms.saturating_sub(self.last_step_ms) > cfg.probe_step_ms
    {
      self.last_step_ms = now_ms;
    }
    self.next_pace_ms = now_ms.saturating_add(cfg.pace_gap_ms);
    self.epoch
  }

  /// Record first response data arrival; returns whether Recover promoted to Cruise.
  pub(crate) fn on_first_byte(&mut self, now_ms: u64, ttft_ms: u32, cfg: SlotCfg) -> bool {
    self.in_stream = self.in_stream.saturating_add(1);
    self.probed = true;
    self.ttft_min.push(now_ms, ttft_ms);
    let ms_f = ttft_ms.max(1) as f32;
    if self.ttft_ewma_ms == 0.0 {
      self.ttft_ewma_ms = ms_f;
    } else {
      self.ttft_ewma_ms = 0.8 * self.ttft_ewma_ms + 0.2 * ms_f;
    }

    let mut promoted = false;
    if self.phase == Phase::Recover {
      self.phase = Phase::Cruise;
      self.streak = 0;
      promoted = true;
    }

    // Early queueing guard applies only in Probe (disabled in Fast so prompt-length TTFT variance never stalls fast-start)
    if self.phase == Phase::Probe
      && let Some(min_ms) = self.ttft_min.min(now_ms)
    {
      let min_f = min_ms as f32;
      if self.ttft_ewma_ms > min_f * 4.0
        && (self.ttft_ewma_ms - min_f) > 1500.0
        && now_ms.saturating_sub(self.last_step_ms) >= cfg.probe_step_ms
      {
        self.cwnd = (self.cwnd * 0.9).max(1.0);
        self.ssthresh = self.ssthresh.min(self.cwnd);
        self.phase = Phase::Cruise;
        self.last_step_ms = now_ms;
      }
    }
    promoted
  }

  /// Settle a normal completion.
  pub(crate) fn on_ok(&mut self, in_stream: bool, tok_add: u32, has_demand: bool, cfg: SlotCfg) {
    let sat = self.in_flight >= self.cap() || has_demand;
    self.release_cnt(in_stream, tok_add);
    self.probed = true;
    self.streak = 0;
    let lambda = 1.0_f32 / (self.cwnd as f32).clamp(8.0, 64.0);
    self.err_ewma *= 1.0 - lambda;
    if self.phase == Phase::Recover {
      self.phase = Phase::Cruise;
    }
    if self.phase == Phase::Cruise && sat && self.err_ewma < 0.02 {
      self.cwnd = (self.cwnd + 1.0 / self.cwnd).min(f64::from(cfg.max_conc));
    }
  }

  /// Settle a transient congestion or server error; returns cooldown wait hint if backing off.
  pub(crate) fn on_congest(&mut self, now_ms: u64, arg: Congest, cfg: SlotCfg) -> Option<Duration> {
    let was_fast = self.phase == Phase::Fast;
    let was_probe = matches!(self.phase, Phase::Fast | Phase::Probe | Phase::Idle);
    let old_cap = self.cap();
    // Snapshot in_stream before decrementing so anchor reflects concurrent admitted streams
    let stream_now = self.in_stream;
    self.release_cnt(arg.in_stream, arg.tok_add);

    let s = arg.severity.clamp(0.0, 1.0);
    let lambda = 1.0_f32 / (self.cwnd as f32).clamp(8.0, 64.0);
    self.err_ewma = (1.0 - lambda) * self.err_ewma + lambda * s;

    if self.phase == Phase::Dead {
      return None;
    }

    // Any congestion signal during Fast immediately stops fast-start ramp and enters Cool -> Recover -> Cruise
    if was_fast || s >= 0.7 || self.err_ewma >= 0.08 {
      if arg.issue_epoch == self.epoch {
        // When healthy streams are active, anchor to in_stream+1 to avoid overshooting slow-RTT concurrency walls;
        // if zero streams confirmed data (slow thinking model), fall back to cwnd so one slow failure does not collapse to 1
        let anchor = if was_probe && stream_now > 0 {
          self.cwnd.min(f64::from(stream_now.saturating_add(1)))
        } else {
          self.cwnd
        };
        let beta = (1.0 - 0.25 * f64::from(s) - 0.4 * f64::from(self.err_ewma)).clamp(0.5, 0.8);
        let cap_ceil = f64::from(old_cap.saturating_sub(1).max(1));
        let next = (anchor * beta).min(cap_ceil).max(1.0);
        self.cwnd = next;
        self.ssthresh = self.ssthresh.min(next);
        self.epoch = self.epoch.wrapping_add(1);
        self.streak = self.streak.saturating_add(1);
        self.phase = Phase::Cool;

        let shift = self.streak.saturating_sub(1).min(10);
        let base_ms = (cfg.base_cool_ms.saturating_mul(1u64 << shift)).min(cfg.max_cool_ms);
        let jitter = 0.8 + 0.4 * fastrand::f64();
        let calc_ms = (base_ms as f64 * jitter).round() as u64;
        let cool_ms = calc_ms.max(arg.retry_after_ms.unwrap_or(0)).max(1);
        self.cool_until_ms = self.cool_until_ms.max(now_ms.saturating_add(cool_ms));
      } else {
        // Same wave tail error: deduplicate window cut, only extend cooldown if server asked for longer
        if let Some(ra) = arg.retry_after_ms {
          self.cool_until_ms = self.cool_until_ms.max(now_ms.saturating_add(ra));
        }
        if self.cool_until_ms > now_ms {
          self.phase = Phase::Cool;
        }
      }
      let rem = self.cool_until_ms.saturating_sub(now_ms);
      return (rem > 0).then(|| Duration::from_millis(rem));
    }
    None
  }

  /// Settle an ignored or locally aborted attempt without altering the congestion window.
  pub(crate) fn on_abort(&mut self, in_stream: bool) {
    self.release_cnt(in_stream, 0);
  }

  /// Permanently isolate this slot (401/402/403/invalid token).
  pub(crate) fn on_dead(&mut self, in_stream: bool, code: u16) {
    self.release_cnt(in_stream, 0);
    self.phase = Phase::Dead;
    self.dead_code = Some(code);
    self.cwnd = 0.0;
    self.cool_until_ms = 0;
  }

  /// Routing score for choosing among ready slots (higher is better).
  pub(crate) fn score(&self) -> (u8, f32) {
    if !self.probed && self.in_flight == 0 {
      return (1, fastrand::f32());
    }
    let err_ok = (1.0 - self.err_ewma).max(0.05);
    let lat_ms = if self.ttft_ewma_ms > 0.0 {
      self.ttft_ewma_ms.max(50.0)
    } else {
      500.0
    };
    let load = 1.0 + f32::from(self.in_flight) / (self.cwnd as f32).max(1.0);
    let base = err_ok / (lat_ms * load);
    // Tiny jitter breaks ties evenly among identical tokens of the same API
    (0, base * (1.0 + fastrand::f32() * 0.01))
  }

  pub(crate) fn snap(&self, now_ms: u64) -> SlotSnap {
    let mut phase = self.phase;
    let cool_rem = if phase == Phase::Cool {
      let rem = self.cool_until_ms.saturating_sub(now_ms);
      if rem == 0 {
        phase = Phase::Recover;
        None
      } else {
        Some(Duration::from_millis(rem))
      }
    } else {
      None
    };
    SlotSnap {
      phase,
      cwnd: self.cap(),
      in_flight: self.in_flight,
      in_stream: self.in_stream,
      cool_rem,
      dead_code: self.dead_code,
      tok: self.tok,
    }
  }

  #[inline]
  fn release_cnt(&mut self, in_stream: bool, tok_add: u32) {
    self.in_flight = self.in_flight.saturating_sub(1);
    if in_stream {
      self.in_stream = self.in_stream.saturating_sub(1);
    }
    self.tok = self.tok.saturating_add(u64::from(tok_add));
  }

  #[inline]
  fn ttft_healthy(&self, now_ms: u64) -> bool {
    if self.ttft_ewma_ms == 0.0 {
      return true;
    }
    let Some(min_ms) = self.ttft_min.min(now_ms) else {
      return true;
    };
    let min_f = min_ms as f32;
    self.ttft_ewma_ms <= min_f * 2.5 || (self.ttft_ewma_ms - min_f) <= 1200.0
  }
}
