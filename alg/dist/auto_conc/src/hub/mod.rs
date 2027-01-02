//! Multi-slot adaptive concurrency scheduler hub and RAII slot lease.

use std::{cell::RefCell, num::NonZeroU16, task::Waker, time::Duration};

use coarsetime::Instant;

use self::inner::Inner;
use crate::{
  Cfg,
  queue::{Prio, WaitQueue},
  slot::{Congest, Phase, Slot, SlotCfg, SlotSnap},
  slot_set::SlotSet,
};

mod inner;
mod lease;
mod pick;

pub use lease::Lease;

/// Result of attempting to acquire a slot from [`Hub`].
#[derive(Debug)]
pub enum Acquire<'a> {
  /// Acquired a ready slot lease.
  Lease(Lease<'a>),
  /// At least one slot is alive, but `avoid` already covers all alive slots.
  Exhausted,
  /// Every slot in the hub is permanently dead (or the pool is empty).
  AllDead,
}

/// Telemetry outcome reported when settling a [`Lease`].
#[derive(Debug, Clone, Copy)]
pub enum Outcome {
  /// Completed normally with token usage.
  Ok { tok: u32 },
  /// Transient rate limit, server overload, or network glitch.
  Congest {
    severity: f32,
    retry_after: Option<Duration>,
    tok: u32,
  },
  /// Non-congestion local failure or cancellation (releases slot without shrinking window).
  Abort,
  /// Permanent per-token failure (401/402/403 or invalid token); isolates this slot.
  Dead { code: u16 },
}

/// Global scheduler summary snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HubSnap {
  pub in_flight: u16,
  pub in_stream: u16,
  pub cap: u16,
  pub peak: u16,
  pub queued: usize,
  pub alive_cnt: usize,
  pub tok: u64,
}

/// Adaptive multi-slot concurrency scheduler.
#[derive(Debug)]
pub struct Hub {
  /// Wall-clock origin for cooldown, pacing and probe deadlines.
  ///
  /// On Darwin `coarsetime` keeps counting during system sleep, which is what these deadlines
  /// want (a cooldown should expire while the lid is closed). Do not use it to measure effective
  /// work durations or TTFT; those must exclude suspend time.
  origin: Instant,
  cfg: SlotCfg,
  inner: RefCell<Inner>,
}

pub(in crate::hub) enum FastRes {
  Lease(usize, u64),
  Exhausted,
  AllDead,
}

pub(in crate::hub) enum QueuedRes {
  Lease(usize, u64),
  Exhausted,
  AllDead,
  Wait,
}

impl Hub {
  /// Create a scheduler with `slot_cnt` independent slots using default tuning and `max_conc`.
  pub fn new(slot_cnt: usize, max_conc: NonZeroU16) -> Self {
    Self::with_cfg(
      slot_cnt,
      Cfg {
        max_conc,
        ..Cfg::default()
      },
    )
  }

  /// Create a scheduler with explicit configuration [`Cfg`].
  pub fn with_cfg(slot_cnt: usize, cfg: Cfg) -> Self {
    let max_conc = cfg.max_conc.get();
    let slot_cfg = SlotCfg {
      max_conc,
      // Exact zero disables pacing so growth follows first-data arrivals; sub-ms values round up to 1ms
      probe_step_ms: if cfg.probe_step.is_zero() {
        0
      } else {
        duration_ms(cfg.probe_step).max(1)
      },
      base_cool_ms: duration_ms(cfg.base_cool).max(1),
      max_cool_ms: duration_ms(cfg.max_cool).max(1),
      pace_gap_ms: duration_ms(cfg.pace_gap),
    };
    let slot_li = (0..slot_cnt).map(|_| Slot::new(max_conc)).collect();
    Self {
      origin: Instant::now(),
      cfg: slot_cfg,
      inner: RefCell::new(Inner {
        slot_li,
        wait_q: WaitQueue::default(),
        in_flight: 0,
        in_stream: 0,
        peak: 0,
        tok: 0,
        timer_deadline_ms: None,
      }),
    }
  }

  /// Global snapshot of active concurrency, peak, queue depth, and cumulative tokens.
  pub fn snap(&self) -> HubSnap {
    let now_ms = self.now_ms();
    let mut inner = self.inner.borrow_mut();
    inner.refresh(now_ms);
    let mut cap_sum = 0u32;
    let mut alive_cnt = 0usize;
    for slot in &inner.slot_li {
      let c = slot.cap();
      if c > 0 {
        alive_cnt += 1;
        cap_sum = cap_sum.saturating_add(u32::from(c));
      }
    }
    let cap = cap_sum.min(u32::from(self.cfg.max_conc)) as u16;
    HubSnap {
      in_flight: inner.in_flight,
      in_stream: inner.in_stream,
      cap,
      peak: inner.peak,
      queued: inner.wait_q.len(),
      alive_cnt,
      tok: inner.tok,
    }
  }

  /// Snapshot of a single slot by index.
  pub fn slot_snap(&self, slot: usize) -> Option<SlotSnap> {
    let now_ms = self.now_ms();
    let inner = self.inner.borrow();
    inner.slot_li.get(slot).map(|s| s.snap(now_ms))
  }

  /// Acquire a slot lease respecting per-slot adaptive windows, global cap, cooldowns, and priority.
  pub async fn acquire(&self, prio: Prio, avoid: &SlotSet) -> Acquire<'_> {
    let now_ms = self.now_ms();
    let mut fast_wake_li = Vec::new();
    let fast = {
      let mut inner = self.inner.borrow_mut();
      inner.tick_all(now_ms, self.cfg);
      let res = match inner.try_fast(now_ms, self.cfg, prio, avoid) {
        Some(FastRes::Lease(slot, epoch)) => Some(Acquire::Lease(self.make_lease(slot, epoch))),
        Some(FastRes::Exhausted) => Some(Acquire::Exhausted),
        Some(FastRes::AllDead) => Some(Acquire::AllDead),
        None => None,
      };
      if !inner.wait_q.is_empty() {
        inner.collect_dispatch_wake(now_ms, self.cfg, &mut fast_wake_li);
      }
      res
    };
    wake_all(fast_wake_li);
    if let Some(res) = fast {
      return res;
    }

    let ticket = self.inner.borrow_mut().wait_q.push(prio, avoid.clone());
    let mut guard = lease::WaitGuard::new(self, ticket);
    let res = lease::wait_queued(self, ticket).await;
    guard.disarm();
    res
  }

  #[inline]
  fn now_ms(&self) -> u64 {
    self.origin.elapsed().as_millis()
  }

  #[inline]
  pub(in crate::hub) fn make_lease(&self, slot: usize, epoch: u64) -> Lease<'_> {
    Lease {
      hub: self,
      slot,
      epoch,
      in_stream: false,
      settled: false,
    }
  }

  pub(in crate::hub) fn on_first_byte(&self, slot: usize, ttft: Duration) {
    let now_ms = self.now_ms();
    let ttft_ms = duration_ms(ttft).min(u64::from(u32::MAX)) as u32;
    let mut wake_li = Vec::new();
    {
      let mut inner = self.inner.borrow_mut();
      inner.in_stream = inner.in_stream.saturating_add(1);
      let should_wake = if let Some(s) = inner.slot_li.get_mut(slot) {
        s.refresh(now_ms);
        let promoted = s.on_first_byte(now_ms, ttft_ms, self.cfg);
        promoted || matches!(s.phase, Phase::Fast | Phase::Probe)
      } else {
        false
      };
      if should_wake && !inner.wait_q.is_empty() {
        inner.tick_all(now_ms, self.cfg);
        inner.collect_dispatch_wake(now_ms, self.cfg, &mut wake_li);
      }
    }
    wake_all(wake_li);
  }

  pub(in crate::hub) fn settle_inner(
    &self,
    slot: usize,
    epoch: u64,
    in_stream: bool,
    outcome: Outcome,
  ) -> Option<Duration> {
    let now_ms = self.now_ms();
    let mut wake_li = Vec::new();
    let wait_hint = {
      let mut inner = self.inner.borrow_mut();
      inner.in_flight = inner.in_flight.saturating_sub(1);
      if in_stream {
        inner.in_stream = inner.in_stream.saturating_sub(1);
      }
      let has_demand = inner.wait_q.has_demand_for(slot);
      let cfg = self.cfg;
      let mut hint = None;
      let mut all_dead = false;
      let mut had_dead = false;
      let mut add_tok = 0u64;
      if let Some(s) = inner.slot_li.get_mut(slot) {
        match outcome {
          Outcome::Ok { tok } => {
            add_tok = u64::from(tok);
            s.on_ok(in_stream, tok, has_demand, cfg);
          }
          Outcome::Congest {
            severity,
            retry_after,
            tok,
          } => {
            add_tok = u64::from(tok);
            hint = s.on_congest(
              now_ms,
              Congest {
                issue_epoch: epoch,
                in_stream,
                severity,
                retry_after_ms: retry_after.map(duration_ms),
                tok_add: tok,
              },
              cfg,
            );
          }
          Outcome::Abort => {
            s.on_abort(in_stream);
          }
          Outcome::Dead { code } => {
            s.on_dead(in_stream, code);
            had_dead = true;
            all_dead = inner.slot_li.iter().all(|s| s.cap() == 0);
          }
        }
      }
      inner.tok = inner.tok.saturating_add(add_tok);
      if all_dead {
        inner.wait_q.collect_all_waker(&mut wake_li);
      } else {
        inner.tick_all(now_ms, cfg);
        inner.collect_dispatch_wake(now_ms, cfg, &mut wake_li);
        if had_dead {
          inner.collect_exhausted_wake(&mut wake_li);
        }
      }
      hint
    };
    wake_all(wake_li);
    wait_hint
  }
}

#[inline]
pub(in crate::hub) fn duration_ms(d: Duration) -> u64 {
  d.as_secs()
    .saturating_mul(1000)
    .saturating_add(u64::from(d.subsec_millis()))
}

#[inline]
pub(in crate::hub) fn wake_all(wake_li: Vec<Waker>) {
  for w in wake_li {
    w.wake();
  }
}
