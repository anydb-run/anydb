//! Hub inner state and dispatch logic.

use std::task::Waker;

use super::{
  FastRes, QueuedRes,
  pick::{check_avoid_state, pick_slot},
};
use crate::{
  queue::{Prio, WaitQueue},
  slot::{Slot, SlotCfg},
  slot_set::SlotSet,
};

#[derive(Debug)]
pub(in crate::hub) struct Inner {
  pub(in crate::hub) slot_li: Vec<Slot>,
  pub(in crate::hub) wait_q: WaitQueue,
  pub(in crate::hub) in_flight: u16,
  pub(in crate::hub) in_stream: u16,
  pub(in crate::hub) peak: u16,
  pub(in crate::hub) tok: u64,
  pub(in crate::hub) timer_deadline_ms: Option<u64>,
}

impl Inner {
  pub(in crate::hub) fn refresh(&mut self, now_ms: u64) {
    for slot in &mut self.slot_li {
      slot.refresh(now_ms);
    }
  }

  pub(in crate::hub) fn tick_all(&mut self, now_ms: u64, cfg: SlotCfg) {
    self.refresh(now_ms);
    let global_in_flight = self.in_flight;
    if self.wait_q.is_empty() || global_in_flight >= cfg.max_conc {
      return;
    }
    for (idx, slot) in self.slot_li.iter_mut().enumerate() {
      if slot.probe_due(now_ms, cfg, global_in_flight) && self.wait_q.has_demand_for(idx) {
        slot.tick_probe(now_ms, cfg, global_in_flight, true);
      }
    }
  }

  pub(in crate::hub) fn try_fast(
    &mut self,
    now_ms: u64,
    cfg: SlotCfg,
    prio: Prio,
    avoid: &SlotSet,
  ) -> Option<FastRes> {
    if let Some(stop) = check_avoid_state(&self.slot_li, avoid) {
      return Some(stop);
    }
    if self.in_flight >= cfg.max_conc {
      return None;
    }
    let slot = pick_slot(&self.slot_li, now_ms, avoid, &self.wait_q, prio, None)?;
    let epoch = self.claim_slot(slot, now_ms, cfg);
    Some(FastRes::Lease(slot, epoch))
  }

  pub(in crate::hub) fn try_queued(&mut self, now_ms: u64, cfg: SlotCfg, ticket: u32) -> QueuedRes {
    let slot = {
      let avoid = self.wait_q.avoid_of(ticket);
      match check_avoid_state(&self.slot_li, avoid) {
        Some(FastRes::AllDead) => return QueuedRes::AllDead,
        Some(FastRes::Exhausted) => return QueuedRes::Exhausted,
        _ => {}
      }
      if self.in_flight >= cfg.max_conc {
        return QueuedRes::Wait;
      }
      let prio = self.wait_q.prio_of(ticket);
      match pick_slot(
        &self.slot_li,
        now_ms,
        avoid,
        &self.wait_q,
        prio,
        Some(ticket),
      ) {
        Some(s) => s,
        None => return QueuedRes::Wait,
      }
    };
    let epoch = self.claim_slot(slot, now_ms, cfg);
    QueuedRes::Lease(slot, epoch)
  }

  fn claim_slot(&mut self, slot: usize, now_ms: u64, cfg: SlotCfg) -> u64 {
    let epoch = self.slot_li[slot].dispatch(now_ms, cfg);
    self.in_flight = self.in_flight.saturating_add(1);
    self.peak = self.peak.max(self.in_flight);
    epoch
  }

  pub(in crate::hub) fn next_wake_ms(&self, now_ms: u64, cfg: SlotCfg) -> Option<u64> {
    if self.wait_q.is_empty() {
      return None;
    }
    let mut earliest: Option<u64> = None;
    let mut update = |t: u64| {
      earliest = Some(earliest.map_or(t, |e| e.min(t)));
    };
    let can_global = self.in_flight < cfg.max_conc;
    for (idx, slot) in self.slot_li.iter().enumerate() {
      let ready_t = if can_global {
        slot.ready_at_ms(now_ms)
      } else {
        None
      };
      let probe_eligible = slot.probe_eligible(now_ms, cfg, self.in_flight);
      if (ready_t.is_some() || probe_eligible) && self.wait_q.has_demand_for(idx) {
        if let Some(t) = ready_t {
          update(t.max(now_ms + 1));
        }
        if probe_eligible && let Some(t) = slot.next_probe_ms(now_ms, cfg, self.in_flight, true) {
          update(t.max(now_ms + 1));
        }
      }
    }
    earliest
  }

  pub(in crate::hub) fn collect_rearm_wake(
    &mut self,
    now_ms: u64,
    cfg: SlotCfg,
    out: &mut Vec<Waker>,
  ) {
    // Ensure the active timer owner wakes if a shorter deadline emerged or no timer is active
    if let Some(need_ms) = self.next_wake_ms(now_ms, cfg)
      && self.timer_deadline_ms.is_none_or(|cur| need_ms < cur)
    {
      self.wait_q.collect_timer_wake(out);
    }
  }

  pub(in crate::hub) fn collect_exhausted_wake(&mut self, out: &mut Vec<Waker>) {
    let slot_li = &self.slot_li;
    self
      .wait_q
      .collect_wake_matching(|avoid| check_avoid_state(slot_li, avoid).is_some(), out);
  }

  pub(in crate::hub) fn collect_dispatch_wake(
    &mut self,
    now_ms: u64,
    cfg: SlotCfg,
    out: &mut Vec<Waker>,
  ) {
    if self.wait_q.is_empty() {
      self.timer_deadline_ms = None;
      return;
    }
    // Count how many free slots exist across the pool
    if self.in_flight < cfg.max_conc {
      let mut free_cnt = 0usize;
      for slot in &self.slot_li {
        free_cnt += slot.avail_now(now_ms, cfg.pace_gap_ms);
      }
      if free_cnt > 0 {
        let budget = free_cnt.min(usize::from(cfg.max_conc - self.in_flight));
        let slot_li = &self.slot_li;
        self.wait_q.collect_wake_eligible(
          |avoid| {
            slot_li
              .iter()
              .enumerate()
              .any(|(i, s)| !avoid.has(i) && s.can_dispatch(now_ms))
          },
          budget,
          out,
        );
      }
    }

    self.collect_rearm_wake(now_ms, cfg, out);
  }
}
