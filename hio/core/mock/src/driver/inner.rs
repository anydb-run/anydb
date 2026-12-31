//! Shared state and operation loop of the mock driver.

use std::{collections::VecDeque, mem::take, task::Waker};

use hio_slab::{CompleteAction, SlotKey};

use super::*;
use crate::clock::NS_PER_MS;

impl MockInner {
  /// Registers one readiness waiter, keeping a single waker per task.
  pub(crate) fn park_read_waker(&mut self, waker: &Waker) {
    if !self.read_waker_li.iter().any(|held| held.will_wake(waker)) {
      self.read_waker_li.push(waker.clone());
    }
  }

  /// Takes every parked readiness waiter so the caller can wake them outside
  /// the driver borrow.
  pub(crate) fn take_read_waker_li(&mut self) -> Vec<Waker> {
    take(&mut self.read_waker_li)
  }

  /// Releases one endpoint and keeps the extended telemetry exact.
  pub(crate) fn close_ep(&mut self, ep_id: u64) {
    let (_, reclaimed) = self.net.close_ep_reclaim(ep_id);
    if reclaimed > 0 {
      self.ext_stat.active_pass_handle_cnt = self
        .ext_stat
        .active_pass_handle_cnt
        .saturating_sub(reclaimed);
    }
  }

  /// Queues one operation, either directly in flight or in the staged queue.
  pub(crate) fn submit(&mut self, data: OpData, ptr: *mut u8, len: usize) -> SlotKey {
    let key = self.slab.alloc(0, 0);
    let due_ns = self.clock.now_ns();
    self.chaos.stat.submit_cnt += 1;
    let op = PendingOp {
      key,
      data,
      ptr,
      len,
      due_ns,
      canceled: false,
    };
    if self.cfg.submit_all {
      self.stage_in_flight(op);
    } else {
      self.staged_sq.push_back(op);
    }
    key
  }

  /// Appends one operation to the in-flight list and its position index.
  pub(super) fn stage_in_flight(&mut self, op: PendingOp) {
    self.op_pos_map.insert(op.key, self.in_flight_li.len());
    self.in_flight_li.push(op);
  }

  /// Moves queued operations into the in-flight list.
  pub(super) fn flush(&mut self) -> usize {
    let cap = if self.cfg.submit_all {
      self.staged_sq.len()
    } else {
      self.cfg.sq_cap as usize
    };
    let n = cap.min(self.staged_sq.len());
    for _ in 0..n {
      if let Some(op) = self.staged_sq.pop_front() {
        self.stage_in_flight(op);
      }
    }
    n
  }

  /// Flushes and runs one loop step.
  pub(super) fn tick(&mut self) -> (usize, Vec<Waker>) {
    self.flush();
    self.step()
  }

  /// Delivers every completion that is due now.
  pub(super) fn step(&mut self) -> (usize, Vec<Waker>) {
    let mut waker_li = Vec::new();
    self.net.bump_read_gen();
    self.clock.step_tick(NS_PER_MS);
    let now = self.clock.now_ns();
    self.fs.set_now_ns(now);
    self.drain_unadopted();
    self.deliver_stale(now);
    let notif_cnt = self.deliver_notif(now, &mut waker_li);
    let done_cnt = self.run_in_flight(now, &mut waker_li) + notif_cnt;
    // A peer write, shutdown or close may have made a parked readiness waiter
    // runnable during this step, so every registered waiter is woken here
    // instead of relying on a caller to poll again.
    waker_li.append(&mut self.read_waker_li);
    let every = self.chaos.cfg.reclaim_every_tick;
    if every != 0 && self.clock.tick_cnt().is_multiple_of(u64::from(every)) {
      self.reclaim_now();
    }
    (done_cnt, waker_li)
  }

  /// Releases endpoints whose accepted handle was dropped before adoption.
  pub(super) fn drain_unadopted(&mut self) {
    let ep_li = net_mod::drain_released(&self.unadopted);
    for ep_id in ep_li {
      let (closed, reclaimed) = self.net.close_ep_reclaim(ep_id);
      if reclaimed > 0 {
        self.ext_stat.active_pass_handle_cnt = self
          .ext_stat
          .active_pass_handle_cnt
          .saturating_sub(reclaimed);
      }
      if closed {
        self.chaos.stat.orphan_drop_cnt += 1;
      }
    }
  }

  /// Runs the idle reclamation once.
  pub(super) fn reclaim_now(&mut self) -> usize {
    let now = self.clock.now_ns();
    let n = self.slab.reclaim_idle(now);
    self.chaos.stat.reclaim_page_cnt += n as u64;
    n
  }

  /// Delivers late completions and discards those whose slot was recycled.
  pub(super) fn deliver_stale(&mut self, now: u64) {
    let mut idx = 0;
    while idx < self.stale_li.len() {
      if self.stale_li[idx].due_ns > now {
        idx += 1;
        continue;
      }
      let stale = self.stale_li.swap_remove(idx);
      let matched = self.slab.get_checked_mut(stale.key).is_some();
      // Generation guards make a stale key hitting a live slot unreachable,
      // so the release path only keeps counting instead of panicking on it.
      debug_assert!(!matched, "stale CQE matched live slot");
      self.chaos.stat.stale_cqe_ignored_cnt += 1;
    }
  }

  /// Delivers zero-copy notification completions that are due now.
  pub(super) fn deliver_notif(&mut self, now: u64, waker_li: &mut Vec<Waker>) -> usize {
    let mut done_cnt = 0;
    let mut idx = 0;
    while idx < self.notif_li.len() {
      if self.notif_li[idx].due_ns > now {
        idx += 1;
        continue;
      }
      let notif = self.notif_li.swap_remove(idx);
      if notif.len > 0 && self.slab.get_checked(notif.key).is_some() {
        // SAFETY: the notification is delivered while the owner token of the
        // sent buffer is still alive, either in the polling future or in the
        // orphan context released by `complete_notif` below, so the byte is
        // readable and the address keeps its provenance.
        let _ = unsafe { notif.ptr.read() };
      }
      let action = self
        .slab
        .get_checked_mut(notif.key)
        .map(|slot| slot.complete_notif());
      self.chaos.stat.zc_notif_cnt += 1;
      done_cnt += 1;
      match action {
        Some(CompleteAction::Wake(waker)) => waker_li.push(waker),
        Some(CompleteAction::ReleaseSlot) => {
          self.side_res_map.remove(&notif.key);
          if self.slab.free(notif.key) {
            self.maybe_stale(notif.key);
          }
          self.chaos.stat.orphan_drop_cnt += 1;
        }
        _ => {}
      }
    }
    done_cnt
  }

  /// Completes every in-flight operation that is due and ready now.
  ///
  /// Every due operation is collected once per step as a candidate, and
  /// `op_pos_map` resolves each candidate back to its index without the linear
  /// position scan the previous per-completion search cost. A completion can
  /// consume another candidate's readiness or unblock a waiting one, so an
  /// unready candidate rotates to the back for a re-check and the re-check
  /// budget refreshes after every completion; the drain ends when a full pass
  /// completes nothing, exactly when the previous full scan would have.
  pub(super) fn run_in_flight(&mut self, now: u64, waker_li: &mut Vec<Waker>) -> usize {
    let mut done_cnt = 0;
    let mut ready: VecDeque<SlotKey> = self
      .in_flight_li
      .iter()
      .filter(|op| op.due_ns <= now)
      .map(|op| op.key)
      .collect();
    // Candidates the pass may still re-check before it proves nothing is due.
    let mut budget = ready.len();
    while budget > 0 {
      let Some(key) = ready.pop_front() else {
        break;
      };
      budget -= 1;
      let Some(idx) = self.op_pos_map.get(&key).copied() else {
        // The operation completed earlier in this step; drop the stale entry.
        continue;
      };
      let op = &self.in_flight_li[idx];
      // A `WouldBlock` retry was rescheduled to a later tick; it must not run
      // again before its backoff expires, even when it was re-popped by key.
      if op.due_ns > now {
        continue;
      }
      if !self.is_op_ready(op) {
        // Readiness may return after a later completion, so rotate the
        // candidate back for a re-check.
        ready.push_back(key);
        continue;
      }
      let mut pick = idx;
      let reorder_pct = self.chaos.cfg.reorder_pct;
      if self.chaos.roll_pct(reorder_pct) {
        let cand = self.chaos.pick_idx(self.in_flight_li.len());
        let op = &self.in_flight_li[cand];
        if op.due_ns <= now && self.is_op_ready(op) {
          pick = cand;
          self.chaos.stat.reorder_cnt += 1;
        }
      }
      if pick != idx {
        // Reordering only changes completion order: the original candidate is
        // still due and ready, so it rejoins this pass instead of slipping to
        // the next step.
        ready.push_back(key);
      }
      let op = self.in_flight_li.swap_remove(pick);
      self.op_pos_map.remove(&op.key);
      if let Some(moved) = self.in_flight_li.get(pick) {
        self.op_pos_map.insert(moved.key, pick);
      }
      if self.complete_op(op, waker_li) {
        done_cnt += 1;
        // A completion can unblock any candidate, so the re-check budget
        // resets.
        budget = ready.len();
      } else if pick != idx {
        // The deferred write rescheduled itself; the original candidate still
        // deserves its re-check this pass.
        budget += 1;
      }
    }
    done_cnt
  }
}
