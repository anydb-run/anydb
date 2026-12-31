//! Wheel advancement, batch draining, and clear routines.

use alloc::vec::Vec;
use core::{mem::take, task::Waker};

use hio_slab::IntrusiveList;

use super::{
  SLOT_PER_LEVEL, TimerNode, TimerWheel, UNLINKED, WHEEL_SPAN, node_deadline_ns, node_fired_set,
  node_slot_idx_set, node_take_waker,
};

impl TimerWheel {
  /// Advances the clock to `now_ns`, firing every due node.
  ///
  /// The wakers of fired nodes are appended to `waker_li` instead of being
  /// woken here, so a waker destructor never re-enters a borrowed wheel.
  /// Nodes whose deadline still lies ahead of the new clock are re-linked and
  /// replay on later turns.
  pub fn advance_into(&mut self, now_ns: u64, waker_li: &mut Vec<Waker>) -> usize {
    if now_ns <= self.now_ns {
      return 0;
    }
    self.now_ns = now_ns;
    if now_ns == u64::MAX {
      // Every saturated deadline maps to the ceiling of this reading, one tick
      // past its floor, so the regular path would replay it forever. Firing the
      // whole wheel makes `sleep(Duration::MAX)` complete at the maximum clock.
      return self.fire_all_into(waker_li);
    }
    let now_tick = self.now_tick(now_ns);
    let mut fired_cnt = 0;
    // The heap keeps the earliest deadline at index zero, so this loop pops only
    // the nodes that fire and leaves every future one linked.
    while let Some(node) = self.sub_ms.first().copied() {
      // SAFETY: heap slots only hold live pinned nodes.
      if unsafe { node_deadline_ns(node) } > now_ns {
        break;
      }
      self.pop_sub_ms();
      // SAFETY: `node` just left the heap and is due now.
      unsafe {
        node_slot_idx_set(node, UNLINKED);
        node_fired_set(node, true);
        if let Some(waker) = node_take_waker(node) {
          waker_li.push(waker);
        }
      }
      fired_cnt += 1;
    }
    if now_tick <= self.elapsed_tick {
      self.refresh_next();
      return fired_cnt;
    }
    if now_tick - self.elapsed_tick >= WHEEL_SPAN {
      // A jump beyond one full turn replays the whole wheel: every detached node
      // either fires or is re-inserted at its exact tick.
      let mut batch = IntrusiveList::new();
      Self::for_each_occupied(take(&mut self.occupied), |flat| {
        let mut detached = self.slot_li[flat].detach_all();
        while let Some(node) = detached.pop_front() {
          // SAFETY: every detached node is pinned and unlinked.
          unsafe { batch.push_back(node) };
        }
      });
      self.elapsed_tick = now_tick;
      fired_cnt += self.drain_batch(batch, waker_li);
      self.refresh_next();
      return fired_cnt;
    }
    while let Some(exp) = self.next_expiration() {
      if exp.deadline > now_tick {
        break;
      }
      // Only the reported slot runs. Re-deriving slots from `exp.deadline` would
      // detach the clamped last-level slot on every unrelated tick and churn
      // every ultra-long timer.
      self.elapsed_tick = exp.deadline;
      let flat = exp.level * SLOT_PER_LEVEL + exp.slot;
      let batch = self.slot_li[flat].detach_all();
      self.occupied[exp.level] &= !(1u64 << exp.slot);
      fired_cnt += self.drain_batch(batch, waker_li);
    }
    self.elapsed_tick = now_tick;
    self.refresh_next();
    fired_cnt
  }

  /// Fires every linked node and leaves the wheel empty.
  fn fire_all_into(&mut self, waker_li: &mut Vec<Waker>) -> usize {
    self.elapsed_tick = self.deadline_tick(u64::MAX);
    let mut fired_cnt = 0;
    while let Some(node) = self.sub_ms.pop() {
      // SAFETY: every popped node is pinned and now unlinked.
      unsafe {
        node_slot_idx_set(node, UNLINKED);
        node_fired_set(node, true);
        if let Some(waker) = node_take_waker(node) {
          waker_li.push(waker);
        }
      }
      fired_cnt += 1;
    }
    Self::for_each_occupied(take(&mut self.occupied), |flat| {
      let mut detached = self.slot_li[flat].detach_all();
      while let Some(node) = detached.pop_front() {
        // SAFETY: every detached node is pinned and now unlinked.
        unsafe {
          node_slot_idx_set(node, UNLINKED);
          node_fired_set(node, true);
          if let Some(waker) = node_take_waker(node) {
            waker_li.push(waker);
          }
        }
        fired_cnt += 1;
      }
    });
    self.refresh_next();
    fired_cnt
  }

  /// Fires or re-links every node of one detached slot batch.
  ///
  /// Re-insertion always lands strictly ahead of `self.elapsed_tick`, which the
  /// caller set to the slot deadline, so the cleared slot is never reused.
  fn drain_batch(
    &mut self,
    mut batch: IntrusiveList<TimerNode>,
    waker_li: &mut Vec<Waker>,
  ) -> usize {
    let mut fired_cnt = 0;
    while let Some(node) = batch.pop_front() {
      // SAFETY: every batched node is pinned and unlinked.
      let d_ns = unsafe { node_deadline_ns(node) };
      if d_ns <= self.now_ns {
        // SAFETY: the node is pinned and unlinked.
        unsafe {
          node_slot_idx_set(node, UNLINKED);
          node_fired_set(node, true);
          if let Some(waker) = node_take_waker(node) {
            waker_li.push(waker);
          }
        }
        fired_cnt += 1;
      } else if d_ns.saturating_sub(self.now_ns) < self.tick_ns {
        self.insert_sub_ms(node);
      } else {
        let tick = self.wheel_tick_for(d_ns);
        self.insert_node(node, tick);
      }
    }
    fired_cnt
  }

  /// Unlinks every node and hands the stored wakers to `waker_li`.
  ///
  /// The fired flag stays clear, so a node whose owner is gone is dropped
  /// cleanly instead of being reported as completed.
  pub fn clear(&mut self, waker_li: &mut Vec<Waker>) {
    while let Some(node) = self.sub_ms.pop() {
      // SAFETY: every popped node is pinned and now unlinked.
      unsafe {
        node_slot_idx_set(node, UNLINKED);
        if let Some(waker) = node_take_waker(node) {
          waker_li.push(waker);
        }
      }
    }
    Self::for_each_occupied(take(&mut self.occupied), |flat| {
      let mut detached = self.slot_li[flat].detach_all();
      while let Some(node) = detached.pop_front() {
        // SAFETY: every detached node is pinned and now unlinked.
        unsafe {
          node_slot_idx_set(node, UNLINKED);
          if let Some(waker) = node_take_waker(node) {
            waker_li.push(waker);
          }
        }
      }
    });
    self.refresh_next();
  }
}

impl Drop for TimerWheel {
  fn drop(&mut self) {
    let mut leftover = Vec::new();
    self.clear(&mut leftover);
    drop(leftover);
  }
}

/// Counters reported by one [`crate::CoreContext::advance_time`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerStat {
  /// Nodes that reached their deadline during the advance.
  pub fired: usize,
  /// Reclaim hooks that ran during the advance.
  pub reclaimed: usize,
}
