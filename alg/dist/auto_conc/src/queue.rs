//! Strict O(1) three-tier priority queue with O(1) cancellation.

use std::task::Waker;

use crate::slot_set::SlotSet;

/// Request dispatch priority: retries > ongoing job continuations > new jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Prio {
  Retry = 0,
  Cont = 1,
  New = 2,
}

#[derive(Debug)]
struct Entry {
  active: bool,
  prio: Prio,
  avoid: SlotSet,
  waker: Option<Waker>,
  timer_owner: bool,
  rearm: bool,
  prev: Option<u32>,
  next: Option<u32>,
}

#[derive(Default, Debug, Clone, Copy)]
struct Bucket {
  head: Option<u32>,
  tail: Option<u32>,
}

/// Slab-backed 3-bucket priority queue using intrusive doubly-linked lists for O(1) cancel.
#[derive(Default, Debug)]
pub(crate) struct WaitQueue {
  entry_li: Vec<Entry>,
  free_li: Vec<u32>,
  q_li: [Bucket; 3],
  active_cnt: usize,
  timer_ticket: Option<u32>,
}

impl WaitQueue {
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.active_cnt
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.active_cnt == 0
  }

  /// Allocate and enqueue a waiter, returning its slab ticket.
  pub(crate) fn push(&mut self, prio: Prio, avoid: SlotSet) -> u32 {
    let idx = if let Some(idx) = self.free_li.pop() {
      let e = &mut self.entry_li[idx as usize];
      e.active = true;
      e.prio = prio;
      e.avoid = avoid;
      e.waker = None;
      e.timer_owner = false;
      e.rearm = false;
      e.prev = None;
      e.next = None;
      idx
    } else {
      let idx = self.entry_li.len() as u32;
      self.entry_li.push(Entry {
        active: true,
        prio,
        avoid,
        waker: None,
        timer_owner: false,
        rearm: false,
        prev: None,
        next: None,
      });
      idx
    };
    self.link_back(prio, idx);
    self.active_cnt += 1;
    idx
  }

  /// Cancel a waiter on drop or grant; returns whether it was holding the timer role.
  pub(crate) fn remove(&mut self, ticket: u32) -> bool {
    let (prio, was_timer) = {
      let e = &mut self.entry_li[ticket as usize];
      if !e.active {
        return false;
      }
      e.active = false;
      e.waker = None;
      let was_timer = e.timer_owner;
      e.timer_owner = false;
      e.rearm = false;
      (e.prio, was_timer)
    };
    self.unlink(prio, ticket);
    self.active_cnt -= 1;
    if self.timer_ticket == Some(ticket) {
      self.timer_ticket = None;
    }
    self.free_li.push(ticket);
    was_timer
  }

  pub(crate) fn set_waker(&mut self, ticket: u32, waker: &Waker) {
    let e = &mut self.entry_li[ticket as usize];
    if e.active {
      match &mut e.waker {
        Some(old) => old.clone_from(waker),
        None => e.waker = Some(waker.clone()),
      }
    }
  }

  pub(crate) fn avoid_of(&self, ticket: u32) -> &SlotSet {
    &self.entry_li[ticket as usize].avoid
  }

  pub(crate) fn prio_of(&self, ticket: u32) -> Prio {
    self.entry_li[ticket as usize].prio
  }

  pub(crate) fn take_rearm(&mut self, ticket: u32) -> bool {
    let e = &mut self.entry_li[ticket as usize];
    if e.rearm {
      e.rearm = false;
      true
    } else {
      false
    }
  }

  pub(crate) fn claim_timer(&mut self, ticket: u32) -> bool {
    if let Some(cur) = self.timer_ticket
      && cur != ticket
      && self.entry_li[cur as usize].active
    {
      return false;
    }
    self.timer_ticket = Some(ticket);
    self.entry_li[ticket as usize].timer_owner = true;
    true
  }

  /// Whether any active queued waiter can use `slot`.
  pub(crate) fn has_demand_for(&self, slot: usize) -> bool {
    if self.active_cnt == 0 {
      return false;
    }
    for bucket in &self.q_li {
      let mut cur = bucket.head;
      while let Some(idx) = cur {
        let e = &self.entry_li[idx as usize];
        if !e.avoid.has(slot) {
          return true;
        }
        cur = e.next;
      }
    }
    false
  }

  /// Whether any active waiter earlier than `before` (or any waiter if `None`)
  /// has priority <= `prio` and is not excluded by `avoid` for `slot`.
  pub(crate) fn has_ahead_for(&self, prio: Prio, slot: usize, before: Option<u32>) -> bool {
    let max_p = prio as usize;
    for bucket in self.q_li.iter().take(max_p + 1) {
      let mut cur = bucket.head;
      while let Some(idx) = cur {
        if before == Some(idx) {
          return false;
        }
        let e = &self.entry_li[idx as usize];
        if !e.avoid.has(slot) {
          return true;
        }
        cur = e.next;
      }
    }
    false
  }

  /// Collect wakers of waiters whose `avoid` allows at least one ready slot (at most `max_wake`).
  pub(crate) fn collect_wake_eligible(
    &mut self,
    mut can_take: impl FnMut(&SlotSet) -> bool,
    mut max_wake: usize,
    out: &mut Vec<Waker>,
  ) {
    if max_wake == 0 || self.active_cnt == 0 {
      return;
    }
    for bucket in &self.q_li {
      let mut cur = bucket.head;
      while let Some(idx) = cur {
        let e = &mut self.entry_li[idx as usize];
        cur = e.next;
        if can_take(&e.avoid) {
          if let Some(w) = e.waker.take() {
            out.push(w);
          }
          max_wake -= 1;
          if max_wake == 0 {
            return;
          }
        }
      }
    }
  }

  /// Wake the current timer owner (with rearm flag) so it shortens its sleep deadline,
  /// or wake the queue head to take over the timer role if none is assigned.
  pub(crate) fn collect_timer_wake(&mut self, out: &mut Vec<Waker>) {
    if let Some(t) = self.timer_ticket {
      let e = &mut self.entry_li[t as usize];
      if e.active {
        e.rearm = true;
        if let Some(w) = e.waker.take() {
          out.push(w);
        }
        return;
      }
      self.timer_ticket = None;
    }
    // Promote the highest-priority head waiter to drive the timer
    for bucket in &self.q_li {
      if let Some(idx) = bucket.head {
        let e = &mut self.entry_li[idx as usize];
        self.timer_ticket = Some(idx);
        e.timer_owner = true;
        e.rearm = true;
        if let Some(w) = e.waker.take() {
          out.push(w);
        }
        return;
      }
    }
  }

  /// Wake all active waiters matching `pred` (e.g. avoid now covers every alive slot).
  pub(crate) fn collect_wake_matching(
    &mut self,
    mut pred: impl FnMut(&SlotSet) -> bool,
    out: &mut Vec<Waker>,
  ) {
    for bucket in &self.q_li {
      let mut cur = bucket.head;
      while let Some(idx) = cur {
        let e = &mut self.entry_li[idx as usize];
        cur = e.next;
        if pred(&e.avoid)
          && let Some(w) = e.waker.take()
        {
          out.push(w);
        }
      }
    }
  }

  /// Wake all active waiters (e.g. when every slot transitions to Dead).
  pub(crate) fn collect_all_waker(&mut self, out: &mut Vec<Waker>) {
    for bucket in &self.q_li {
      let mut cur = bucket.head;
      while let Some(idx) = cur {
        let e = &mut self.entry_li[idx as usize];
        cur = e.next;
        if let Some(w) = e.waker.take() {
          out.push(w);
        }
      }
    }
  }

  fn link_back(&mut self, prio: Prio, idx: u32) {
    let bucket_idx = prio as usize;
    let tail = self.q_li[bucket_idx].tail;
    let e = &mut self.entry_li[idx as usize];
    e.prev = tail;
    e.next = None;
    match tail {
      Some(t) => self.entry_li[t as usize].next = Some(idx),
      None => self.q_li[bucket_idx].head = Some(idx),
    }
    self.q_li[bucket_idx].tail = Some(idx);
  }

  fn unlink(&mut self, prio: Prio, idx: u32) {
    let (prev, next) = {
      let e = &mut self.entry_li[idx as usize];
      (e.prev.take(), e.next.take())
    };
    let bucket_idx = prio as usize;
    match prev {
      Some(p) => self.entry_li[p as usize].next = next,
      None => self.q_li[bucket_idx].head = next,
    }
    match next {
      Some(n) => self.entry_li[n as usize].prev = prev,
      None => self.q_li[bucket_idx].tail = prev,
    }
  }
}
