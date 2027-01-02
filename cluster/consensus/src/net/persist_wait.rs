//! RAII permit, waiter, and unpersisted-slot tracking guards for persistence jobs.

use std::{
  cell::{Cell, RefCell},
  pin::pin,
  rc::Rc,
};

use hio_sync::{Notify, Semaphore};
use ihash::HashMap;
use quepaxa_io::{PersistRecord, Slot};

use crate::error::DriverResult;

pub(super) struct PersistPermit {
  sem: Rc<Semaphore>,
  cnt: usize,
}

impl PersistPermit {
  pub(super) fn new(sem: Rc<Semaphore>, cnt: usize) -> Self {
    Self { sem, cnt }
  }
}

impl Drop for PersistPermit {
  fn drop(&mut self) {
    if self.cnt > 0 {
      self.sem.add_permit(self.cnt);
    }
  }
}

struct PersistWaiterInner {
  done: RefCell<Option<DriverResult<()>>>,
  notify: Notify,
  pending_waiters: Rc<Cell<usize>>,
  finished: Cell<bool>,
}

impl Drop for PersistWaiterInner {
  fn drop(&mut self) {
    if !self.finished.get() {
      self.finished.set(true);
      let cur = self.pending_waiters.get();
      self.pending_waiters.set(cur.saturating_sub(1));
    }
  }
}

#[derive(Clone)]
pub(super) struct PersistWaiter(Rc<PersistWaiterInner>);

impl PersistWaiter {
  pub(super) fn new(pending_waiters: &Rc<Cell<usize>>) -> Self {
    pending_waiters.set(pending_waiters.get().saturating_add(1));
    Self(Rc::new(PersistWaiterInner {
      done: RefCell::new(None),
      notify: Notify::new(),
      pending_waiters: Rc::clone(pending_waiters),
      finished: Cell::new(false),
    }))
  }

  pub(super) fn finish(&self, res: DriverResult<()>) {
    if !self.0.finished.replace(true) {
      let cur = self.0.pending_waiters.get();
      self.0.pending_waiters.set(cur.saturating_sub(1));
    }
    let mut done = self.0.done.borrow_mut();
    if done.is_none() {
      *done = Some(res);
    }
    drop(done);
    self.0.notify.notify_waiter_li();
  }

  pub(super) async fn wait(&self) -> DriverResult<()> {
    loop {
      if let Some(res) = self.0.done.borrow().clone() {
        return res;
      }
      let mut fut = pin!(self.0.notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }
}

pub(super) struct UnpersistedSlotsGuard {
  map: Rc<RefCell<HashMap<Slot, usize>>>,
  slots: Vec<Slot>,
}

impl UnpersistedSlotsGuard {
  pub(super) fn track(
    map: &Rc<RefCell<HashMap<Slot, usize>>>,
    records: &[PersistRecord],
  ) -> Option<Self> {
    let mut slots = Vec::new();
    for rec in records {
      if let PersistRecord::Register { slot, .. } | PersistRecord::Decided { slot, .. } = rec
        && !slots.contains(slot)
      {
        slots.push(*slot);
      }
    }
    if slots.is_empty() {
      return None;
    }
    {
      let mut guard = map.borrow_mut();
      for &slot in &slots {
        *guard.entry(slot).or_insert(0) += 1;
      }
    }
    Some(Self {
      map: Rc::clone(map),
      slots,
    })
  }
}

impl Drop for UnpersistedSlotsGuard {
  fn drop(&mut self) {
    if self.slots.is_empty() {
      return;
    }
    let mut map = self.map.borrow_mut();
    for slot in self.slots.drain(..) {
      if let Some(cnt) = map.get_mut(&slot) {
        if *cnt <= 1 {
          map.remove(&slot);
        } else {
          *cnt -= 1;
        }
      }
    }
  }
}
