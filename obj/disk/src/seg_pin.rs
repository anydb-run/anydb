//! Single-core per-segment reader reference-count table and async drain waiter.

use core::{
  cell::RefCell,
  fmt::{Debug, Formatter, Result as FmtResult},
};
use std::rc::Rc;

use hio_sync::Notify;
use ihash::{Entry, HashMap, HashMapExt};

#[derive(Debug)]
struct SegPinEntry {
  count: usize,
  notify: Rc<Notify>,
}

type SegPinKey = (u32, u64);

#[derive(Debug, Default)]
struct SegPinInner {
  by_gen: HashMap<SegPinKey, SegPinEntry>,
  by_seg: HashMap<u32, usize>,
}

fn increment_pin(inner: &mut SegPinInner, seg_id: u32, seg_gen: u64) {
  match inner.by_gen.entry((seg_id, seg_gen)) {
    Entry::Occupied(mut occ) => {
      let entry = occ.get_mut();
      entry.count = entry.count.saturating_add(1);
    }
    Entry::Vacant(vac) => {
      vac.insert(SegPinEntry {
        count: 1,
        notify: Rc::new(Notify::new()),
      });
    }
  }
  match inner.by_seg.entry(seg_id) {
    Entry::Occupied(mut occ) => {
      *occ.get_mut() = occ.get().saturating_add(1);
    }
    Entry::Vacant(vac) => {
      vac.insert(1);
    }
  }
}

/// Single-core (`!Send`) per-`(seg_id, seg_gen)` reader pin table for safe segment evacuation and reuse.
#[derive(Debug, Clone, Default)]
pub struct SegPinTable {
  inner: Rc<RefCell<SegPinInner>>,
}

impl SegPinTable {
  /// Creates an empty segment pin table.
  #[must_use]
  pub fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(SegPinInner {
        by_gen: HashMap::new(),
        by_seg: HashMap::new(),
      })),
    }
  }

  /// Acquires an RAII reader pin guard for `(seg_id, seg_gen)`, keeping that generation from draining until dropped.
  #[must_use = "dropping the guard immediately unpins the segment generation"]
  pub fn pin(&self, seg_id: u32, seg_gen: u64) -> SegPinGuard {
    increment_pin(&mut self.inner.borrow_mut(), seg_id, seg_gen);
    SegPinGuard {
      inner: Rc::clone(&self.inner),
      seg_id,
      seg_gen,
    }
  }

  /// Returns the current active reader pin count for `(seg_id, seg_gen)`.
  #[must_use]
  pub fn pin_count(&self, seg_id: u32, seg_gen: u64) -> usize {
    self
      .inner
      .borrow()
      .by_gen
      .get(&(seg_id, seg_gen))
      .map_or(0, |e| e.count)
  }

  /// Returns `true` if any generation of `seg_id` currently has an active reader pin.
  #[must_use]
  pub fn has_any_pin(&self, seg_id: u32) -> bool {
    self
      .inner
      .borrow()
      .by_seg
      .get(&seg_id)
      .copied()
      .unwrap_or(0)
      > 0
  }

  /// Resolves immediately if `(seg_id, seg_gen)` has no active pins, or awaits until its pin count reaches `0`.
  ///
  /// Cancellation-safe: dropping the returned future unlinks its waiter node cleanly without
  /// leaking state or losing wakeups for concurrent waiters.
  pub async fn wait_drained(&self, seg_id: u32, seg_gen: u64) {
    loop {
      let notify = {
        let inner = self.inner.borrow();
        let Some(entry) = inner.by_gen.get(&(seg_id, seg_gen)) else {
          return;
        };
        if entry.count == 0 {
          return;
        }
        Rc::clone(&entry.notify)
      };
      notify.notified().await;
    }
  }
}

/// RAII guard pinning one active reader on `(seg_id, seg_gen)`; decrements the pin count on drop.
pub struct SegPinGuard {
  inner: Rc<RefCell<SegPinInner>>,
  seg_id: u32,
  seg_gen: u64,
}

impl Clone for SegPinGuard {
  fn clone(&self) -> Self {
    increment_pin(&mut self.inner.borrow_mut(), self.seg_id, self.seg_gen);
    Self {
      inner: Rc::clone(&self.inner),
      seg_id: self.seg_id,
      seg_gen: self.seg_gen,
    }
  }
}

impl Debug for SegPinGuard {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("SegPinGuard")
      .field("seg_id", &self.seg_id)
      .field("seg_gen", &self.seg_gen)
      .finish()
  }
}

impl Drop for SegPinGuard {
  fn drop(&mut self) {
    let wake = {
      let mut inner = self.inner.borrow_mut();
      let mut decremented = false;
      let wake = if let Entry::Occupied(mut occ) = inner.by_gen.entry((self.seg_id, self.seg_gen)) {
        decremented = true;
        let entry = occ.get_mut();
        entry.count = entry.count.saturating_sub(1);
        if entry.count == 0 {
          Some(occ.remove().notify)
        } else {
          None
        }
      } else {
        None
      };
      if decremented && let Entry::Occupied(mut occ) = inner.by_seg.entry(self.seg_id) {
        let next = occ.get().saturating_sub(1);
        if next == 0 {
          occ.remove();
        } else {
          *occ.get_mut() = next;
        }
      }
      wake
    };
    if let Some(notify) = wake {
      notify.notify_waiter_li();
    }
  }
}
