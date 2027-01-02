//! Idle reclaim hook trimming `CatalogCache` payload entries and secondary indexes.

use std::{cell::RefCell, rc::Weak};

use hio_trait::ReclaimHook;

use super::PayloadCache;

struct PayloadReclaimHook {
  payload: Weak<RefCell<Option<Box<PayloadCache>>>>,
}

impl ReclaimHook for PayloadReclaimHook {
  fn on_reclaim(&self, _now_ns: u64) {
    let Some(slot) = self.payload.upgrade() else {
      return;
    };
    let Ok(slot_ref) = slot.try_borrow() else {
      return;
    };
    let Some(p) = slot_ref.as_deref() else {
      return;
    };
    let evicted = {
      let mut entry = p.entry.borrow_mut();
      let target = entry.max_entry() / 2;
      let evicted = entry.trim_to_len(target);
      if entry.is_empty() {
        entry.shrink_to_fit();
      }
      evicted
    };
    let mut idx = p.entry_idx.borrow_mut();
    for (key, ..) in evicted {
      idx.untrack(key);
    }
  }

  fn has_reclaim(&self) -> bool {
    let Some(slot) = self.payload.upgrade() else {
      return false;
    };
    let Ok(slot_ref) = slot.try_borrow() else {
      return false;
    };
    slot_ref
      .as_deref()
      .is_some_and(|p| !p.entry.borrow().is_empty())
  }

  fn is_alive(&self) -> bool {
    self.payload.strong_count() > 0
  }
}

/// Builds the idle reclaim hook that also untracks evicted catalog keys.
pub(super) fn make_reclaim(payload: Weak<RefCell<Option<Box<PayloadCache>>>>) -> impl ReclaimHook {
  PayloadReclaimHook { payload }
}
