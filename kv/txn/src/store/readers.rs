//! Per-store snapshot lifetimes. These observations never authorize shard-wide reclamation.

use core::cell::RefCell;
use std::{collections::BTreeMap, rc::Rc};

use hlc_clock::HlcTs;

#[derive(Default)]
pub(super) struct Readers {
  by_ts: RefCell<BTreeMap<HlcTs, usize>>,
}

impl Readers {
  pub(super) fn pin(self: &Rc<Self>, ts: HlcTs) -> ReadPin {
    *self.by_ts.borrow_mut().entry(ts).or_default() += 1;
    ReadPin {
      readers: Rc::clone(self),
      ts,
    }
  }

  pub(super) fn oldest(&self) -> Option<HlcTs> {
    self.by_ts.borrow().first_key_value().map(|(&ts, _)| ts)
  }
}

pub(super) struct ReadPin {
  readers: Rc<Readers>,
  pub(super) ts: HlcTs,
}

impl Drop for ReadPin {
  fn drop(&mut self) {
    let mut by_ts = self.readers.by_ts.borrow_mut();
    if let Some(count) = by_ts.get_mut(&self.ts) {
      *count -= 1;
      if *count == 0 {
        by_ts.remove(&self.ts);
      }
    }
  }
}
