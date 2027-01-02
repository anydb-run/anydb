//! Generation-fenced singleflight tracking for [`super::HybridCache`].

use core::cell::RefCell;
use std::rc::Rc;

use ihash::{HashMap, HashMapExt};

use super::types::{CacheBytes, HybridLoadErr};
use crate::{key::BlockKey, policy::CacheHint};

pub(super) type FlightKey = (BlockKey, u64);
pub(super) type FlightSlot = Rc<RefCell<Option<Result<CacheBytes, HybridLoadErr>>>>;

pub(super) struct ActiveFlight {
  pub(super) slot: FlightSlot,
  pub(super) invalidated: bool,
  pub(super) cache_hint: Option<CacheHint>,
}

pub(super) struct KeyFlightState {
  pub(super) cur_gen: u64,
  pub(super) active_cnt: usize,
}

pub(super) struct FlightState {
  pub(super) key_flights: HashMap<BlockKey, KeyFlightState>,
  pub(super) active_flights: HashMap<FlightKey, ActiveFlight>,
  pub(super) next_gen: u64,
}

impl FlightState {
  pub(super) fn new() -> Self {
    Self {
      key_flights: HashMap::new(),
      active_flights: HashMap::new(),
      next_gen: 0,
    }
  }

  pub(super) fn bump_gen(&mut self, key: BlockKey) {
    let next = self.next_gen.wrapping_add(1).max(1);
    if let Some(kf) = self.key_flights.get_mut(&key) {
      let old_gen = kf.cur_gen;
      kf.cur_gen = next;
      self.next_gen = next;
      if let Some(entry) = self.active_flights.get_mut(&(key, old_gen)) {
        entry.invalidated = true;
      }
    }
  }
}

pub(super) struct FlightActiveGuard<'a> {
  pub(super) state: &'a RefCell<FlightState>,
  pub(super) flight_key: FlightKey,
}

impl Drop for FlightActiveGuard<'_> {
  fn drop(&mut self) {
    let mut fs = self.state.borrow_mut();
    fs.active_flights.remove(&self.flight_key);
    let remove_kf = if let Some(kf) = fs.key_flights.get_mut(&self.flight_key.0) {
      kf.active_cnt = kf.active_cnt.saturating_sub(1);
      kf.active_cnt == 0
    } else {
      false
    };
    if remove_kf {
      fs.key_flights.remove(&self.flight_key.0);
    }
  }
}
