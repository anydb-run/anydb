//! In-process reference counts of active replica readers and staging receivers.
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

struct TrackerState {
  readers: BTreeMap<u64, usize>,
  staging: BTreeMap<u64, usize>,
}

/// In-process reference counts of active readers and staging receivers per generation.
#[derive(Clone)]
pub struct GenerationTracker {
  inner: Rc<RefCell<TrackerState>>,
}

impl Default for GenerationTracker {
  fn default() -> Self {
    Self::new()
  }
}

impl GenerationTracker {
  /// Creates an empty tracker.
  pub fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(TrackerState {
        readers: BTreeMap::new(),
        staging: BTreeMap::new(),
      })),
    }
  }

  /// Registers one active reader of `generation` until the returned guard drops.
  pub fn acquire_reader(&self, generation: u64) -> ReaderGuard {
    increment(&mut self.inner.borrow_mut().readers, generation);
    ReaderGuard {
      tracker: self.clone(),
      generation,
      staging: false,
    }
  }

  /// Registers one active staging receiver of `generation` until the guard drops.
  pub fn acquire_staging(&self, generation: u64) -> ReaderGuard {
    increment(&mut self.inner.borrow_mut().staging, generation);
    ReaderGuard {
      tracker: self.clone(),
      generation,
      staging: true,
    }
  }

  /// Active reader count of one generation.
  pub fn reader_count(&self, generation: u64) -> usize {
    self
      .inner
      .borrow()
      .readers
      .get(&generation)
      .copied()
      .unwrap_or(0)
  }

  /// Active staging receiver count of one generation.
  pub fn staging_count(&self, generation: u64) -> usize {
    self
      .inner
      .borrow()
      .staging
      .get(&generation)
      .copied()
      .unwrap_or(0)
  }
}

/// Alias for callers that name the tracker by its reader role.
pub type ReaderTracker = GenerationTracker;

/// Guard that releases one reader or staging reference on drop.
pub struct ReaderGuard {
  tracker: GenerationTracker,
  generation: u64,
  staging: bool,
}

impl ReaderGuard {
  /// Generation this guard pins.
  #[inline]
  pub const fn generation(&self) -> u64 {
    self.generation
  }
}

impl Drop for ReaderGuard {
  fn drop(&mut self) {
    let mut state = self.tracker.inner.borrow_mut();
    let map = if self.staging {
      &mut state.staging
    } else {
      &mut state.readers
    };
    decrement(map, self.generation);
  }
}

fn increment(map: &mut BTreeMap<u64, usize>, generation: u64) {
  let count = map.entry(generation).or_insert(0);
  *count = count.saturating_add(1);
}

fn decrement(map: &mut BTreeMap<u64, usize>, generation: u64) {
  let count = map.get(&generation).copied().unwrap_or(0);
  if count <= 1 {
    map.remove(&generation);
  } else {
    map.insert(generation, count - 1);
  }
}
