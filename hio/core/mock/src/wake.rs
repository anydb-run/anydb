//! Cross-thread wake handle backed by the owning thread's unpark queue.

use std::{
  cell::{Cell, RefCell},
  thread::{self, Thread},
};

use hio_trait::{CoreId, IoResult, RemoteWake};
use ihash::{HashMap, HashMapExt};

/// Wake state recorded for one driver on its owning thread.
#[derive(Default)]
pub(crate) struct WakeRecord {
  pub(crate) wake_cnt: usize,
  pub(crate) last_core: Option<CoreId>,
}

thread_local! {
  /// Per-thread registry of drivers owned by this thread.
  static WAKE_MAP: RefCell<HashMap<u64, WakeRecord>> = RefCell::new(HashMap::new());
  /// Source of the next driver identifier on this thread.
  static NEXT_ID: Cell<u64> = const { Cell::new(1) };
}

/// Allocates a driver identifier that is unique on the calling thread.
pub(crate) fn next_driver_id() -> u64 {
  NEXT_ID.with(|next| {
    let id = next.get();
    next.set(id.wrapping_add(1));
    id
  })
}

/// Registers a driver in the calling thread's wake registry.
pub(crate) fn register(driver_id: u64) {
  WAKE_MAP.with(|map| {
    map.borrow_mut().insert(driver_id, WakeRecord::default());
  });
}

/// Removes a driver from the calling thread's wake registry.
pub(crate) fn unregister(driver_id: u64) {
  WAKE_MAP.with(|map| {
    map.borrow_mut().remove(&driver_id);
  });
}

/// Reads and resets the wake record of `driver_id`.
///
/// The count covers only same-thread wakes: a cross-thread [`MockWake::wake`]
/// runs on another thread, cannot touch this thread-local table, and only
/// unparks the owner loop without counting.
pub(crate) fn take_wake_record(driver_id: u64) -> (usize, Option<CoreId>) {
  WAKE_MAP.with(|map| {
    let mut map = map.borrow_mut();
    let Some(record) = map.get_mut(&driver_id) else {
      return (0, None);
    };
    let out = (record.wake_cnt, record.last_core);
    *record = WakeRecord::default();
    out
  })
}

/// Wake handle of one mock event loop.
#[derive(Debug, Clone)]
pub struct MockWake {
  driver_id: u64,
  owner_thread: Thread,
}

impl MockWake {
  /// Creates a handle owned by the calling thread.
  pub(crate) fn new(driver_id: u64, owner_thread: Thread) -> Self {
    Self {
      driver_id,
      owner_thread,
    }
  }

  /// Registers the wake locally and returns the core that raised it.
  fn record_local(&self, src_core: Option<CoreId>) {
    WAKE_MAP.with(|map| {
      let mut map = map.borrow_mut();
      // A wake that arrives after the driver was dropped must not resurrect a
      // registry entry, or the thread-local map would keep it until exit.
      let Some(record) = map.get_mut(&self.driver_id) else {
        return;
      };
      record.wake_cnt += 1;
      if let Some(core) = src_core {
        record.last_core = Some(core);
      }
    });
  }
}

impl RemoteWake for MockWake {
  fn wake(&self) -> IoResult<()> {
    if thread::current().id() == self.owner_thread.id() {
      self.record_local(None);
      return Ok(());
    }
    // A remote wake only unparks the owner loop: it cannot touch this
    // driver's thread-local table, so `take_wake_record` counts same-thread
    // wakes only.
    self.owner_thread.unpark();
    Ok(())
  }

  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    if thread::current().id() == self.owner_thread.id() {
      self.record_local(Some(src_core));
      return Ok(());
    }
    // Same as `wake`: a remote wake only unparks and is not counted.
    self.owner_thread.unpark();
    Ok(())
  }
}
