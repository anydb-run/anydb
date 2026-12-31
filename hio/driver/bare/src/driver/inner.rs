//! Shared state of one driver.

use alloc::{collections::VecDeque, sync::Arc, vec::Vec};
use core::{
  cell::{Cell, RefCell},
  task::Waker,
};

use hio_trait::{CoreId, DriverCfg};

#[cfg(feature = "signal")]
use super::core::BareDriver;
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
use super::slot::BareSlotTable;
use super::{
  item::{BareQueue, BareSubmitItem},
  wake::WakeCounter,
};
#[cfg(any(
  feature = "fs",
  feature = "watch",
  feature = "shm",
  feature = "proc",
  feature = "tty",
  feature = "signal"
))]
use crate::hook::BareExtHook;
use crate::hook::BarePlatHook;
#[cfg(feature = "signal")]
use crate::signal::BareSignalState;
#[cfg(feature = "tty")]
use crate::tty::BareTtyState;
#[cfg(feature = "watch")]
use crate::{mount::BareMountState, watch::BareWatchState};

/// Staged and board-owned descriptor queues of one driver.
///
/// Each device class owns one ring: `buf[i][..boundary[i]]` already reached the
/// board and `buf[i][boundary[i]..]` is still staged. Handing a batch over only
/// advances the boundary, so a flush never moves the entries left behind.
///
/// The rings share one cell so a cancellation borrows the driver state once and
/// scans each class once, instead of taking the same cell four times.
pub(super) struct BareQueues {
  /// `BareQueue::Blk` / `BareQueue::Net` ring, indexed by the discriminant.
  buf: [VecDeque<BareSubmitItem>; 2],
  /// Entries in `buf[i][..boundary[i]]` already reached the board.
  boundary: [usize; 2],
}

impl BareQueues {
  pub(super) const fn new() -> Self {
    Self {
      buf: [VecDeque::new(), VecDeque::new()],
      boundary: [0; 2],
    }
  }

  /// Pushes one descriptor onto the stage queue of its device class.
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  pub(super) fn push(&mut self, queue: BareQueue, item: BareSubmitItem) {
    self.buf[queue as usize].push_back(item);
  }

  /// Hands up to `cap` staged entries of `queue` to the board.
  ///
  /// `submit_all` ignores the cap, matching the configured board contract.
  pub(super) fn flush(&mut self, queue: BareQueue, cap: usize, submit_all: bool) -> usize {
    let idx = queue as usize;
    let staged = self.buf[idx].len() - self.boundary[idx];
    let take = if submit_all { staged } else { staged.min(cap) };
    self.boundary[idx] += take;
    take
  }

  /// Copies up to `out_li.len()` board-owned entries of `queue` out of the ring.
  pub(super) fn drain(&mut self, queue: BareQueue, out_li: &mut [BareSubmitItem]) -> usize {
    let idx = queue as usize;
    let n = self.boundary[idx].min(out_li.len());
    for (done, dst) in out_li[..n].iter_mut().enumerate() {
      // The boundary proves this many entries are at the front of the ring.
      let Some(item) = self.buf[idx].pop_front() else {
        self.boundary[idx] -= done;
        return done;
      };
      *dst = item;
    }
    self.boundary[idx] -= n;
    n
  }

  /// Removes every descriptor of `key` and reports whether one was queued.
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  pub(super) fn remove_slot(&mut self, key: u64) -> bool {
    let mut found = false;
    for idx in 0..self.buf.len() {
      let boundary = self.boundary[idx];
      let mut pos = 0;
      let mut removed_before = 0;
      self.buf[idx].retain(|item| {
        let keep = item.slot_key != key;
        if !keep {
          found = true;
          if pos < boundary {
            removed_before += 1;
          }
        }
        pos += 1;
        keep
      });
      self.boundary[idx] = boundary - removed_before;
      // A slot names exactly one queue, so the other class holds no entry.
      if found {
        break;
      }
    }
    found
  }

  /// Number of descriptors still staged by the runtime.
  pub(super) fn stage_cnt(&self) -> usize {
    (0..self.buf.len())
      .map(|idx| self.buf[idx].len() - self.boundary[idx])
      .sum()
  }

  /// Number of descriptors already owned by the board.
  pub(super) fn submit_cnt(&self) -> usize {
    self.boundary.iter().sum()
  }
}

/// Shared state of one driver.
pub(crate) struct BareInner {
  pub(super) hook: Arc<dyn BarePlatHook>,
  pub(super) core: CoreId,
  pub(super) cfg: DriverCfg,
  /// Domain hooks mounted by the board after construction.
  #[cfg(any(
    feature = "fs",
    feature = "watch",
    feature = "shm",
    feature = "proc",
    feature = "tty",
    feature = "signal"
  ))]
  pub(super) ext: Cell<BareExtHook>,
  /// Identity of this driver, compared by mount and signal handles.
  #[cfg(any(feature = "watch", feature = "signal"))]
  pub(super) id: u64,
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  pub(super) slot: RefCell<BareSlotTable>,
  pub(super) queue: RefCell<BareQueues>,
  pub(super) wake: Arc<WakeCounter>,
  pub(super) stale_cnt: Cell<usize>,
  pub(super) orphan_cnt: Cell<usize>,
  #[cfg(feature = "watch")]
  pub(crate) watch: RefCell<BareWatchState>,
  #[cfg(feature = "watch")]
  pub(super) mount: RefCell<BareMountState>,
  #[cfg(feature = "tty")]
  pub(super) tty_event: RefCell<BareTtyState>,
  #[cfg(feature = "signal")]
  pub(super) signal_event: RefCell<BareSignalState>,
  /// Waker scratch reused by completion reaping and signal delivery, so a
  /// steady-state turn allocates nothing.
  pub(crate) waker_buf: RefCell<Vec<Waker>>,
}

impl BareInner {
  /// Mount-watch state of the driver that owns this inner.
  #[cfg(feature = "watch")]
  #[inline]
  pub(crate) fn mount_state(&self) -> &RefCell<BareMountState> {
    &self.mount
  }

  /// Signal event state of the driver that owns this inner.
  #[cfg(feature = "signal")]
  #[inline]
  pub(crate) fn signal_state(&self) -> &RefCell<BareSignalState> {
    &self.signal_event
  }

  /// Takes the loop waker scratch, leaving an empty buffer behind.
  #[inline]
  pub(crate) fn take_waker_buf(&self) -> Vec<Waker> {
    self.waker_buf.take()
  }

  /// Returns an emptied waker scratch to the loop; the slot always holds a
  /// cleared scratch buffer.
  #[inline]
  pub(crate) fn recycle_waker_buf(&self, mut buf: Vec<Waker>) {
    buf.clear();
    *self.waker_buf.borrow_mut() = buf;
  }
}

#[cfg(feature = "signal")]
impl BareDriver {
  /// Takes the loop waker scratch, leaving an empty buffer behind.
  #[inline]
  pub(crate) fn take_waker_buf(&self) -> Vec<Waker> {
    self.inner.take_waker_buf()
  }

  /// Returns an emptied waker scratch to the loop.
  #[inline]
  pub(crate) fn recycle_waker_buf(&self, buf: Vec<Waker>) {
    self.inner.recycle_waker_buf(buf);
  }
}
