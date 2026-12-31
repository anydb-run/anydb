//! Mount-table snapshot and hotplug watch over a board volume hook.
//!
//! The board seeds the snapshot from its read-only mount layer and forwards
//! every volume hotplug notification through [`BareDriver::inject_mount_event`].
//! The driver updates the snapshot and wakes the task waiting on each watch.
//! Events are latched per watch; when a watch falls more than
//! [`BARE_MOUNT_EVENT_MAX`] events behind, its queue is replaced by one
//! [`MountEventKind::Overflow`] record and the caller re-reads
//! [`MountWatchDriver::mount_list`].
//!
//! A watch handle carries the identity of its owner, so presenting it to a
//! second driver is rejected instead of touching an unrelated slot.

use alloc::{rc::Weak, vec::Vec};
use core::{
  cell::Cell,
  fmt,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use hio_slab::wait::WaitId;
use hio_trait::{IoResult, MountEvent, MountEventKind, MountWatchDriver, overflow_event};

use crate::{
  driver::{BareDriver, BareInner},
  error::BareError,
  event_queue::EventQueue,
};

/// Pending events one watch keeps before it collapses into an overflow record.
const BARE_MOUNT_EVENT_MAX: usize = 8;

/// Open watches, latched events and the current snapshot of one driver.
pub(crate) struct BareMountState {
  event_q: EventQueue<MountEvent>,
  mount_li: Vec<MountEvent>,
  seeded: bool,
}

impl BareMountState {
  pub(crate) fn new() -> Self {
    Self {
      event_q: EventQueue::new(),
      mount_li: Vec::new(),
      seeded: false,
    }
  }

  fn is_seeded(&self) -> bool {
    self.seeded
  }

  /// Number of watches currently open on this driver.
  fn watch_cnt(&self) -> usize {
    self.event_q.slot_cnt()
  }

  /// Replaces the snapshot and reports the previous one for the caller to drop
  /// after the borrow ends.
  fn replace_mount_li(&mut self, mount_li: Vec<MountEvent>) -> Vec<MountEvent> {
    self.seeded = true;
    mem::replace(&mut self.mount_li, mount_li)
  }

  fn mount_li(&self) -> Vec<MountEvent> {
    self.mount_li.clone()
  }

  fn open(&mut self) -> u64 {
    self.event_q.open()
  }

  fn has_watch(&self, id: u64) -> bool {
    self.event_q.is_live(id)
  }

  /// Releases one watch and reports its latched events and registered wakers so
  /// the caller handles them after the borrow ends.
  fn close(&mut self, id: u64) -> (Vec<MountEvent>, Vec<Waker>) {
    self.event_q.close(id)
  }

  fn take_event_li(&mut self, id: u64, out_li: &mut Vec<MountEvent>) -> usize {
    self.event_q.drain(id, out_li)
  }

  fn park(&mut self, id: u64, wait_id: WaitId, waker: &Waker) -> (WaitId, Option<Waker>) {
    self.event_q.park(id, wait_id, waker)
  }

  fn cancel(&mut self, id: u64, wait_id: WaitId) -> Option<Waker> {
    self.event_q.cancel(id, wait_id)
  }

  /// Applies `event` to the snapshot and queues it on every open watch.
  ///
  /// Returns the wakers to raise and the payloads the caller must drop after
  /// the state borrow ends.
  fn push_event(&mut self, event: MountEvent) -> (Vec<Waker>, Vec<MountEvent>) {
    self.apply_snapshot(&event);
    let overflow = overflow_event();
    self
      .event_q
      .push_collapse_all(&event, BARE_MOUNT_EVENT_MAX, &overflow)
  }

  fn apply_snapshot(&mut self, event: &MountEvent) {
    match event.kind {
      MountEventKind::Mounted => {
        if let Some(cur) = self
          .mount_li
          .iter_mut()
          .find(|cur| cur.mount_point == event.mount_point)
        {
          *cur = event.clone();
        } else {
          self.mount_li.push(event.clone());
        }
      }
      MountEventKind::Remounted => {
        if let Some(cur) = self
          .mount_li
          .iter_mut()
          .find(|cur| cur.mount_point == event.mount_point)
        {
          let mut snap = event.clone();
          snap.kind = MountEventKind::Mounted;
          *cur = snap;
        }
      }
      MountEventKind::Unmounted => {
        self
          .mount_li
          .retain(|cur| cur.mount_point != event.mount_point);
      }
      MountEventKind::Overflow => {}
    }
  }
}

/// Handle of one mount watch owned by a driver.
///
/// The handle keeps only a weak reference to its owner, so dropping it without
/// [`MountWatchDriver::mount_watch_close`] still releases the watch slot, and a
/// handle rejected by a foreign driver releases the slot of the driver that
/// created it.
pub struct BareMountWatch {
  id: u64,
  driver_id: u64,
  owner: Weak<BareInner>,
  /// Set once the slot has been released, so an explicit close followed by the
  /// destructor releases it exactly once.
  closed: Cell<bool>,
}

impl BareMountWatch {
  /// Identifier the driver uses to index the watch.
  #[inline]
  pub fn id(&self) -> u64 {
    self.id
  }

  /// Releases the watch slot when the owner is still alive.
  ///
  /// The latched events and the registered wakers are moved out of the state
  /// borrow and dropped only after it ends, so a destructor cannot re-enter the
  /// borrowed mount state.
  fn release(&self) {
    if self.closed.replace(true) {
      return;
    }
    let Some(inner) = self.owner.upgrade() else {
      return;
    };
    let (event_li, waker_li) = inner.mount_state().borrow_mut().close(self.id);
    drop(event_li);
    for waker in waker_li {
      waker.wake();
    }
  }
}

impl fmt::Debug for BareMountWatch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BareMountWatch")
      .field("id", &self.id)
      .field("driver_id", &self.driver_id)
      .finish()
  }
}

impl Drop for BareMountWatch {
  fn drop(&mut self) {
    self.release();
  }
}

impl BareDriver {
  /// Number of mount watches currently open on this driver.
  ///
  /// The count returns to zero once every handle has been closed or dropped,
  /// which lets a board assert that it leaks no watch slot.
  #[inline]
  pub fn mount_watch_cnt(&self) -> usize {
    self.mount_state().borrow().watch_cnt()
  }

  /// Seeds the snapshot from the mounted volume hook when it is still empty.
  pub(crate) fn ensure_mount_seed(&self) -> IoResult<()> {
    if self.mount_state().borrow().is_seeded() {
      return Ok(());
    }
    let Some(hook) = self.ext_hook().blk_vol else {
      return Err(BareError::Unsupported.into());
    };
    let mut mount_li = Vec::new();
    hook.mount_list(&mut mount_li)?;
    let old = self.mount_state().borrow_mut().replace_mount_li(mount_li);
    drop(old);
    Ok(())
  }

  /// Applies one hotplug notification, updates the snapshot and wakes waiters.
  ///
  /// The board calls this on the loop thread after it drained a volume device
  /// notification; an interrupt handler must only raise the driver wake.
  ///
  /// Before the first call, [`MountWatchDriver::mount_list`] is the
  /// authoritative baseline: it seeds the snapshot from
  /// [`BareBlkVolumeHook::mount_list`](crate::BareBlkVolumeHook::mount_list),
  /// and a notification the board observed before that seed is described by the
  /// seed instead of being replayed through this method.
  pub fn inject_mount_event(&self, event: MountEvent) {
    let (waker_li, drop_li) = self.mount_state().borrow_mut().push_event(event);
    drop(drop_li);
    for waker in waker_li {
      waker.wake();
    }
  }

  fn poll_mount(
    &self,
    watch: &BareMountWatch,
    out_li: &mut Vec<MountEvent>,
    wait_id: &mut WaitId,
    waker: &Waker,
  ) -> Poll<IoResult<usize>> {
    if watch.driver_id != self.id() {
      *wait_id = WaitId::None;
      return Poll::Ready(Err(BareError::InvalidInput.into()));
    }
    let (poll, stale) = {
      let mut state = self.mount_state().borrow_mut();
      if !state.has_watch(watch.id) {
        *wait_id = WaitId::None;
        (Poll::Ready(Err(BareError::Closed.into())), None)
      } else {
        let n = state.take_event_li(watch.id, out_li);
        if n > 0 {
          *wait_id = WaitId::None;
          (Poll::Ready(Ok(n)), None)
        } else {
          let (next, stale) = state.park(watch.id, *wait_id, waker);
          *wait_id = next;
          (Poll::Pending, stale)
        }
      }
    };
    drop(stale);
    poll
  }
}

/// Future returned by [`MountWatchDriver::mount_watch_next`].
struct BareMountNext<'a> {
  driver: &'a BareDriver,
  watch: &'a BareMountWatch,
  out_li: &'a mut Vec<MountEvent>,
  wait_id: WaitId,
}

impl<'a> BareMountNext<'a> {
  fn new(
    driver: &'a BareDriver,
    watch: &'a BareMountWatch,
    out_li: &'a mut Vec<MountEvent>,
  ) -> Self {
    Self {
      driver,
      watch,
      out_li,
      wait_id: WaitId::None,
    }
  }
}

impl Future for BareMountNext<'_> {
  type Output = IoResult<usize>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    this
      .driver
      .poll_mount(this.watch, this.out_li, &mut this.wait_id, cx.waker())
  }
}

impl Drop for BareMountNext<'_> {
  fn drop(&mut self) {
    let cur = mem::replace(&mut self.wait_id, WaitId::None);
    if matches!(cur, WaitId::None) {
      return;
    }
    let stale = {
      let mut state = self.driver.mount_state().borrow_mut();
      state.cancel(self.watch.id, cur)
    };
    drop(stale);
  }
}

impl MountWatchDriver for BareDriver {
  type MountWatch = BareMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    self.ensure_mount_seed()?;
    let id = self.mount_state().borrow_mut().open();
    Ok(BareMountWatch {
      id,
      driver_id: self.id(),
      owner: self.inner_weak(),
      closed: Cell::new(false),
    })
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    BareMountNext::new(self, watch, out_li).await
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    if watch.driver_id != self.id() {
      // The handle still owns a slot of the driver that created it, so its
      // destructor releases that slot even though this driver refuses it.
      return Err(BareError::InvalidInput.into());
    }
    watch.closed.set(true);
    let (event_li, waker_li) = self.mount_state().borrow_mut().close(watch.id);
    drop(event_li);
    for waker in waker_li {
      waker.wake();
    }
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    self.ensure_mount_seed()?;
    Ok(self.mount_state().borrow().mount_li())
  }
}
