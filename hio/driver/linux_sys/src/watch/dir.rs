//! Public directory watch handle and async driver loop.

use std::{
  cell::Cell,
  future::{Future, poll_fn},
  mem,
  os::fd::{OwnedFd, RawFd},
  pin::pin,
  ptr,
  rc::Rc,
  task::Poll,
};

use hio_slab::wait::WaitId;
use hio_trait::{DirEvent, DirEventKind, IoError, IoResult, PathOwned, PathView, WatchFilter};

use super::mux::{CloseNotice, InotifyMux, WatchWaitGuard};

/// Directory watch registered on one shared [`InotifyMux`].
pub struct LinuxDirWatch {
  pub(super) mux: Rc<InotifyMux>,
  pub(super) id: u64,
  closed: Cell<bool>,
}

impl LinuxDirWatch {
  /// Wraps a newly registered watch identifier.
  #[inline]
  pub(super) fn new(mux: Rc<InotifyMux>, id: u64) -> Self {
    Self {
      mux,
      id,
      closed: Cell::new(false),
    }
  }

  /// Opens a standalone directory watch backed by its own `inotify` instance.
  pub fn open(path: PathView<'_>, filter: WatchFilter) -> IoResult<Self> {
    let mux = Rc::new(InotifyMux::open()?);
    mux.add_watch(path, filter)
  }

  /// Owning shared `inotify` multiplexer.
  #[inline]
  fn mux(&self) -> &Rc<InotifyMux> {
    &self.mux
  }

  /// Descriptor polled when this watch holds leadership.
  #[inline]
  pub fn fd_rc(&self) -> Rc<OwnedFd> {
    self.mux.fd_rc()
  }

  /// Whether this watch is registered on `mux`.
  ///
  /// A loop that owns one multiplexer registers it once, so it must tell its
  /// own watches apart from a standalone one opened outside it: the latter
  /// needs a registration that follows the watch's own lifetime.
  #[inline]
  pub fn shares_mux(&self, mux: &InotifyMux) -> bool {
    Rc::as_ptr(&self.mux) == ptr::from_ref(mux)
  }

  /// Raw descriptor of the underlying `inotify` instance.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.mux.raw_fd()
  }

  /// Whether the watch was closed, either by its owner or by the kernel.
  ///
  /// A watch the kernel removed itself (`IN_IGNORED`) no longer routes events,
  /// so it reports closed even though this handle never called [`Self::close`].
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.get() || !self.mux.state.borrow().watch_of.contains_key(&self.id)
  }

  /// Drains only events already routed to this handle without reading `inotify_fd`.
  pub(super) fn drain_queued_li(&self, out_li: &mut Vec<DirEvent>) -> IoResult<usize> {
    if self.closed.get() {
      return Err(IoError::closed());
    }
    let before = out_li.len();
    let mut state = self.mux.state.borrow_mut();
    let Some(entry) = state.watch_of.get_mut(&self.id) else {
      // The kernel removed the watch, so the handle is dead: reporting `EBADF`
      // keeps a drained-then-retried loop from spinning on an empty queue.
      return Err(IoError::closed());
    };
    if mem::take(&mut entry.overflow) {
      out_li.push(DirEvent {
        kind: DirEventKind::Overflow,
        name: PathOwned::default(),
      });
    } else {
      let queue = mem::take(&mut entry.queue);
      state.queued -= queue.len();
      out_li.extend(queue);
    }
    Ok(out_li.len() - before)
  }

  /// Pumps `inotify_fd` (when called by the active poller or when idle) and drains
  /// queued events routed to this handle.
  pub(super) fn pump_and_drain(&self, out_li: &mut Vec<DirEvent>) -> IoResult<usize> {
    if self.closed.get() {
      return Err(IoError::closed());
    }
    self.mux.pump_nonblocking()?;
    self.drain_queued_li(out_li)
  }

  /// Drains queued events routed to this handle into `out_li`, reporting how many arrived.
  pub fn drain_event_li(&self, out_li: &mut Vec<DirEvent>) -> IoResult<usize> {
    let n = self.drain_queued_li(out_li)?;
    if n > 0 || self.mux.is_poll_active() {
      return Ok(n);
    }
    self.pump_and_drain(out_li)
  }

  /// Parks until an event reaches this handle, it closes, or poller leadership
  /// opens, releasing the registration before returning.
  ///
  /// A caller that may take the pollership should use the internal
  /// `Self::wait_ready_guard` instead, so the registration outlives the ready
  /// signal until the poller is actually claimed.
  pub async fn wait_ready(&self) -> IoResult<()> {
    drop(self.wait_ready_guard().await?);
    Ok(())
  }

  /// Parks until an event reaches this handle, it closes, or poller leadership
  /// opens, returning the registration guard.
  ///
  /// The caller keeps the guard until it claims the pollership or returns. That
  /// keeps the outstanding offer named by this wait, so an offer received but
  /// not taken over is forwarded when the guard drops.
  pub(super) async fn wait_ready_guard(&self) -> IoResult<WatchWaitGuard<'_>> {
    let mut guard = WatchWaitGuard {
      mux: &self.mux,
      id: self.id,
      wait: WaitId::None,
    };
    poll_fn(|cx| {
      if self.closed.get() {
        return Poll::Ready(Err(IoError::closed()));
      }
      let (ready, stale) = {
        let mut state = self.mux.state.borrow_mut();
        let poll_active = state.poll_active;
        let Some(entry) = state.watch_of.get_mut(&self.id) else {
          return Poll::Ready(Err(IoError::closed()));
        };
        let ready = entry.overflow || !entry.queue.is_empty() || !poll_active;
        if ready {
          (true, None)
        } else {
          // Refresh only this wait's registration; two waits on one entry never
          // overwrite each other, and a changed waker is left for a drop after
          // the mux borrow ends.
          let (id, stale) = entry.wait.park(guard.wait, cx.waker());
          guard.wait = id;
          (false, stale)
        }
      };
      // The replaced waker leaves the borrow before it drops, so a destructor
      // that re-enters the mux never observes a borrowed state.
      drop(stale);
      if ready {
        Poll::Ready(Ok(()))
      } else {
        Poll::Pending
      }
    })
    .await?;
    Ok(guard)
  }

  /// Parks on `poll_readable` until it reports readiness or this handle closes.
  ///
  /// The active poller owns the kernel wait instead of a `WaitSet`
  /// registration, so it records a close notice that `InotifyMux::remove_watch`
  /// wakes when this very handle closes. Both exits drop the readable future,
  /// and its close notice, before the caller releases the pollership.
  async fn poll_until_closed<F, Fut>(&self, poll_readable: &mut F) -> IoResult<()>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = IoResult<()>>,
  {
    let notice = CloseNotice {
      mux: &self.mux,
      id: self.id,
    };
    let mut readable = pin!(poll_readable());
    poll_fn(|cx| {
      if self.is_closed() {
        return Poll::Ready(Err(IoError::closed()));
      }
      // A new task waker must replace the parked one; an unchanged waker needs
      // no new registration.
      notice.arm(cx.waker());
      readable.as_mut().poll(cx)
    })
    .await
  }

  /// Removes the kernel watch (if last on its `wd`) and marks the handle closed.
  pub fn close(&self) {
    if self.closed.replace(true) {
      return;
    }
    self.mux.remove_watch(self.id);
  }
}

impl Drop for LinuxDirWatch {
  fn drop(&mut self) {
    self.close();
  }
}

/// Shared driver loop for `dir_watch_next` over an [`InotifyMux`].
pub async fn drive_dir_watch<F, Fut>(
  watch: &LinuxDirWatch,
  out_li: &mut Vec<DirEvent>,
  mut poll_readable: F,
) -> IoResult<usize>
where
  F: FnMut() -> Fut,
  Fut: Future<Output = IoResult<()>>,
{
  // Registration held while leadership is open, until this call actually
  // claims the poller or returns. Dropping it unclaimed forwards an outstanding
  // offer, so a ready signal that never takes over cannot strand a sibling.
  let mut wait_guard = None;
  loop {
    // Take the held registration out so it stays live until this turn either
    // claims the poller or returns.
    let held = wait_guard.take();
    let n = watch.drain_queued_li(out_li)?;
    if n != 0 {
      return Ok(n);
    }
    if watch.is_closed() {
      return Err(IoError::closed());
    }
    if let Some(poller) = watch.mux().try_claim_poller() {
      // Claiming consumed the offer, so the registration has nothing to hand on.
      drop(held);
      // Only the poller holding `poll_active = true` may read `inotify_fd`, so
      // sibling watches never drain the fd out from under `poll_readable().await`.
      if watch.mux.pump_nonblocking()? {
        // The descriptor may still be readable. Yield once, then retry without
        // waiting for another edge. Keep the queue intact across cancellation.
        let mut yielded = false;
        poll_fn(|cx| {
          if mem::replace(&mut yielded, true) {
            Poll::Ready(())
          } else {
            cx.waker().wake_by_ref();
            Poll::Pending
          }
        })
        .await;
      } else {
        let n = watch.drain_queued_li(out_li)?;
        if n != 0 {
          return Ok(n);
        }
        watch.poll_until_closed(&mut poll_readable).await?;
      }
      drop(poller);
    } else {
      // Leadership is held elsewhere, so the previous registration cannot claim
      // it and leaves before this turn parks again.
      drop(held);
      wait_guard = Some(watch.wait_ready_guard().await?);
    }
  }
}
