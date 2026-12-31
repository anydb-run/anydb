//! Drop guards releasing cancelled `kqueue` directory, process and raw watches.

use std::{os::fd::RawFd, rc::Rc, task::Waker};

use hio_slab::wait::WaitId;
use libc::{EV_DELETE, EV_UDATA_SPECIFIC, EVFILT_PROC, EVFILT_READ, EVFILT_WRITE, kevent64_s};

use super::state::{WatchKind, kind_wakers};
use crate::kqueue::{EMPTY_EVENT, MacDriver, defer_watch_close};

/// Clears the waker of a cancelled [`WatchDriver::dir_watch_next`](hio_trait::WatchDriver::dir_watch_next) call.
pub(super) struct DirWaitGuard<'a> {
  pub(super) driver: &'a MacDriver,
  pub(super) token: u64,
  /// Registration this future wrote, so a guard only clears its own; `None`
  /// while it never parked.
  pub(super) wait: WaitId,
}

impl Drop for DirWaitGuard<'_> {
  fn drop(&mut self) {
    if matches!(self.wait, WaitId::None) {
      return;
    }
    let mut stale: Option<Waker> = None;
    if let Ok(mut inner) = self.driver.inner().try_borrow_mut()
      && let Some(WatchKind::Dir { wait, .. }) = inner.watch.get_mut(self.token)
    {
      stale = wait.remove(self.wait);
    }
    drop(stale);
  }
}

/// Removes an unfinished `EVFILT_PROC` registration when dropped before completion.
pub(super) struct ProcWaitGuard<'a> {
  pub(super) driver: &'a MacDriver,
  pub(super) token: u64,
  pub(super) pid: u32,
  pub(super) done: bool,
}

impl Drop for ProcWaitGuard<'_> {
  fn drop(&mut self) {
    let mut stale_li = Vec::new();
    let mut already_delivered = false;
    match self.driver.inner().try_borrow_mut() {
      Ok(mut inner) => {
        if let Some(kind) = inner.watch.remove(self.token) {
          match kind {
            WatchKind::Proc { res, waker } => {
              if let Some(waker) = waker {
                stale_li.push(waker);
              }
              already_delivered = res.is_some();
            }
            other => kind_wakers(other, &mut stale_li),
          }
        }
      }
      Err(_) => {
        // The loop is busy for the duration of one harvest or poll, so the slot
        // removal waits for its next turn: `WatchState` has no idle reclaim,
        // and a slot skipped here would leak for the loop's whole life.
        defer_watch_close(&Rc::downgrade(self.driver.inner()), self.token, None);
      }
    }
    drop(stale_li);
    if !self.done && !already_delivered {
      let ev = kevent64_s {
        ident: u64::from(self.pid),
        filter: EVFILT_PROC,
        flags: EV_DELETE | EV_UDATA_SPECIFIC,
        fflags: 0,
        data: 0,
        udata: self.token,
        ext: [0, 0],
      };
      let _ = self.driver.submit_change_sync(&[ev]);
    }
  }
}

/// Removes unfinished `EVFILT_READ`/`EVFILT_WRITE` registrations on raw watch drop.
pub(super) struct RawWaitGuard<'a> {
  pub(super) driver: &'a MacDriver,
  pub(super) token: u64,
  pub(super) handle: RawFd,
  pub(super) need_del_read: bool,
  pub(super) need_del_write: bool,
}

impl Drop for RawWaitGuard<'_> {
  fn drop(&mut self) {
    let mut stale_li = Vec::new();
    match self.driver.inner().try_borrow_mut() {
      Ok(mut inner) => {
        if let Some(kind) = inner.watch.remove(self.token) {
          match kind {
            WatchKind::Raw {
              ready,
              done,
              err,
              waker,
            } => {
              if let Some(waker) = waker {
                stale_li.push(waker);
              }
              if done && err.is_none() {
                if ready.readable {
                  self.need_del_read = false;
                }
                if ready.writable {
                  self.need_del_write = false;
                }
              }
            }
            other => kind_wakers(other, &mut stale_li),
          }
        }
      }
      Err(_) => {
        // The loop is busy for the duration of one harvest or poll, so the slot
        // removal waits for its next turn: `WatchState` has no idle reclaim,
        // and a slot skipped here would leak for the loop's whole life.
        defer_watch_close(&Rc::downgrade(self.driver.inner()), self.token, None);
      }
    }
    drop(stale_li);
    let mut del_li = [EMPTY_EVENT; 2];
    let mut del_cnt = 0;
    if self.need_del_read {
      del_li[del_cnt] = kevent64_s {
        ident: self.handle as u64,
        filter: EVFILT_READ,
        flags: EV_DELETE | EV_UDATA_SPECIFIC,
        fflags: 0,
        data: 0,
        udata: self.token,
        ext: [0, 0],
      };
      del_cnt += 1;
    }
    if self.need_del_write {
      del_li[del_cnt] = kevent64_s {
        ident: self.handle as u64,
        filter: EVFILT_WRITE,
        flags: EV_DELETE | EV_UDATA_SPECIFIC,
        fflags: 0,
        data: 0,
        udata: self.token,
        ext: [0, 0],
      };
      del_cnt += 1;
    }
    if del_cnt != 0 {
      let _ = self.driver.submit_change_sync(&del_li[..del_cnt]);
    }
  }
}
