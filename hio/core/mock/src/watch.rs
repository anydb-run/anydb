//! In-memory directory, child-process exit and raw-descriptor watch simulation ([`WatchDriver`]).

use std::{
  cell::Cell,
  future::poll_fn,
  io,
  path::PathBuf,
  task::{Poll, Waker},
};

use hio_slab::{
  GenSlab, ReadyKey,
  wait::{WaitId, WaitSet},
};
use hio_trait::{
  DirEvent, DirEventKind, IoError, IoResult, PathOwned, PathView, ProcExitStatus, RawPollKind,
  RawPollReady, TXT_FOREIGN_WATCH, WatchDriver, WatchFilter,
};

use crate::{
  driver::{MockDriver, MockInner, wake_all},
  error::err,
  wait::{EventSlot, WaitGuard, WatchHandle},
};

struct DirSlot {
  path: PathBuf,
  filter: WatchFilter,
  event: EventSlot<DirEvent>,
}

/// Proc exit waiters of one pid.
///
/// A pid may have several concurrent waiters, so the slot keeps a [`WaitSet`];
/// each waiter removes only its own registration.
struct ProcWaitSlot {
  status: Option<ProcExitStatus>,
  wait: WaitSet,
}

struct RawWaitSlot {
  ready: Option<RawPollReady>,
  wait: WaitSet,
}

/// Direction watches, process exits and raw readiness of one mock driver.
///
/// Directory watches are keyed directly by their generation-tagged slab key, so
/// a recycled index can never resolve a closed handle. Pid and raw descriptor
/// handles are arbitrary caller values, not slab indices, so each keeps a tiny
/// `Vec<(id, ReadyKey)>` side table; the mock has few waiters, and a linear scan
/// with `swap_remove` stays cheap without adding a second hash map.
pub(crate) struct WatchState {
  dir_slab: GenSlab<DirSlot>,
  proc_slab: GenSlab<ProcWaitSlot>,
  proc_li: Vec<(u32, ReadyKey)>,
  raw_slab: GenSlab<RawWaitSlot>,
  raw_li: Vec<(u64, ReadyKey)>,
}

impl WatchState {
  pub(crate) fn new() -> Self {
    Self {
      dir_slab: GenSlab::new(),
      proc_slab: GenSlab::new(),
      proc_li: Vec::new(),
      raw_slab: GenSlab::new(),
      raw_li: Vec::new(),
    }
  }

  fn open_dir(&mut self, path: PathView<'_>, filter: WatchFilter) -> ReadyKey {
    self.dir_slab.insert(DirSlot {
      path: path.to_path_buf(),
      filter,
      event: EventSlot::new(),
    })
  }

  /// Releases one directory watch and hands back its parked wakers.
  ///
  /// The caller wakes the wakers after the borrow ends: closing the watch must
  /// release the task parked in `dir_watch_next`, or it would hang forever.
  fn close_dir(&mut self, key: ReadyKey) -> Vec<Waker> {
    let Some(mut slot) = self.dir_slab.remove(key) else {
      return Vec::new();
    };
    let mut waker_li = Vec::new();
    slot.event.drain_wait(&mut waker_li);
    waker_li
  }

  /// Removes the registration of one cancelled directory wait.
  fn cancel_dir(&mut self, key: ReadyKey, id: WaitId) -> Option<Waker> {
    self
      .dir_slab
      .get_mut(key)
      .and_then(|slot| slot.event.wait.remove(id))
  }

  pub(crate) fn push_dir_event(&mut self, path: PathView<'_>, ev: DirEvent) -> Vec<Waker> {
    let mut waker_li = Vec::new();
    for (_, slot) in self.dir_slab.iter_mut() {
      if slot.path == path && filter_accepts(slot.filter, ev.kind) {
        slot.event.push(ev.clone());
        slot.event.drain_wait(&mut waker_li);
      }
    }
    waker_li
  }

  /// Resolves the proc slot of `pid`, creating it on first use.
  fn proc_key(&mut self, pid: u32) -> ReadyKey {
    if let Some(&(_, key)) = self.proc_li.iter().find(|(cur, _)| *cur == pid) {
      return key;
    }
    let key = self.proc_slab.insert(ProcWaitSlot {
      status: None,
      wait: WaitSet::new(),
    });
    self.proc_li.push((pid, key));
    key
  }

  /// Looks up a proc slot without creating one.
  fn proc_key_of(&self, pid: u32) -> Option<ReadyKey> {
    self
      .proc_li
      .iter()
      .find(|(cur, _)| *cur == pid)
      .map(|&(_, key)| key)
  }

  /// Removes one pid slot and hands back its parked wakers.
  fn remove_proc(&mut self, pid: u32) -> Vec<Waker> {
    let Some(pos) = self.proc_li.iter().position(|(cur, _)| *cur == pid) else {
      return Vec::new();
    };
    let (_, key) = self.proc_li.swap_remove(pos);
    let Some(mut slot) = self.proc_slab.remove(key) else {
      return Vec::new();
    };
    let mut waker_li = Vec::new();
    slot.wait.drain(&mut waker_li);
    waker_li
  }

  /// Removes the registration of one cancelled pid wait.
  ///
  /// The slot key is checked first: after a status was consumed the pid may own
  /// a freshly created slot, and a stale [`WaitId`] must not touch it.
  fn cancel_proc(&mut self, pid: u32, key: ReadyKey, id: WaitId) -> Option<Waker> {
    if self.proc_key_of(pid) != Some(key) {
      return None;
    }
    let waker = self.proc_slab.get_mut(key)?.wait.remove(id);
    let empty = self
      .proc_slab
      .get(key)
      .is_some_and(|slot| slot.status.is_none() && slot.wait.is_empty());
    if empty {
      self.remove_proc(pid);
    }
    waker
  }

  pub(crate) fn set_proc_exit(&mut self, pid: u32, status: ProcExitStatus) -> Vec<Waker> {
    let key = self.proc_key(pid);
    let Some(slot) = self.proc_slab.get_mut(key) else {
      return Vec::new();
    };
    slot.status = Some(status);
    let mut waker_li = Vec::new();
    slot.wait.drain(&mut waker_li);
    waker_li
  }

  /// Resolves the raw readiness slot of `handle`, creating it on first use.
  fn raw_key(&mut self, handle: u64) -> ReadyKey {
    if let Some(&(_, key)) = self.raw_li.iter().find(|(cur, _)| *cur == handle) {
      return key;
    }
    let key = self.raw_slab.insert(RawWaitSlot {
      ready: None,
      wait: WaitSet::new(),
    });
    self.raw_li.push((handle, key));
    key
  }

  /// Looks up a raw readiness slot without creating one.
  fn raw_key_of(&self, handle: u64) -> Option<ReadyKey> {
    self
      .raw_li
      .iter()
      .find(|(cur, _)| *cur == handle)
      .map(|&(_, key)| key)
  }

  /// Number of live raw readiness slots.
  pub(crate) fn raw_slot_cnt(&self) -> usize {
    self.raw_li.len()
  }

  /// Removes one raw slot and hands back its parked wakers.
  fn remove_raw(&mut self, handle: u64) -> Vec<Waker> {
    let Some(pos) = self.raw_li.iter().position(|(cur, _)| *cur == handle) else {
      return Vec::new();
    };
    let (_, key) = self.raw_li.swap_remove(pos);
    let Some(mut slot) = self.raw_slab.remove(key) else {
      return Vec::new();
    };
    let mut waker_li = Vec::new();
    slot.wait.drain(&mut waker_li);
    waker_li
  }

  /// Removes the registration of one cancelled raw wait.
  fn cancel_raw(&mut self, handle: u64, key: ReadyKey, id: WaitId) -> Option<Waker> {
    if self.raw_key_of(handle) != Some(key) {
      return None;
    }
    let waker = self.raw_slab.get_mut(key)?.wait.remove(id);
    let empty = self
      .raw_slab
      .get(key)
      .is_some_and(|slot| slot.ready.is_none() && slot.wait.is_empty());
    if empty {
      self.remove_raw(handle);
    }
    waker
  }

  pub(crate) fn set_raw_fd_ready(&mut self, handle: u64, flags: RawPollReady) -> Vec<Waker> {
    if is_empty_ready(flags) {
      return Vec::new();
    }
    let key = self.raw_key(handle);
    let Some(slot) = self.raw_slab.get_mut(key) else {
      return Vec::new();
    };
    let ready = slot.ready.get_or_insert_with(RawPollReady::default);
    // Readiness is level state: a later injection adds flags instead of
    // replacing a direction another wait has not observed yet.
    ready.readable |= flags.readable;
    ready.writable |= flags.writable;
    ready.hup |= flags.hup;
    ready.err |= flags.err;
    let mut waker_li = Vec::new();
    slot.wait.drain(&mut waker_li);
    waker_li
  }
}

const fn is_empty_ready(flags: RawPollReady) -> bool {
  !flags.readable && !flags.writable && !flags.hup && !flags.err
}

fn filter_accepts(filter: WatchFilter, kind: DirEventKind) -> bool {
  match kind {
    DirEventKind::Create => filter.contains_create(),
    DirEventKind::Write => filter.contains_write(),
    DirEventKind::Remove => filter.contains_remove(),
    DirEventKind::RenameFrom | DirEventKind::RenameTo => filter.contains_rename(),
    DirEventKind::Attrib => filter.contains_attrib(),
    DirEventKind::Overflow => true,
  }
}

/// Detaches one directory slot and hands back its parked wakers.
fn remove_dir(inner: &mut MockInner, key: ReadyKey) -> Vec<Waker> {
  inner.watch.close_dir(key)
}

/// Simulated directory watch handle handed out by [`MockDriver`].
pub struct MockDirWatch(pub(crate) WatchHandle);

impl WatchDriver for MockDriver {
  type DirWatch = MockDirWatch;
  type WatchRawHandle = u64;

  fn dir_watch_open(&self, path: PathView<'_>, filter: WatchFilter) -> IoResult<Self::DirWatch> {
    if filter.is_empty() {
      return Err(err(
        io::ErrorKind::InvalidInput,
        "dir watch filter selects no event class",
      ));
    }
    let key = self.inner().borrow_mut().watch.open_dir(path, filter);
    Ok(MockDirWatch(WatchHandle::new(
      key,
      self.inner(),
      remove_dir,
    )))
  }

  async fn dir_watch_next(
    &self,
    watch: &Self::DirWatch,
    out_li: &mut Vec<DirEvent>,
  ) -> IoResult<usize> {
    // One registration per wait: cancelling removes only this id, even when
    // several tasks watch the same directory with the same waker.
    let id = Cell::new(WaitId::None);
    let mut guard = WaitGuard::new(|| {
      let cur = id.replace(WaitId::None);
      if matches!(cur, WaitId::None) {
        return;
      }
      let waker = {
        let mut inner = self.inner().borrow_mut();
        inner.watch.cancel_dir(watch.0.key, cur)
      };
      drop(waker);
    });
    poll_fn(|cx| {
      if let Err(err) = watch.0.check_open(self, TXT_FOREIGN_WATCH) {
        return Poll::Ready(Err(err));
      }
      let mut stale = None;
      let mut wake_li = Vec::new();
      let res = {
        let mut inner = self.inner().borrow_mut();
        let overflow_pct = inner.ext_cfg.watch_overflow_pct;
        let reorder_pct = inner.ext_cfg.watch_reorder_pct;
        let has_item = inner
          .watch
          .dir_slab
          .get(watch.0.key)
          .is_some_and(|slot| !slot.event.queue.is_empty());
        if !has_item {
          let Some(slot) = inner.watch.dir_slab.get_mut(watch.0.key) else {
            return Poll::Ready(Err(IoError::closed()));
          };
          let (next, old) = slot.event.wait.park(id.get(), cx.waker());
          id.set(next);
          stale = old;
          Poll::Pending
        } else if inner.chaos.roll_pct(overflow_pct) {
          if let Some(slot) = inner.watch.dir_slab.get_mut(watch.0.key) {
            slot.event.queue.clear();
            slot.event.drain_wait(&mut wake_li);
          }
          inner.ext_stat.watch_overflow_cnt += 1;
          out_li.push(DirEvent {
            kind: DirEventKind::Overflow,
            name: PathOwned::default(),
          });
          Poll::Ready(Ok(1))
        } else {
          let do_reorder = inner.chaos.roll_pct(reorder_pct);
          let mut drained = {
            let Some(slot) = inner.watch.dir_slab.get_mut(watch.0.key) else {
              return Poll::Ready(Err(IoError::closed()));
            };
            slot.event.drain_wait(&mut wake_li);
            slot.event.queue.drain(..).collect::<Vec<_>>()
          };
          if do_reorder && drained.len() > 1 {
            let pick = inner.chaos.pick_idx(drained.len());
            if pick != 0 {
              drained.swap(0, pick);
            }
          }
          let cnt = drained.len();
          out_li.extend(drained);
          Poll::Ready(Ok(cnt))
        }
      };
      drop(stale);
      wake_all(wake_li);
      if res.is_ready() {
        guard.disarm();
      }
      res
    })
    .await
  }

  fn dir_watch_close(&self, watch: Self::DirWatch) -> IoResult<()> {
    watch.0.close_inner();
    drop(watch);
    Ok(())
  }

  async fn proc_wait_exit(&self, pid: u32) -> IoResult<ProcExitStatus> {
    if pid == 0 {
      return Err(err(io::ErrorKind::InvalidInput, "invalid pid"));
    }
    let id = Cell::new(WaitId::None);
    // Slot key this wait registered under; a status consumption may replace
    // the pid slot, and a stale id must never cancel the new one.
    let slot_key = Cell::new(None);
    let mut guard = WaitGuard::new(|| {
      let cur = id.replace(WaitId::None);
      let Some(key) = slot_key.take() else {
        return;
      };
      if matches!(cur, WaitId::None) {
        return;
      }
      let waker = {
        let mut inner = self.inner().borrow_mut();
        inner.watch.cancel_proc(pid, key, cur)
      };
      drop(waker);
    });
    poll_fn(|cx| {
      let mut stale = None;
      let mut wake_li = Vec::new();
      let res = {
        let mut inner = self.inner().borrow_mut();
        let key = inner.watch.proc_key(pid);
        let status = inner.watch.proc_slab.get(key).and_then(|slot| slot.status);
        match status {
          // The zombie status is consumed exactly once. Drop the slot so a
          // later wait for the same pid cannot replay it; a fresh exit status
          // creates a new slot.
          Some(status) => {
            wake_li = inner.watch.remove_proc(pid);
            Poll::Ready(Ok(status))
          }
          None => {
            let Some(slot) = inner.watch.proc_slab.get_mut(key) else {
              return Poll::Ready(Err(IoError::closed()));
            };
            // A recreated slot makes the previous id meaningless; park afresh.
            if slot_key.get() != Some(key) {
              id.set(WaitId::None);
            }
            let (next, old) = slot.wait.park(id.get(), cx.waker());
            id.set(next);
            slot_key.set(Some(key));
            stale = old;
            Poll::Pending
          }
        }
      };
      drop(stale);
      wake_all(wake_li);
      if res.is_ready() {
        guard.disarm();
      }
      res
    })
    .await
  }

  async fn raw_fd_wait(
    &self,
    handle: Self::WatchRawHandle,
    kind: RawPollKind,
  ) -> IoResult<RawPollReady> {
    // Each direction wait owns its registration, so concurrent Read and Write
    // waits on one handle both stay parked and both can complete.
    let id = Cell::new(WaitId::None);
    let slot_key = Cell::new(None);
    let mut guard = WaitGuard::new(|| {
      let cur = id.replace(WaitId::None);
      let Some(key) = slot_key.take() else {
        return;
      };
      if matches!(cur, WaitId::None) {
        return;
      }
      let waker = {
        let mut inner = self.inner().borrow_mut();
        inner.watch.cancel_raw(handle, key, cur)
      };
      drop(waker);
    });
    poll_fn(|cx| {
      let mut stale = None;
      let mut wake_li = Vec::new();
      let res = {
        let mut inner = self.inner().borrow_mut();
        let key = inner.watch.raw_key(handle);
        let Some(slot) = inner.watch.raw_slab.get_mut(key) else {
          return Poll::Ready(Err(IoError::closed()));
        };
        let matched = slot.ready.filter(|ready| match kind {
          RawPollKind::Read => ready.readable || ready.hup || ready.err,
          RawPollKind::Write => ready.writable || ready.hup || ready.err,
          RawPollKind::ReadWrite => ready.readable || ready.writable || ready.hup || ready.err,
        });
        if let Some(ready) = matched {
          // Consume only the direction this wait observed; the opposite
          // direction and terminal flags stay visible to other waits.
          let (readable, writable) = match kind {
            RawPollKind::Read => (true, false),
            RawPollKind::Write => (false, true),
            RawPollKind::ReadWrite => (true, true),
          };
          let empty = if let Some(slot) = inner.watch.raw_slab.get_mut(key) {
            let cur = slot.ready.get_or_insert_with(RawPollReady::default);
            if readable {
              cur.readable = false;
            }
            if writable {
              cur.writable = false;
            }
            if is_empty_ready(*cur) {
              // Every injected flag is consumed. Drop the empty state so the
              // last waiter to cancel reclaims the slot instead of leaking it.
              slot.ready = None;
              slot.wait.is_empty()
            } else {
              false
            }
          } else {
            false
          };
          if empty {
            wake_li = inner.watch.remove_raw(handle);
          }
          Poll::Ready(Ok(ready))
        } else {
          if slot_key.get() != Some(key) {
            id.set(WaitId::None);
          }
          let (next, old) = slot.wait.park(id.get(), cx.waker());
          id.set(next);
          slot_key.set(Some(key));
          stale = old;
          Poll::Pending
        }
      };
      drop(stale);
      wake_all(wake_li);
      if res.is_ready() {
        guard.disarm();
      }
      res
    })
    .await
  }
}

impl MockDriver {
  /// Injects one directory event onto watches tracking `path` matching `filter`.
  pub fn push_dir_event(&self, path: PathView<'_>, ev: DirEvent) {
    let waker_li = self.inner().borrow_mut().watch.push_dir_event(path, ev);
    wake_all(waker_li);
  }

  /// Marks simulated child `pid` exited with `status` and wakes waiting futures.
  pub fn set_proc_exit(&self, pid: u32, status: ProcExitStatus) {
    let waker_li = self.inner().borrow_mut().watch.set_proc_exit(pid, status);
    wake_all(waker_li);
  }

  /// Delivers simulated readiness flags to `raw_fd_wait` waiters on `handle`.
  pub fn set_raw_fd_ready(&self, handle: u64, ready: RawPollReady) {
    let waker_li = self
      .inner()
      .borrow_mut()
      .watch
      .set_raw_fd_ready(handle, ready);
    wake_all(waker_li);
  }
}
