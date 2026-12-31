//! Watch slot table, event routing, and filter/status helpers for macOS `kqueue`.

use std::task::Waker;

use hio_slab::{GenSlab, ReadyKey, wait::WaitSet};
use hio_trait::{ProcExitStatus, RawPollReady, WatchFilter};
use libc::{
  EV_EOF, EV_ERROR, EVFILT_READ, EVFILT_WRITE, NOTE_ATTRIB, NOTE_DELETE, NOTE_EXTEND, NOTE_RENAME,
  NOTE_WRITE, WEXITSTATUS, WIFSIGNALED, WTERMSIG, c_int, kevent64_s,
};

use crate::kqueue::{DriverInner, WATCH_UDATA_BIT};

/// Maps `WatchFilter` bitmask to XNU `EVFILT_VNODE` note flags.
pub(super) const fn filter_to_vnode_flag(filter: WatchFilter) -> u32 {
  let mut out = 0u32;
  if filter.contains_write() || filter.contains_create() || filter.contains_remove() {
    out |= NOTE_WRITE | NOTE_EXTEND | NOTE_DELETE;
  }
  if filter.contains_rename() {
    // XNU reports a renamed directory entry as `NOTE_WRITE` on the containing
    // directory; `NOTE_RENAME` only covers a rename of the watched vnode
    // itself. Subscribe both so a rename-only watch still sees entry renames.
    out |= NOTE_WRITE | NOTE_RENAME;
  }
  if filter.contains_attrib() {
    out |= NOTE_ATTRIB;
  }
  out
}

/// Decodes XNU `EVFILT_PROC` `NOTE_EXITSTATUS` payload (encoded like `waitpid`).
pub(super) fn decode_proc_status(raw_data: i64) -> ProcExitStatus {
  let st = raw_data as c_int;
  if WIFSIGNALED(st) {
    ProcExitStatus::Signaled(WTERMSIG(st))
  } else {
    ProcExitStatus::Exited(WEXITSTATUS(st))
  }
}

/// Payload of one live watch slot.
pub(super) enum WatchKind {
  /// Directory watch state.
  Dir {
    pending_flag: u32,
    err: Option<c_int>,
    /// Parked waiters, each named by a stable wait token.
    wait: WaitSet,
  },
  /// Process-exit watch state.
  Proc {
    res: Option<Result<i64, c_int>>,
    waker: Option<Waker>,
  },
  /// Raw-descriptor watch state.
  Raw {
    ready: RawPollReady,
    done: bool,
    err: Option<c_int>,
    waker: Option<Waker>,
  },
}

/// Per-driver watch table routed from `kqueue` events matching [`WATCH_UDATA_BIT`].
///
/// Slots are dense and generation tagged: a token names its slot index and the
/// generation that slot held when the token was handed out, so a late kernel
/// event for a released interest can never revive the next registration at the
/// same index. The generation bookkeeping lives in [`GenSlab`]; this table only
/// adds the tag that keeps a watch token apart from a socket key.
pub(crate) struct WatchState {
  /// Live slots, keyed by the packed index and generation.
  pub(super) slot_li: GenSlab<WatchKind>,
}

impl WatchState {
  /// Empty watch table that opens its first slot on demand.
  pub(crate) fn new() -> Self {
    Self {
      slot_li: GenSlab::new(),
    }
  }

  /// Whether any watch slot is currently registered.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.slot_li.is_empty()
  }

  /// Key encoded in a watch token, or `None` for a value that is not ours.
  #[inline]
  fn token_key(token: u64) -> Option<ReadyKey> {
    ((token & WATCH_UDATA_BIT) != 0).then(|| ReadyKey::decode(token & !WATCH_UDATA_BIT))
  }

  /// Reserves one free slot for `kind` and returns its tagged token.
  pub(super) fn alloc(&mut self, kind: WatchKind) -> u64 {
    WATCH_UDATA_BIT | self.slot_li.insert(kind).encode()
  }

  /// Borrows the live slot named by `token`.
  pub(super) fn get_mut(&mut self, token: u64) -> Option<&mut WatchKind> {
    self.slot_li.get_mut(Self::token_key(token)?)
  }

  /// Releases the live slot named by `token` and returns its payload.
  ///
  /// A token whose generation no longer matches names a released slot and is
  /// rejected without touching the current registration.
  pub(super) fn remove(&mut self, token: u64) -> Option<WatchKind> {
    self.slot_li.remove(Self::token_key(token)?)
  }

  /// Records one kernel report and wakes the parked task.
  pub(crate) fn on_event(&mut self, ev: &kevent64_s, out_waker_li: &mut Vec<Waker>) {
    let Some(kind) = self.get_mut(ev.udata) else {
      return;
    };
    let is_err = (ev.flags & EV_ERROR) != 0 && ev.data != 0;
    let waker = match kind {
      WatchKind::Dir {
        pending_flag,
        err,
        wait,
      } => {
        if is_err {
          *err = Some(ev.data as c_int);
        } else {
          *pending_flag |= ev.fflags;
        }
        wait.drain(out_waker_li);
        None
      }
      WatchKind::Proc { res, waker } => {
        if res.is_none() {
          *res = Some(if is_err {
            Err(ev.data as c_int)
          } else {
            Ok(ev.data)
          });
        }
        waker.take()
      }
      WatchKind::Raw {
        ready,
        done,
        err,
        waker,
      } => {
        if is_err {
          *err = Some(ev.data as c_int);
          ready.err = true;
        } else {
          if ev.filter == EVFILT_READ {
            ready.readable = true;
          } else if ev.filter == EVFILT_WRITE {
            ready.writable = true;
          }
          if (ev.flags & EV_EOF) != 0 {
            ready.hup = true;
            if ev.fflags != 0 {
              ready.err = true;
            }
          }
        }
        *done = true;
        waker.take()
      }
    };
    if let Some(w) = waker {
      out_waker_li.push(w);
    }
  }
}

/// Moves every waker of a released watch payload into `out_li`.
pub(super) fn kind_wakers(kind: WatchKind, out_li: &mut Vec<Waker>) {
  match kind {
    WatchKind::Dir { mut wait, .. } => wait.drain(out_li),
    WatchKind::Proc { waker, .. } | WatchKind::Raw { waker, .. } => {
      if let Some(waker) = waker {
        out_li.push(waker);
      }
    }
  }
}

/// Removes one queued watch slot and moves its parked wakers into `out_li`.
pub(crate) fn apply_close(inner: &mut DriverInner, token: u64, out_li: &mut Vec<Waker>) {
  if let Some(kind) = inner.watch.remove(token) {
    kind_wakers(kind, out_li);
  }
}
