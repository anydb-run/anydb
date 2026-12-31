//! Single-core `inotify` multiplexer, event routing, and poller handoff guards.

use std::{
  borrow::Cow,
  cell::{OnceCell, RefCell},
  ffi::CString,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
  slice,
  task::Waker,
};

use hio_posix::err::{last_os_err, retry_eintr, retry_eintr_size, would_block};
use hio_slab::wait::{WaitId, WaitSet};
use hio_trait::{DirEvent, DirEventKind, ErrorKind, IoError, IoResult, PathView, WatchFilter};
use ihash::{HashMap, HashMapExt};
use libc::{
  IN_CLOEXEC, IN_MASK_ADD, IN_NONBLOCK, c_void, inotify_add_watch, inotify_init1, inotify_rm_watch,
  read,
};

use super::{
  dir::LinuxDirWatch,
  parse::{filter_to_inotify, parse_inotify_each},
};

/// Bytes one `inotify` read may fill; the kernel never splits one event across
/// two reads, so a small buffer only caps how many events one drain returns.
const READ_BUF_BYTE: usize = 4096;
/// Yield after routing at most 16 KiB of kernel records in one turn.
const READ_BUDGET: usize = 4;
/// Linux limits each event to one filename, so record caps also bound bytes.
pub(super) const WATCH_CAP: usize = 1024;
/// Shared pending-event limit across every watch in one multiplexer.
pub(super) const MUX_CAP: usize = 16 * WATCH_CAP;

/// Per-watch slot inside an [`InotifyMux`].
pub(super) struct WatchEntry {
  pub(super) wd: i32,
  /// Slot index of this watch's identifier inside `MuxState::wd_li[wd]`.
  pub(super) wd_pos: usize,
  pub(super) mask: u32,
  pub(super) queue: Vec<DirEvent>,
  pub(super) overflow: bool,
  pub(super) wait: WaitSet,
}

impl WatchEntry {
  /// Coalesce loss into one rescan notice until the consumer drains it.
  pub(super) fn enqueue(
    &mut self,
    event: Cow<'_, DirEvent>,
    queued: &mut usize,
    wake_li: &mut Vec<Waker>,
  ) {
    if self.overflow {
      return;
    }
    if event.kind == DirEventKind::Overflow || self.queue.len() == WATCH_CAP || *queued == MUX_CAP {
      *queued -= self.queue.len();
      self.queue = Vec::new();
      self.overflow = true;
    } else {
      self.queue.push(event.into_owned());
      *queued += 1;
    }
    self.wait.drain(wake_li);
  }
}

/// Shared state for every directory watch riding one `inotify` descriptor.
pub(super) struct MuxState {
  pub(super) next_id: u64,
  pub(super) queued: usize,
  pub(super) watch_of: HashMap<u64, WatchEntry>,
  pub(super) wd_li: HashMap<i32, Vec<u64>>,
  pub(super) poll_active: bool,
  /// Leadership was handed to a parked wait that has not resumed yet.
  ///
  /// Names the chosen watch and its registration. Only claiming the poller
  /// consumes it; any other exit of the named wait forwards it, so a ready
  /// signal from an unrelated wait can never clear it.
  pub(super) poll_offer: Option<(u64, WaitId)>,
  /// Close notice of the watch currently owning the kernel wait.
  ///
  /// The active poller parks on the shared descriptor, so it has no entry in any
  /// [`WaitSet`] and a sibling sharing the same `wd` never reaches it. Naming
  /// exactly the polling handle here lets [`InotifyMux::remove_watch`] wake that
  /// one poller when its own handle closes, while closing a sibling leaves the
  /// registration untouched.
  pub(super) poll_close: Option<(u64, Waker)>,
}

/// Removes one parked registration so a released pollership has a taker.
///
/// Records the watch and the registration it removed as the outstanding offer
/// until that wait claims the poller or forwards it, and returns its waker for
/// the caller to wake once the state borrow ends. Saving the handoff waker never
/// allocates.
fn take_one_waiter(state: &mut MuxState) -> Option<Waker> {
  for (&id, entry) in &mut state.watch_of {
    if let Some((wait, waker)) = entry.wait.take_one() {
      state.poll_offer = Some((id, wait));
      return Some(waker);
    }
  }
  state.poll_offer = None;
  None
}

/// Close notice a polling watch registers on its multiplexer.
///
/// [`InotifyMux::remove_watch`] takes the matching entry before waking anything,
/// so a cancelled or completed poll leaves no stale waker behind.
pub(super) struct CloseNotice<'a> {
  /// Multiplexer owning the notice slot.
  pub(super) mux: &'a InotifyMux,
  /// Watch whose close must wake the polling wait.
  pub(super) id: u64,
}

impl CloseNotice<'_> {
  /// Records `waker` as this handle's close notice.
  ///
  /// An unchanged waker needs no new registration; a replaced one leaves the
  /// state borrow before it drops, so a destructor that re-enters the mux never
  /// observes a borrowed state.
  pub(super) fn arm(&self, waker: &Waker) {
    let stale = {
      let mut state = self.mux.state.borrow_mut();
      let stale = match state.poll_close.take() {
        Some((id, cur)) if id == self.id && !cur.will_wake(waker) => Some(cur),
        // The parked waker still wakes this task, so it stays untouched.
        Some((id, cur)) if id == self.id => {
          state.poll_close = Some((id, cur));
          return;
        }
        other => other.map(|(_, old)| old),
      };
      state.poll_close = Some((self.id, waker.clone()));
      stale
    };
    drop(stale);
  }
}

impl Drop for CloseNotice<'_> {
  fn drop(&mut self) {
    let stale = {
      let mut state = self.mux.state.borrow_mut();
      match &state.poll_close {
        Some((id, _)) if *id == self.id => state.poll_close.take(),
        _ => None,
      }
    };
    drop(stale);
  }
}

/// Single-poller token guarding exclusive kernel wait ownership on `inotify_fd`.
pub(super) struct PollerGuard<'a> {
  mux: &'a InotifyMux,
}

impl Drop for PollerGuard<'_> {
  fn drop(&mut self) {
    let waker = {
      let mut state = self.mux.state.borrow_mut();
      state.poll_active = false;
      // Hand leadership to one parked waiter so canceling the active poller
      // never strands sibling watches. The offer stays recorded until that
      // waiter resumes, so an earlier cancellation can pass it on.
      take_one_waiter(&mut state)
    };
    // The waker leaves the borrow before it wakes, so a wake callback that
    // re-enters the mux never observes a borrowed state.
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Withdraws the registration one parked wait wrote.
///
/// A cancelled wait must not leave its waker behind: [`PollerGuard::drop`] hands
/// poller leadership to one parked waker, and waking a cancelled task would
/// strand every live sibling watch. When the cancelled wait is the one that
/// received the offer but exits without claiming the pollership, the offer
/// passes to the next live waiter instead of being lost. Only the named
/// registration may transfer it, so an unrelated wait returning does not consume
/// the offer.
pub(super) struct WatchWaitGuard<'a> {
  /// Multiplexer whose entry holds the registration.
  pub(super) mux: &'a InotifyMux,
  /// Watch whose entry this wait parked on.
  pub(super) id: u64,
  /// Registration this wait wrote, `None` while it never parked.
  pub(super) wait: WaitId,
}

impl Drop for WatchWaitGuard<'_> {
  fn drop(&mut self) {
    if matches!(self.wait, WaitId::None) {
      return;
    }
    let (stale, waker) = {
      let mut state = self.mux.state.borrow_mut();
      let stale = state
        .watch_of
        .get_mut(&self.id)
        .and_then(|entry| entry.wait.remove(self.wait));
      // Only the wait the released poller notified carries an outstanding
      // offer, and only while nobody has claimed the pollership. Exiting
      // without claiming it hands the offer to the next live waiter.
      let waker = (state.poll_offer == Some((self.id, self.wait)) && !state.poll_active)
        .then(|| take_one_waiter(&mut state))
        .flatten();
      (stale, waker)
    };
    // Both the withdrawn and the forwarded wakers leave the borrow before they
    // drop or wake, so a destructor that re-enters the mux never observes a
    // borrowed state.
    drop(stale);
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Single `inotify` descriptor multiplexed across all directory watches on one loop.
///
/// Linux enforces a small per-user `max_user_instances` limit (default 128).
/// Sharing one `inotify` instance per event loop avoids hitting that cap when
/// watching deep directory trees, while keeping one kernel poller active at a
/// time so `epoll` never sees duplicate `EEXIST` registrations.
pub struct InotifyMux {
  inotify_fd: Rc<OwnedFd>,
  pub(super) state: RefCell<MuxState>,
}

/// Returns the shared `inotify` multiplexer of one loop, opening it on the
/// first watch and reusing it for the rest of the loop's life.
#[inline]
pub fn inotify_mux(cell: &OnceCell<Rc<InotifyMux>>) -> IoResult<&Rc<InotifyMux>> {
  if let Some(mux) = cell.get() {
    return Ok(mux);
  }
  let mux = Rc::new(InotifyMux::open()?);
  let _ = cell.set(mux);
  cell.get().ok_or_else(|| IoError::new(ErrorKind::Other))
}

impl InotifyMux {
  /// Opens one non-blocking, close-on-exec shared `inotify` instance.
  pub fn open() -> IoResult<Self> {
    let raw = retry_eintr(|| {
      // SAFETY: `inotify_init1` takes scalar flags only and returns a fresh fd.
      unsafe { inotify_init1(IN_NONBLOCK | IN_CLOEXEC) }
    })?;
    // SAFETY: `raw` is a newly created descriptor owned solely here.
    let inotify_fd = Rc::new(unsafe { OwnedFd::from_raw_fd(raw) });
    Ok(Self {
      inotify_fd,
      state: RefCell::new(MuxState {
        next_id: 1,
        queued: 0,
        watch_of: HashMap::new(),
        wd_li: HashMap::new(),
        poll_active: false,
        poll_offer: None,
        poll_close: None,
      }),
    })
  }

  /// Registers one directory watch on this shared `inotify` instance.
  pub fn add_watch(
    self: &Rc<Self>,
    path: PathView<'_>,
    filter: WatchFilter,
  ) -> IoResult<LinuxDirWatch> {
    let cpath = CString::new(path.as_bytes()).map_err(|_| IoError::new(ErrorKind::InvalidInput))?;
    let mask = filter_to_inotify(filter);
    // `IN_MASK_ADD` unions the mask into any existing watch on the same inode
    // instead of silently overwriting a sibling watch's events.
    // SAFETY: `cpath` is NUL-terminated and `inotify_fd` is live.
    let wd = unsafe {
      inotify_add_watch(
        self.inotify_fd.as_raw_fd(),
        cpath.as_ptr(),
        mask | IN_MASK_ADD,
      )
    };
    if wd < 0 {
      return Err(last_os_err());
    }
    let mut state = self.state.borrow_mut();
    let id = state.next_id;
    state.next_id = state.next_id.wrapping_add(1);
    let id_li = state.wd_li.entry(wd).or_default();
    let wd_pos = id_li.len();
    id_li.push(id);
    state.watch_of.insert(
      id,
      WatchEntry {
        wd,
        wd_pos,
        mask,
        queue: Vec::new(),
        overflow: false,
        wait: WaitSet::new(),
      },
    );
    Ok(LinuxDirWatch::new(Rc::clone(self), id))
  }

  /// Shared `inotify` descriptor polled by the active leader watch.
  #[inline]
  pub(super) fn fd_rc(&self) -> Rc<OwnedFd> {
    Rc::clone(&self.inotify_fd)
  }

  /// Raw shared `inotify` descriptor.
  ///
  /// The descriptor stays open for the life of the multiplexer, so a readiness
  /// loop may register it once and never unregister it.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.inotify_fd.as_raw_fd()
  }

  /// True while a task currently holds exclusive kernel-poll ownership.
  #[inline]
  pub(super) fn is_poll_active(&self) -> bool {
    self.state.borrow().poll_active
  }

  /// Claims exclusive kernel-poll ownership when no other task holds it.
  pub(super) fn try_claim_poller(&self) -> Option<PollerGuard<'_>> {
    let mut state = self.state.borrow_mut();
    if state.poll_active {
      return None;
    }
    state.poll_active = true;
    // Taking the pollership consumes any offer left by a released leader.
    state.poll_offer = None;
    Some(PollerGuard { mux: self })
  }

  /// Returns true when the budget expired before reaching EAGAIN.
  pub(super) fn pump_nonblocking(&self) -> IoResult<bool> {
    let mut waker_li: Vec<Waker> = Vec::new();
    let mut buf = [const { MaybeUninit::<u8>::uninit() }; READ_BUF_BYTE];
    let mut budget = READ_BUDGET;
    while budget != 0 {
      let n = match retry_eintr_size(|| {
        // SAFETY: `buf` owns writable stack memory and `inotify_fd` stays open.
        unsafe {
          read(
            self.inotify_fd.as_raw_fd(),
            buf.as_mut_ptr().cast::<c_void>(),
            READ_BUF_BYTE,
          )
        }
      }) {
        Ok(n) => n,
        Err(err) if would_block(&err) => break,
        Err(err) => {
          for w in waker_li {
            w.wake();
          }
          return Err(err);
        }
      };
      if n == 0 {
        break;
      }
      budget -= 1;
      let mut state = self.state.borrow_mut();
      let MuxState {
        watch_of,
        wd_li,
        queued,
        ..
      } = &mut *state;
      // SAFETY: `read` initialized the `n` bytes it reported.
      let bytes = unsafe { slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
      parse_inotify_each(bytes, |wd, raw_mask, ev| {
        let Some(ev) = ev else {
          // The kernel removed this watch on its own: every handle sharing the
          // descriptor is closed and its waiter released. Dropping the routing
          // entry also stops a reused descriptor number from reaching the old
          // handles.
          let Some(id_li) = wd_li.remove(&wd) else {
            return;
          };
          for id in id_li {
            if let Some(mut entry) = watch_of.remove(&id) {
              *queued -= entry.queue.len();
              entry.wait.drain(&mut waker_li);
            }
          }
          return;
        };
        if ev.kind == DirEventKind::Overflow {
          for entry in watch_of.values_mut() {
            entry.enqueue(Cow::Borrowed(&ev), queued, &mut waker_li);
          }
          return;
        }
        if let Some((last, rest)) = wd_li.get(&wd).and_then(|li| li.split_last()) {
          let mut route = |id: &u64, event: Cow<'_, DirEvent>| {
            if let Some(entry) = watch_of.get_mut(id)
              && raw_mask & entry.mask != 0
            {
              entry.enqueue(event, queued, &mut waker_li);
            }
          };
          for id in rest {
            route(id, Cow::Borrowed(&ev));
          }
          route(last, Cow::Owned(ev));
        }
      });
    }
    for w in waker_li {
      w.wake();
    }
    Ok(budget == 0)
  }

  /// Removes a closed watch in O(1) via `swap_remove`, calling `inotify_rm_watch`
  /// when no sibling shares `wd`.
  pub(super) fn remove_watch(&self, id: u64) {
    let mut wake_li = Vec::new();
    let (wd, close) = {
      let mut state = self.state.borrow_mut();
      let MuxState {
        watch_of,
        wd_li,
        queued,
        poll_close,
        ..
      } = &mut *state;
      let Some(mut entry) = watch_of.remove(&id) else {
        return;
      };
      *queued -= entry.queue.len();
      let last = if let Some(id_li) = wd_li.get_mut(&entry.wd) {
        debug_assert_eq!(id_li.get(entry.wd_pos).copied(), Some(id));
        id_li.swap_remove(entry.wd_pos);
        if let Some(&moved_id) = id_li.get(entry.wd_pos)
          && let Some(moved) = watch_of.get_mut(&moved_id)
        {
          moved.wd_pos = entry.wd_pos;
        }
        if id_li.is_empty() {
          wd_li.remove(&entry.wd);
          true
        } else {
          false
        }
      } else {
        false
      };
      entry.wait.drain(&mut wake_li);
      // Only the polling handle's own notice matches: closing a sibling on the
      // same `wd` must not interrupt the active wait.
      let close = match poll_close {
        Some((cur, _)) if *cur == id => poll_close.take(),
        _ => None,
      };
      (last.then_some(entry.wd), close)
    };
    if let Some(wd) = wd
      && wd >= 0
    {
      // Unregister the kernel watch before any waker runs: a wake callback that
      // reopens this path must not have its fresh watch deleted by this close.
      // SAFETY: `wd` was registered on `inotify_fd` and has no remaining sibling watches.
      unsafe { inotify_rm_watch(self.inotify_fd.as_raw_fd(), wd) };
    }
    for waker in wake_li {
      waker.wake();
    }
    // The woken poller checks its closed state, so it is woken last, after the
    // kernel cleanup above.
    if let Some((_, waker)) = close {
      waker.wake();
    }
  }
}
