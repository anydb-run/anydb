#![cfg(all(target_os = "linux", any(feature = "tcp", feature = "uds")))]

//! Multishot accept shared by TCP and Unix-domain listeners.
//!
//! `IORING_ACCEPT_MULTISHOT` submits one accept entry that keeps reporting
//! connections until it is cancelled or fails, so a listener no longer pays one
//! submission per accepted connection. The shared multishot skeleton owns the
//! pump, the arm flags and the waiter; this module supplies only the accept
//! completion parse and the listener handover check.
//!
//! A kernel without the multishot form rejects the entry with `EINVAL`; the
//! entry is then retired and every caller falls back to the single-shot accept
//! of its own protocol layer, which keeps older kernels fully functional.

use std::{
  cell::RefCell,
  collections::VecDeque,
  mem::MaybeUninit,
  os::fd::{FromRawFd, OwnedFd, RawFd},
  rc::Rc,
  task::Waker,
};

use hio_slab::ReadyKey;
use hio_trait::IoResult;
use libc::{SOCK_CLOEXEC, SOCK_NONBLOCK};

use crate::{
  multishot::{
    Completion, MultiShotEntry, MultiShotPump, MultiShotState, MultiShotWait, drop_entry,
    prune_finished, pump_entry_li, resolve_entry,
  },
  net::SharedFd,
  uring::{DriverInner, MULTI_READY_MAX, abi::Sqe},
  waiter::release_parked,
};

/// First completion identifier a multishot accept entry may carry.
///
/// The identifier lives below `2^32`, a range no operation slot key can reach
/// because every live slot carries a generation of at least one in its upper
/// word. The low range is split into a 20-bit slot index and a 12-bit
/// generation, so a recycled slot never accepts a stale completion. A listener
/// that exhausts either field falls back to single-shot accept instead of
/// folding onto another identifier.
pub(crate) const UDATA_ACCEPT_BASE: u64 = 1 << 20;

/// Highest completion identifier a multishot accept entry may carry.
pub(crate) const UDATA_ACCEPT_MAX: u64 = u32::MAX as u64;

/// Bits an accept identifier reserves for the slot index.
const ACCEPT_IDX_BIT: u32 = 20;

/// Slot index field mask of an accept identifier.
const ACCEPT_IDX_MAX: u32 = (1 << ACCEPT_IDX_BIT) - 1;

/// Generation cap of an accept identifier, shared with the entry slab.
pub(crate) const ACCEPT_GEN_MAX: u32 = (1 << (u32::BITS - ACCEPT_IDX_BIT)) - 1;

/// Packs one slot key into the accept identifier range.
///
/// The slab caps generations at [`ACCEPT_GEN_MAX`], so only the slot index can
/// outgrow its field; the caller then retires the entry and lets the listener
/// use single-shot accept.
/// Packs one validated slot key into the accept identifier range.
#[inline]
fn pack_accept_udata(key: ReadyKey) -> u64 {
  (u64::from(key.r#gen) << ACCEPT_IDX_BIT) | u64::from(key.idx & ACCEPT_IDX_MAX)
}

#[inline]
pub(crate) fn accept_udata(key: ReadyKey) -> Option<u64> {
  (key.idx <= ACCEPT_IDX_MAX).then(|| pack_accept_udata(key))
}

/// Unpacks an accept identifier written by [`accept_udata`].
#[inline]
fn accept_key(user_data: u64) -> ReadyKey {
  ReadyKey::new(
    (user_data as u32) & ACCEPT_IDX_MAX,
    ((user_data >> ACCEPT_IDX_BIT) as u32) & ACCEPT_GEN_MAX,
  )
}

/// Resolves an accept identifier, rejecting any value outside its range.
#[inline]
pub(crate) fn accept_key_of(user_data: u64) -> Option<ReadyKey> {
  (UDATA_ACCEPT_BASE..=UDATA_ACCEPT_MAX)
    .contains(&user_data)
    .then(|| accept_key(user_data))
}

/// One multishot accept entry owned by a listener.
pub(crate) struct MultiAccept {
  /// Shared descriptor and arm flags.
  pub(crate) state: MultiShotState,
  /// `(st_dev, st_ino)` of the listening socket.
  ///
  /// Two descriptors for one underlying socket, such as a `dup` created by a
  /// listener handover, share this identity, so a second handle detects the
  /// existing entry and falls back to single-shot accept.
  id: Option<(u64, u64)>,
  /// Connections the kernel accepted that no caller has taken yet.
  ready_li: VecDeque<OwnedFd>,
}

impl MultiAccept {
  /// Whether the entry is currently armed in the kernel.
  #[inline]
  pub(crate) fn is_armed(&self) -> bool {
    self.state.armed
  }

  /// Whether the entry still needs an arm entry in the ring.
  #[inline]
  fn wants_arm(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.retired
      && !state.cancelling
      && self.ready_li.len() < MULTI_READY_MAX
  }
}

/// What one parked accept caller observed.
pub(crate) enum MultiAcceptOutcome {
  /// The kernel accepted one connection.
  Conn(OwnedFd),
  /// This listener has no multishot accept; the caller uses single-shot.
  Unsupported,
  /// The listener closed while the caller was parked.
  Closed,
}

impl MultiShotEntry for MultiAccept {
  type Item = OwnedFd;
  type Outcome = MultiAcceptOutcome;

  /// The accept entry leaves its slab at once so a handover can open a fresh
  /// one, and a descriptor the kernel opened for it then belongs to nobody.
  const RETIRE_ON_CLOSE: bool = true;
  const OWNS_LANDED_FD: bool = true;

  #[inline]
  fn state(&self) -> &MultiShotState {
    &self.state
  }

  #[inline]
  fn state_mut(&mut self) -> &mut MultiShotState {
    &mut self.state
  }

  #[inline]
  fn item_queue(&self) -> &VecDeque<OwnedFd> {
    &self.ready_li
  }

  #[inline]
  fn item_queue_mut(&mut self) -> &mut VecDeque<OwnedFd> {
    &mut self.ready_li
  }

  #[inline]
  fn idle(&self) -> Option<MultiAcceptOutcome> {
    self
      .state
      .retired
      .then_some(MultiAcceptOutcome::Unsupported)
  }

  #[inline]
  fn arm_wanted(&self) -> bool {
    self.wants_arm()
  }

  #[inline]
  fn finished(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.cancelling
      && self.ready_li.is_empty()
      && (state.retired || state.terminal.is_some())
  }

  fn build_arm(&mut self, key: ReadyKey) -> Option<Sqe> {
    let fd = self.state.fd.as_ref()?;
    let user_data = accept_udata(key)?;
    Some(
      Sqe::prep_accept_multi(fd.as_raw_fd(), SOCK_NONBLOCK | SOCK_CLOEXEC, user_data)
        .with_maybe_fixed(self.state.fixed_idx),
    )
  }

  #[inline]
  fn wrap_item(item: OwnedFd) -> MultiAcceptOutcome {
    MultiAcceptOutcome::Conn(item)
  }

  #[inline]
  fn retire(&mut self) {
    self.state.retired = true;
  }

  #[inline]
  fn set_terminal(&mut self, _code: i32) {
    // Every terminal accept error leaves the listener to the single-shot path
    // instead of replaying a per-socket error.
    self.state.retired = true;
  }

  #[inline]
  fn discard_completion(&mut self, _bid: Option<u16>, _res: i32, _buf_more: bool) {
    // A closing accept entry leaves the slab at once, so no completion ever
    // reaches it through the shared close branch.
  }

  fn take_completion(
    &mut self,
    _bid: Option<u16>,
    res: i32,
    _more: bool,
    _buf_more: bool,
  ) -> Completion<OwnedFd> {
    // SAFETY: the shared skeleton calls this only for `res >= 0`, which is a
    // descriptor this accept opened and no other owner exists yet.
    Completion::Item(unsafe { OwnedFd::from_raw_fd(res) })
  }

  #[inline]
  fn on_enobuf(&mut self) -> bool {
    self.state.retired = true;
    true
  }
}

/// Accept protocol the shared multishot skeleton drives.
pub(crate) struct AcceptPump;

impl MultiShotPump for AcceptPump {
  type Entry = MultiAccept;
  type Outcome = MultiAcceptOutcome;
  type Aux = ();

  #[inline]
  fn form_off(inner: &DriverInner) -> bool {
    inner.accept_multi_off
  }

  #[inline]
  fn off_outcome() -> Option<MultiAcceptOutcome> {
    Some(MultiAcceptOutcome::Unsupported)
  }

  #[inline]
  fn resolve(inner: &DriverInner, cached: u64, fd: &SharedFd, _aux: &()) -> Option<ReadyKey> {
    resolve_entry(
      &inner.accept_slab,
      &inner.fd_slab,
      cached,
      accept_key_of,
      fd,
      |entry| entry.entry_serves(fd),
    )
  }

  #[inline]
  fn entry_holds(inner: &DriverInner, fd: &SharedFd) -> bool {
    let udata = inner.fd_multi(fd.slot());
    (UDATA_ACCEPT_BASE..=UDATA_ACCEPT_MAX).contains(&udata)
  }

  #[inline]
  fn open(
    inner: &mut DriverInner,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    _aux: (),
  ) -> Result<ReadyKey, Vec<Waker>> {
    open_multi_accept(inner, fd, fixed_idx)
  }

  #[inline]
  fn queue_arm(inner: &mut DriverInner, key: ReadyKey) {
    inner.accept_need_arm_li.push(key);
  }

  #[inline]
  fn entry_mut(inner: &mut DriverInner, key: ReadyKey) -> Option<&mut MultiAccept> {
    inner.accept_slab.get_mut(key)
  }

  #[inline]
  fn take(inner: &mut DriverInner, key: ReadyKey) -> Option<MultiAccept> {
    inner.accept_slab.remove(key)
  }

  #[inline]
  fn pack(key: ReadyKey) -> u64 {
    pack_accept_udata(key)
  }

  #[inline]
  fn arm_on_pop(entry: &MultiAccept, _off: bool) -> bool {
    entry.wants_arm()
  }

  #[inline]
  fn empty(_entry: &mut MultiAccept, _off: bool) -> (bool, Option<MultiAcceptOutcome>) {
    // An armed entry parks its caller; a queue drain re-arms through the pop
    // decision above.
    (false, None)
  }

  #[inline]
  fn busy_outcome() -> MultiAcceptOutcome {
    MultiAcceptOutcome::Unsupported
  }

  #[inline]
  fn open_failed_outcome() -> MultiAcceptOutcome {
    MultiAcceptOutcome::Unsupported
  }

  #[inline]
  fn closed_outcome() -> MultiAcceptOutcome {
    MultiAcceptOutcome::Closed
  }

  fn unpark(driver: &Rc<RefCell<DriverInner>>, key: ReadyKey, token: u64) {
    release_parked(
      driver,
      key,
      token,
      |inner, key| {
        inner
          .accept_slab
          .get_mut(key)
          .map(|entry| &mut entry.state.waker)
      },
      prune_finished::<AcceptPump>,
    );
  }

  #[inline]
  fn completion_key(user_data: u64) -> ReadyKey {
    accept_key(user_data)
  }

  #[inline]
  fn cancel_key(key: ReadyKey) -> u64 {
    pack_accept_udata(key)
  }
}

/// Future that yields the next connection one listener accepts.
pub(crate) type MultiAcceptWait<'a> = MultiShotWait<'a, AcceptPump>;

/// Stores a multishot entry for `fd` and queues its arm.
///
/// The error carries the parked callers of a consumer this call retires; the
/// waiter wakes them before it reports the failure.
fn open_multi_accept(
  inner: &mut DriverInner,
  fd: SharedFd,
  fixed_idx: Option<u32>,
) -> Result<ReadyKey, Vec<Waker>> {
  let id = socket_id(fd.as_raw_fd());
  // The kernel allows one multishot accept consumer per socket and routes
  // every queued connection to it, so a second handle for the same socket
  // would starve and the first would swallow connections the other handle
  // needs to survive a handover. Retire the existing consumer instead.
  let mut wake_li = Vec::new();
  let mut stale = None;
  let mut replaced = false;
  if let Some(id) = id
    && let Some((old_key, entry)) = inner
      .accept_slab
      .iter_mut()
      .find(|(_, entry)| entry.id == Some(id))
  {
    replaced = true;
    entry.state.retired = true;
    if entry.state.armed && !entry.state.cancelling {
      // Cancel the kernel entry so later connections stay in the backlog for
      // this handle's single-shot accept. The entry stays armed until the
      // kernel reports the cancel's final completion.
      entry.state.cancelling = true;
      inner.cancel_li.push(pack_accept_udata(old_key));
    }
    // Wake parked callers so they observe the retirement at once and fall back
    // to single-shot accept after the driver borrow is released. The tokens
    // stay listed: pruning a disarmed entry only recycles it once the last
    // woken caller has polled the retirement away, so a kept token keeps the
    // entry alive until then instead of turning the wake into a hard close.
    entry.state.waker.wake_all(&mut wake_li);
    if !entry.state.armed {
      // No completion can retire a disarmed entry, so drop it now when no
      // caller is left to observe the retirement.
      stale = Some(old_key);
    }
  }
  if replaced {
    if let Some(old_key) = stale {
      prune_finished::<AcceptPump>(inner, old_key);
    }
    return Err(wake_li);
  }
  let slot = fd.slot();
  let key = inner.accept_slab.insert(MultiAccept {
    state: MultiShotState::new(fd, fixed_idx),
    id,
    ready_li: VecDeque::new(),
  });
  let Some(user_data) = accept_udata(key) else {
    // The index or generation outgrew the identifier; a single-shot accept
    // stays correct, while folding two listeners onto one tag would not.
    if let Some(entry) = inner.accept_slab.remove(key)
      && let Some(fd) = entry.state.fd
    {
      drop(fd.release_in(&mut inner.fd_slab));
    }
    return Err(Vec::new());
  };
  inner.set_fd_multi(slot, user_data);
  inner.accept_need_arm_li.push(key);
  Ok(key)
}

impl DriverInner {
  /// Removes every accept entry of `slot`, cancels its kernel operation and
  /// hands back its parked wakers so the caller wakes them outside this borrow.
  pub(crate) fn drop_multi_accept(&mut self, slot: u32) -> Vec<Waker> {
    drop_entry(
      &mut self.accept_slab,
      &mut self.fd_slab,
      &mut self.cancel_li,
      slot,
      accept_key_of,
      pack_accept_udata,
    )
  }

  /// Arms every multishot accept entry the dirty queue still names.
  pub(crate) fn pump_multi_accept(&mut self) -> IoResult<()> {
    pump_entry_li(
      &mut self.accept_slab,
      &mut self.accept_need_arm_li,
      &mut self.ring,
    )
  }
}

/// Identity of the socket behind `fd` as `(st_dev, st_ino)`.
#[inline]
fn socket_id(fd: RawFd) -> Option<(u64, u64)> {
  let mut st = MaybeUninit::<libc::stat>::uninit();
  // SAFETY: `st` is writable and `fd` is live for this call.
  if unsafe { libc::fstat(fd, st.as_mut_ptr()) } != 0 {
    return None;
  }
  // SAFETY: a successful `fstat` initialized every field of `st`.
  let st = unsafe { st.assume_init() };
  Some((st.st_dev, st.st_ino))
}
