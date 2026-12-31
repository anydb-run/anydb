//! Windows IOCP idle batch watch using 512B-aligned wake pages and owned
//! zero-byte `WSARecv` readiness probes.
//!
//! Each `WakePage` aligns to 512 bytes so a `RawWaker` points directly to a
//! 4-byte `Cell<u32>` generation entry (`&gen_li[local_idx]`), eliminating the
//! per-slot page pointer and monomorphization over caller metadata `T`.

use std::{
  array::from_fn,
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::poll_fn,
  mem::{forget, size_of},
  ptr::{self, NonNull},
  rc::{Rc, Weak},
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use hio_slab::{IN_FLIGHT_GEN_MAX, PAGE_SLOT_CNT, PagedGenSlab, SlabKey, SlotKey};
use hio_trait::{
  IdleEvent, IdleKey, IdleParkResult, IdlePollDriver, IoError, IoResult, assert_align, assert_size,
};

use crate::{
  WinDriver, WinSock, ZeroRecvProbe,
  iocp::{CancelTarget, abandon_slot_in},
};

/// Maximum synchronous re-arm attempts on spurious `WSAEWOULDBLOCK` peeks.
const MAX_SPURIOUS_REARM: usize = 8;

/// Alignment of each [`WakePage`] in bytes (exact power of two > `size_of::<WakePage>()`).
const WAKE_PAGE_ALIGN: usize = 512;

/// Mask separating page base (`& !MASK`) and byte offset (`& MASK`) inside [`WakePage`].
const WAKE_PAGE_MASK: usize = WAKE_PAGE_ALIGN - 1;

/// Bytes of the `gen_li` array: the only region a waker pointer may name.
const WAKE_SLOT_BYTE: usize = PAGE_SLOT_CNT * size_of::<Cell<u32>>();

/// Mask of the byte offset inside `gen_li`.
const WAKE_SLOT_MASK: usize = WAKE_SLOT_BYTE - 1;

const _: () = assert!(WAKE_SLOT_BYTE <= WAKE_PAGE_ALIGN);

/// Low 30 bits of `probe_meta` store the non-zero generation of `probe_idx`.
const PROBE_GEN_MASK: u32 = IN_FLIGHT_GEN_MAX;
/// `probe_meta` bit 30: readiness has already been classified inline.
const BIT_READY: u32 = 1 << 30;
/// `probe_meta` bit 31: classified readiness is EOF/error (`hup = true`).
const BIT_HUP: u32 = 1 << 31;

/// Static waker vtable dispatching IOCP slot completions into a non-generic [`WakeState`].
static WAKE_VTABLE: RawWakerVTable =
  RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

/// Shared non-generic readiness queue touched by [`WakePage`] raw wakers.
struct WakeState {
  /// FIFO queue of slot keys signaled by IOCP harvest.
  ready_queue: VecDeque<SlabKey>,
  /// Per-slot bitset preventing duplicate pushes of the same `index` into `ready_queue`.
  queued_bit_li: Vec<u64>,
  /// Active `idle_wait` task waker parked while `ready_queue` was empty.
  waiter: Option<Waker>,
}

impl WakeState {
  /// Creates an empty wake state.
  fn new() -> Self {
    Self {
      ready_queue: VecDeque::new(),
      queued_bit_li: Vec::new(),
      waiter: None,
    }
  }

  /// Marks `index` queued if clear and returns whether it transitioned to queued.
  #[inline]
  fn test_and_set_queued(&mut self, index: usize) -> bool {
    let word_idx = index / 64;
    if self.queued_bit_li.len() <= word_idx {
      self.queued_bit_li.resize(word_idx + 1, 0);
    }
    let bit = 1u64 << (index % 64);
    let prev = self.queued_bit_li[word_idx];
    if (prev & bit) != 0 {
      return false;
    }
    self.queued_bit_li[word_idx] = prev | bit;
    true
  }

  /// Clears the queued bit for `index`.
  #[inline]
  fn clear_queued(&mut self, index: usize) {
    let word_idx = index / 64;
    if let Some(word) = self.queued_bit_li.get_mut(word_idx) {
      *word &= !(1u64 << (index % 64));
    }
  }

  /// Enqueues `key` if not already queued, returning any waiting task waker.
  #[inline]
  fn enqueue(&mut self, key: SlabKey) -> Option<Waker> {
    if self.test_and_set_queued(key.idx as usize) {
      self.ready_queue.push_back(key);
    }
    self.waiter.take()
  }
}

/// 512B-aligned wake page storing 64 4-byte slot generations at byte offset `0`.
///
/// Storing `gen_li` first at offset `0` lets a `RawWaker` point straight to
/// `gen_li[local_idx]` and recover the page base with `addr & !511`.
#[repr(C, align(512))]
struct WakePage {
  /// Encoded generation of each slot, or `0` once disarmed/closed.
  gen_li: [Cell<u32>; PAGE_SLOT_CNT],
  /// Flat index of slot 0 on this page (`page_idx * PAGE_SLOT_CNT`).
  base_idx: u32,
  /// Active reference count: 1 for `WakePageHandle` plus 1 per live `Waker`.
  ref_cnt: Cell<u32>,
  /// Shared wake queue owner.
  owner: Weak<RefCell<WakeState>>,
}

assert_size!(WakePage, 512);
assert_align!(WakePage, 512);

/// Owning handle to one heap-allocated [`WakePage`], keeping `ref_cnt >= 1` while held.
struct WakePageHandle(NonNull<WakePage>);

impl WakePageHandle {
  /// Allocates a new 512B-aligned page with `ref_cnt = 1`.
  fn new(page_idx: usize, owner: Weak<RefCell<WakeState>>) -> Self {
    let boxed = Box::new(WakePage {
      gen_li: from_fn(|_| Cell::new(0)),
      base_idx: (page_idx * PAGE_SLOT_CNT) as u32,
      ref_cnt: Cell::new(1),
      owner,
    });
    // SAFETY: `Box::into_raw` returns a non-null, 512B-aligned allocation.
    let ptr = unsafe { NonNull::new_unchecked(Box::into_raw(boxed)) };
    Self(ptr)
  }

  /// Sets the generation tag of `local_idx` and builds a `RawWaker` handle to it.
  fn make_waker(&self, local_idx: usize, r#gen: u32) -> Waker {
    // SAFETY: `self.0` points to a live `WakePage` whose `ref_cnt >= 1`.
    let page = unsafe { self.0.as_ref() };
    page.gen_li[local_idx].set(r#gen);
    page.ref_cnt.set(page.ref_cnt.get() + 1);
    // Cast directly from `*mut WakePage` (preserving full 512B allocation provenance)
    // to slot `local_idx` at offset `local_idx * 4`.
    // SAFETY: `local_idx < PAGE_SLOT_CNT` stays inside `gen_li` at offset `0..256`.
    let slot_ptr = unsafe { self.0.as_ptr().cast::<Cell<u32>>().add(local_idx) };
    // SAFETY: `WAKE_VTABLE` upholds every `RawWaker` clone/wake/drop invariant.
    unsafe { Waker::from_raw(RawWaker::new(slot_ptr.cast(), &WAKE_VTABLE)) }
  }

  /// Clears the generation tag of `local_idx` when a slot is unparked or closed.
  #[inline]
  fn clear_gen(&self, local_idx: usize, expected_gen: u32) {
    // SAFETY: `self.0` points to a live `WakePage`.
    let cell = unsafe { &self.0.as_ref().gen_li[local_idx] };
    if cell.get() == expected_gen {
      cell.set(0);
    }
  }
}

impl Drop for WakePageHandle {
  fn drop(&mut self) {
    // SAFETY: `self.0` owns one count on `WakePage::ref_cnt`.
    unsafe { release_wake_page(self.0.as_ptr()) };
  }
}

/// Decrements `page.ref_cnt` and frees the boxed [`WakePage`] when it hits `0`.
unsafe fn release_wake_page(page_ptr: *const WakePage) {
  // SAFETY: `page_ptr` addresses a live `WakePage` with `ref_cnt >= 1`.
  let page = unsafe { &*page_ptr };
  let cur = page.ref_cnt.get();
  if cur == 1 {
    // SAFETY: final count dropped; allocation came from `Box::into_raw`.
    drop(unsafe { Box::from_raw(page_ptr.cast_mut()) });
  } else {
    page.ref_cnt.set(cur - 1);
  }
}

/// Recovers `(page_ptr, local_idx)` from a `WakePage` slot pointer using strict provenance.
#[inline]
fn decode_slot_ptr(ptr: *const ()) -> (*const WakePage, usize) {
  let local_idx = (ptr.addr() & WAKE_SLOT_MASK) / size_of::<Cell<u32>>();
  let page_ptr = ptr
    .map_addr(|addr| addr & !WAKE_PAGE_MASK)
    .cast::<WakePage>();
  (page_ptr, local_idx)
}

/// Clones a raw waker handle by retaining the enclosing [`WakePage`].
unsafe fn waker_clone(ptr: *const ()) -> RawWaker {
  let (page_ptr, _) = decode_slot_ptr(ptr);
  // SAFETY: `page_ptr` addresses a live `WakePage` with `ref_cnt >= 1`.
  let page = unsafe { &*page_ptr };
  page.ref_cnt.set(page.ref_cnt.get() + 1);
  RawWaker::new(ptr, &WAKE_VTABLE)
}

/// Consumes a raw waker, queuing its slot and decrementing its page reference.
unsafe fn waker_wake(ptr: *const ()) {
  // SAFETY: forwarding the same valid slot pointer before dropping its reference.
  unsafe {
    waker_wake_by_ref(ptr);
    waker_drop(ptr);
  }
}

/// Marks the slot queued in [`WakeState`] and wakes any active `idle_wait` waiter.
unsafe fn waker_wake_by_ref(ptr: *const ()) {
  let (page_ptr, local_idx) = decode_slot_ptr(ptr);
  // SAFETY: `page_ptr` addresses a live `WakePage` over all 512 bytes.
  let page = unsafe { &*page_ptr };
  let r#gen = page.gen_li[local_idx].get();
  if r#gen == 0 {
    return;
  }
  let Some(wake_rc) = page.owner.upgrade() else {
    return;
  };
  let key = SlabKey::new(page.base_idx + local_idx as u32, r#gen);
  let waiter = wake_rc.borrow_mut().enqueue(key);
  if let Some(waiter) = waiter {
    waiter.wake();
  }
}

/// Releases one retained reference held by a `Waker`.
unsafe fn waker_drop(ptr: *const ()) {
  let (page_ptr, _) = decode_slot_ptr(ptr);
  // SAFETY: balances one `ref_cnt` increment in `make_waker` / `waker_clone`.
  unsafe { release_wake_page(page_ptr) };
}

/// Compact handle for one parked Windows socket plus an inline 8-byte probe slot key.
///
/// The `Drop` impl abandons any pending zero-byte `WSARecv` slot before `sock`
/// drops and closes the underlying Winsock handle.
#[repr(C)]
struct ParkedHandle {
  sock: WinSock,
  probe_idx: u32,
  probe_meta: u32,
}

impl ParkedHandle {
  #[inline]
  const fn new(sock: WinSock) -> Self {
    Self {
      sock,
      probe_idx: 0,
      probe_meta: 0,
    }
  }

  #[inline]
  const fn probe_slot(&self) -> Option<SlotKey> {
    let r#gen = self.probe_meta & PROBE_GEN_MASK;
    if r#gen == 0 {
      None
    } else {
      Some(SlotKey::new(self.probe_idx, r#gen))
    }
  }

  #[inline]
  fn set_probe_slot(&mut self, slot: Option<SlotKey>) {
    let flags = self.probe_meta & !PROBE_GEN_MASK;
    match slot {
      Some(key) => {
        debug_assert!(key.r#gen > 0 && key.r#gen <= PROBE_GEN_MASK);
        self.probe_idx = key.idx;
        self.probe_meta = flags | (key.r#gen & PROBE_GEN_MASK);
      }
      None => {
        self.probe_meta = flags;
      }
    }
  }

  #[inline]
  fn take_probe_slot(&mut self) -> Option<SlotKey> {
    let key = self.probe_slot();
    self.probe_meta &= !PROBE_GEN_MASK;
    key
  }

  #[inline]
  fn take_ready(&mut self) -> Option<bool> {
    if (self.probe_meta & BIT_READY) == 0 {
      return None;
    }
    let hup = (self.probe_meta & BIT_HUP) != 0;
    self.probe_meta &= !(BIT_READY | BIT_HUP);
    Some(hup)
  }

  #[inline]
  fn set_ready(&mut self, hup: bool) {
    self.probe_meta |= BIT_READY | if hup { BIT_HUP } else { 0 };
  }

  #[inline]
  fn cancel_probe(&mut self) {
    let Some(key) = self.take_probe_slot() else {
      return;
    };
    if let Some(rc) = self.sock.owner().upgrade() {
      abandon_slot_in(
        &rc,
        key,
        CancelTarget::Overlapped(self.sock.raw_handle()),
        (),
      );
    }
  }

  /// Cancels any pending probe and yields the live `WinSock`.
  #[inline]
  fn into_sock(mut self) -> WinSock {
    self.cancel_probe();
    // SAFETY: `self.sock` is initialized and `forget(self)` prevents a second drop.
    let sock = unsafe { ptr::read(&raw const self.sock) };
    forget(self);
    sock
  }
}

impl Drop for ParkedHandle {
  #[inline]
  fn drop(&mut self) {
    self.cancel_probe();
  }
}

/// Compact parked Windows TCP socket + inline state `T`.
struct ParkedWin<T> {
  handle: ParkedHandle,
  user: T,
}

#[cfg(target_pointer_width = "64")]
assert_size!(ParkedWin<()>, 32);

/// Batch watch set of parked Windows TCP connections and inline caller state `T`.
pub struct WinIdleSet<T = ()> {
  /// Parked sockets indexed by generation-guarded slot keys.
  slab: PagedGenSlab<ParkedWin<T>>,
  /// 512B-aligned wake pages matching live `slab` pages.
  wake_page_li: Vec<Option<WakePageHandle>>,
  /// Non-generic queue shared with `WakePage` wakers.
  wake: Rc<RefCell<WakeState>>,
}

impl<T> WinIdleSet<T> {
  /// Ensures a [`WakePageHandle`] exists for `key` and returns a `Waker` bound to it.
  fn make_slot_waker(
    wake: &Rc<RefCell<WakeState>>,
    wake_page_li: &mut Vec<Option<WakePageHandle>>,
    key: SlabKey,
  ) -> Waker {
    let idx = key.idx as usize;
    let page_idx = idx / PAGE_SLOT_CNT;
    let local_idx = idx % PAGE_SLOT_CNT;
    if wake_page_li.len() <= page_idx {
      wake_page_li.resize_with(page_idx + 1, || None);
    }
    let owner = Rc::downgrade(wake);
    let page = wake_page_li[page_idx].get_or_insert_with(|| WakePageHandle::new(page_idx, owner));
    page.make_waker(local_idx, key.r#gen)
  }

  /// Clears the wake generation tag of `key` when a slot leaves the set.
  #[inline]
  fn clear_slot_waker(&self, key: SlabKey) {
    let idx = key.idx as usize;
    if let Some(Some(page)) = self.wake_page_li.get(idx / PAGE_SLOT_CNT) {
      page.clear_gen(idx % PAGE_SLOT_CNT, key.r#gen);
    }
  }
}

/// Outcome of driving a freshly armed or woken probe into pending or ready state.
enum ProbeStep {
  /// Probe remains pending on IOCP with its active `SlotKey`.
  Pending(Option<SlotKey>),
  /// Readiness has been classified (`true` = peer EOF/error).
  Ready(bool),
}

/// Polls `sock`'s zero-byte `WSARecv` probe until pending or classified.
///
/// Passing `None` starts from an inline-completed initial probe and skips
/// straight to `peek_read_hup`, re-arming only on spurious `WSAEWOULDBLOCK`.
/// A probe that leaves this function ready is dropped, which cancels its slot.
fn drive_arm<'a>(
  driver: &WinDriver,
  sock: &'a WinSock,
  mut probe: Option<ZeroRecvProbe<'a>>,
  waker: &Waker,
) -> ProbeStep {
  let mut cx = Context::from_waker(waker);
  for _ in 0..MAX_SPURIOUS_REARM {
    if let Some(mut cur) = probe.take() {
      let res = match cur.poll(&mut cx) {
        Poll::Pending => return ProbeStep::Pending(cur.into_slot()),
        Poll::Ready(res) => res,
      };
      if res.is_err() {
        return ProbeStep::Ready(true);
      }
    }
    if let Some(hup) = WinDriver::peek_read_hup(sock) {
      return ProbeStep::Ready(hup);
    }
    let next = match ZeroRecvProbe::arm(driver, sock) {
      Ok(next) => next,
      Err(_) => return ProbeStep::Ready(true),
    };
    probe = Some(next);
  }
  ProbeStep::Ready(false)
}

/// Arms `probe_slot` for `key`, stores its state and returns the waiter to wake.
fn arm_slot<T>(
  driver: &WinDriver,
  set: &mut WinIdleSet<T>,
  key: SlabKey,
  probe_slot: Option<SlotKey>,
) -> Option<Waker> {
  let WinIdleSet {
    slab,
    wake_page_li,
    wake,
  } = set;
  let Some(entry) = slab.get_mut(key) else {
    return None;
  };
  let waker = WinIdleSet::<T>::make_slot_waker(wake, wake_page_li, key);
  let probe =
    probe_slot.map(|slot_key| ZeroRecvProbe::from_slot(driver, &entry.handle.sock, slot_key));
  match drive_arm(driver, &entry.handle.sock, probe, &waker) {
    ProbeStep::Pending(slot_key) => {
      entry.handle.set_probe_slot(slot_key);
      None
    }
    ProbeStep::Ready(hup) => {
      entry.handle.set_ready(hup);
      wake.borrow_mut().enqueue(key)
    }
  }
}

/// Maps the opaque contract key back to its generation-checked slab slot.
#[inline]
const fn slot(key: IdleKey) -> SlabKey {
  SlabKey::decode(key.to_u64())
}

impl IdlePollDriver for WinDriver {
  type IdleSet<T> = WinIdleSet<T>;

  fn idle_set_new<T>(&self) -> IoResult<Self::IdleSet<T>> {
    Ok(WinIdleSet {
      slab: PagedGenSlab::new(),
      wake_page_li: Vec::new(),
      wake: Rc::new(RefCell::new(WakeState::new())),
    })
  }

  #[inline]
  fn idle_len<T>(set: &Self::IdleSet<T>) -> usize {
    set.slab.len()
  }

  #[inline]
  fn idle_page_cnt<T>(set: &Self::IdleSet<T>) -> usize {
    set.slab.page_cnt()
  }

  fn idle_park<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    sock: Self::Sock,
    meta: T,
  ) -> IdleParkResult<(Self::Sock, T)> {
    // Extract the slot token before moving `sock` into the slab so no borrow
    // of `sock` remains live across the move or on the early error return.
    let probe_slot = match ZeroRecvProbe::arm(self, &sock).map(ZeroRecvProbe::into_slot) {
      Ok(slot_key) => slot_key,
      Err(err) => return Err(((sock, meta), err)),
    };
    let key = set.slab.insert(ParkedWin {
      handle: ParkedHandle::new(sock),
      user: meta,
    });
    if let Some(waiter) = arm_slot(self, set, key, probe_slot) {
      waiter.wake();
    }
    Ok(IdleKey::from_u64(key.encode()))
  }

  #[inline]
  fn idle_get<T>(set: &Self::IdleSet<T>, key: IdleKey) -> Option<&T> {
    set.slab.get(slot(key)).map(|entry| &entry.user)
  }

  #[inline]
  fn idle_get_mut<T>(set: &mut Self::IdleSet<T>, key: IdleKey) -> Option<&mut T> {
    set.slab.get_mut(slot(key)).map(|entry| &mut entry.user)
  }

  #[inline]
  fn idle_try_recv<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key: IdleKey,
    buf: &mut [u8],
  ) -> IoResult<usize> {
    let Some(entry) = set.slab.get(slot(key)) else {
      return Err(IoError::closed());
    };
    WinDriver::try_recv_sock(&entry.handle.sock, buf)
  }

  #[inline]
  fn idle_try_send<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key: IdleKey,
    buf: &[u8],
  ) -> IoResult<usize> {
    let Some(entry) = set.slab.get(slot(key)) else {
      return Err(IoError::closed());
    };
    WinDriver::try_send_sock(&entry.handle.sock, buf)
  }

  fn idle_rearm<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> IoResult<()> {
    let sk = slot(key);
    let probe_slot = {
      let Some(entry) = set.slab.get(sk) else {
        return Err(IoError::closed());
      };
      if entry.handle.probe_slot().is_some() || (entry.handle.probe_meta & BIT_READY) != 0 {
        return Ok(());
      }
      ZeroRecvProbe::arm(self, &entry.handle.sock)?.into_slot()
    };
    if let Some(waiter) = arm_slot(self, set, sk, probe_slot) {
      waiter.wake();
    }
    Ok(())
  }

  fn idle_unpark<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> IoResult<(Self::Sock, T)> {
    set.clear_slot_waker(slot(key));
    let Some(parked) = set.slab.remove(slot(key)) else {
      return Err(IoError::closed());
    };
    set.wake.borrow_mut().clear_queued(slot(key).idx as usize);
    Ok((parked.handle.into_sock(), parked.user))
  }

  fn idle_close<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> Option<T> {
    set.clear_slot_waker(slot(key));
    let parked = set.slab.remove(slot(key))?;
    set.wake.borrow_mut().clear_queued(slot(key).idx as usize);
    Some(parked.user)
  }

  #[inline]
  fn idle_has_reclaim<T>(set: &Self::IdleSet<T>) -> bool {
    set.slab.has_reclaimable()
  }

  fn idle_rearm_batch<T>(&self, set: &mut Self::IdleSet<T>, key_li: &[IdleKey]) -> IoResult<()> {
    let mut first_err = None;
    let mut deferred_waiter: Option<Waker> = None;
    for &key in key_li {
      let sk = slot(key);
      let probe_slot = {
        let Some(entry) = set.slab.get(sk) else {
          if first_err.is_none() {
            first_err = Some(IoError::closed());
          }
          continue;
        };
        if entry.handle.probe_slot().is_some() || (entry.handle.probe_meta & BIT_READY) != 0 {
          continue;
        }
        match ZeroRecvProbe::arm(self, &entry.handle.sock) {
          Ok(probe) => probe.into_slot(),
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err);
            }
            continue;
          }
        }
      };
      if let Some(waker) = arm_slot(self, set, sk, probe_slot) {
        deferred_waiter = Some(waker);
      }
    }
    if let Some(waiter) = deferred_waiter {
      waiter.wake();
    }
    if let Some(err) = first_err {
      Err(err)
    } else {
      Ok(())
    }
  }

  fn idle_close_batch<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key_li: &[IdleKey],
    mut on_meta: impl FnMut(T),
  ) -> usize {
    let mut closed = 0usize;
    for &key in key_li {
      let sk = slot(key);
      set.clear_slot_waker(sk);
      let Some(parked) = set.slab.remove(sk) else {
        continue;
      };
      set.wake.borrow_mut().clear_queued(sk.idx as usize);
      let ParkedWin { handle, user } = parked;
      drop(handle);
      on_meta(user);
      closed += 1;
    }
    closed
  }

  fn idle_reclaim<T>(&self, set: &mut Self::IdleSet<T>) -> usize {
    let WinIdleSet {
      slab,
      wake_page_li,
      wake,
      ..
    } = set;
    let freed = slab.reclaim_idle_with(crate::mono_now_ns(), |page_idx| {
      if let Some(slot) = wake_page_li.get_mut(page_idx) {
        *slot = None;
      }
    });
    while wake_page_li.last().is_some_and(Option::is_none) {
      wake_page_li.pop();
    }
    if (wake_page_li.is_empty() && wake_page_li.capacity() > 0)
      || (wake_page_li.capacity() > PAGE_SLOT_CNT
        && wake_page_li.len() * 4 <= wake_page_li.capacity())
    {
      wake_page_li.shrink_to_fit();
    }
    let mut wake_inner = wake.borrow_mut();
    if wake_inner.ready_queue.is_empty() && wake_inner.ready_queue.capacity() > PAGE_SLOT_CNT {
      wake_inner.ready_queue.shrink_to_fit();
    }
    let keep_words = slab.capacity().div_ceil(PAGE_SLOT_CNT);
    if wake_inner.queued_bit_li.len() > keep_words {
      wake_inner.queued_bit_li.truncate(keep_words);
      if wake_inner.queued_bit_li.capacity() > PAGE_SLOT_CNT {
        wake_inner.queued_bit_li.shrink_to_fit();
      }
    }
    freed
  }

  async fn idle_wait<'a, T>(
    &'a self,
    set: &'a mut Self::IdleSet<T>,
    out: &'a mut [IdleEvent],
  ) -> IoResult<usize> {
    if out.is_empty() {
      return Ok(0);
    }
    let WinIdleSet {
      slab,
      wake_page_li,
      wake,
    } = set;
    poll_fn(|cx| {
      let mut cnt = 0usize;
      while cnt < out.len() {
        let Some(key) = wake.borrow_mut().ready_queue.pop_front() else {
          break;
        };
        let Some(entry) = slab.get_mut(key) else {
          // Stale queued entry from a removed slot: skip without clearing any
          // bit that a newer generation in this slot may already own.
          continue;
        };
        wake.borrow_mut().clear_queued(key.idx as usize);
        let ready = if let Some(hup) = entry.handle.take_ready() {
          Some(hup)
        } else if let Some(slot_key) = entry.handle.take_probe_slot() {
          let waker = WinIdleSet::<T>::make_slot_waker(wake, wake_page_li, key);
          let probe = ZeroRecvProbe::from_slot(self, &entry.handle.sock, slot_key);
          match drive_arm(self, &entry.handle.sock, Some(probe), &waker) {
            ProbeStep::Pending(next_slot) => {
              entry.handle.set_probe_slot(next_slot);
              None
            }
            ProbeStep::Ready(hup) => Some(hup),
          }
        } else {
          None
        };
        if let Some(hup) = ready {
          out[cnt] = IdleEvent {
            key: IdleKey::from_u64(key.encode()),
            hup,
          };
          cnt += 1;
        }
      }
      if cnt > 0 {
        Poll::Ready(Ok(cnt))
      } else {
        // The replaced waiter leaves the borrow before it is dropped: its
        // destructor is user code and may re-enter the loop.
        let displaced = {
          let mut parked = wake.borrow_mut();
          match &parked.waiter {
            // A repeated poll from the same task keeps the parked clone.
            Some(cur) if cur.will_wake(cx.waker()) => None,
            _ => parked.waiter.replace(cx.waker().clone()),
          }
        };
        drop(displaced);
        Poll::Pending
      }
    })
    .await
  }
}
