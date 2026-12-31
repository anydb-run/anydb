use core::{
  ffi::c_void,
  hint::spin_loop,
  ptr,
  sync::atomic::{AtomicU32, Ordering, fence},
  time::Duration,
};
use std::{
  io,
  sync::{Mutex, PoisonError},
  thread,
  time::Instant,
};

use byte_hex::hex_pair;
use hio_trait::{ErrorKind, IoError, IoResult, WaitOutcome};
use ihash::{HashMap, HashMapExt};

use super::{
  ShmParkCtx, WAITER_CNT_MASK, unpack_waiter,
  wait_time::{INFINITE_MS, deadline_of, remaining_ms},
  waiter_word,
};

/// Named-semaphore slots per bucket; `epoch & 15` selects the current slot.
const WAITER_SLOT_CNT: u32 = 16;
const ERROR_TIMEOUT: u32 = 1460;
const WAIT_OBJECT_0: u32 = 0;
const WAIT_TIMEOUT: u32 = 258;
const SYNCHRONIZE: u32 = 0x0010_0000;
const SEMAPHORE_MODIFY_STATE: u32 = 0x0002;
/// Room for `Local\hio_park_`, 16 hex digits, `_bucket_slot`, and the NUL.
const NAME_BUF_LEN: usize = 64;

#[link(name = "kernel32")]
unsafe extern "system" {
  fn GetLastError() -> u32;
  fn CreateSemaphoreW(attr: *const c_void, initial: i32, max: i32, name: *const u16)
  -> *mut c_void;
  fn OpenSemaphoreW(access: u32, inherit: i32, name: *const u16) -> *mut c_void;
  fn ReleaseSemaphore(handle: *mut c_void, release: i32, prev: *mut i32) -> i32;
  fn WaitForSingleObject(handle: *mut c_void, ms: u32) -> u32;
  fn CloseHandle(handle: *mut c_void) -> i32;
}

#[link(name = "synchronization")]
unsafe extern "system" {
  fn WaitOnAddress(
    address: *const c_void,
    compare_address: *const c_void,
    address_size: usize,
    dw_milliseconds: u32,
  ) -> i32;
  fn WakeByAddressSingle(address: *const c_void);
  fn WakeByAddressAll(address: *const c_void);
}

/// Key of one rotating semaphore inside a single region: `(bucket, slot)`.
type SemKey = (usize, u8);

/// Handles of one [`super::ShmParkCtx`], opened on first use and closed when
/// that context drops.
///
/// Owning the handles on the context ties their lifetime to the mapping it was
/// built for: a process that maps and unmaps many regions releases each
/// region's semaphores instead of accumulating them in process-global state.
/// The key omits the region hash because one context serves one region.
pub(super) struct SemCache(Mutex<HashMap<SemKey, usize>>);

impl SemCache {
  pub(super) fn new() -> Self {
    Self(Mutex::new(HashMap::new()))
  }

  /// Opens or creates the named semaphore for `(bucket, slot)` and caches it.
  fn handle(&self, hash: u64, bucket: usize, slot: u8) -> IoResult<usize> {
    let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
    let key: SemKey = (bucket, slot);
    if let Some(&handle) = guard.get(&key) {
      return Ok(handle);
    }
    let mut name = [0u16; NAME_BUF_LEN];
    build_name(hash, bucket, slot, &mut name);
    // SAFETY: `name` is NUL-terminated and alive for the call; null attributes
    // request the default security descriptor.
    let mut handle = unsafe { CreateSemaphoreW(ptr::null(), 0, i32::MAX, name.as_ptr()) };
    if handle.is_null() {
      // Report the creation failure, not the second probe: a concurrent owner
      // can make `OpenSemaphoreW` succeed, but a failed open means the object
      // is genuinely unusable and the creation errno is the root cause.
      // SAFETY: `GetLastError` reads this thread's last-error slot only.
      let create_err = unsafe { GetLastError() };
      // SAFETY: same live NUL-terminated name; the semaphore may already exist.
      handle = unsafe { OpenSemaphoreW(SYNCHRONIZE | SEMAPHORE_MODIFY_STATE, 0, name.as_ptr()) };
      if handle.is_null() {
        return Err(IoError::from(io::Error::from_raw_os_error(
          create_err as i32,
        )));
      }
    }
    let cached = handle as usize;
    guard.insert(key, cached);
    Ok(cached)
  }
}

impl Drop for SemCache {
  fn drop(&mut self) {
    let map = self.0.get_mut().unwrap_or_else(PoisonError::into_inner);
    for (_, handle) in map.drain() {
      // SAFETY: every cached handle was opened by `SemCache::handle` and this
      // drop has exclusive access, so no waiter can be inside a wait on it.
      unsafe { CloseHandle(handle as *mut c_void) };
    }
  }
}

/// Writes an ASCII decimal `value` into `out`, returning the digit count.
fn write_dec(out: &mut [u16], mut value: usize) -> usize {
  let mut digit_buf = [0u8; 20];
  let mut digit_cnt = 0;
  loop {
    digit_buf[digit_cnt] = b'0' + (value % 10) as u8;
    digit_cnt += 1;
    value /= 10;
    if value == 0 {
      break;
    }
  }
  for (i, slot) in out.iter_mut().take(digit_cnt).enumerate() {
    *slot = u16::from(digit_buf[digit_cnt - 1 - i]);
  }
  digit_cnt
}

/// Writes the NUL-terminated session-local semaphore name for one slot.
fn build_name(hash: u64, bucket: usize, slot: u8, out: &mut [u16; NAME_BUF_LEN]) {
  const PREFIX: &[u8] = b"Local\\hio_park_";
  let mut n = 0;
  for &b in PREFIX {
    out[n] = u16::from(b);
    n += 1;
  }
  for byte in hash.to_be_bytes() {
    let [hi, lo] = hex_pair(byte);
    out[n] = u16::from(hi);
    out[n + 1] = u16::from(lo);
    n += 2;
  }
  out[n] = u16::from(b'_');
  n += 1;
  n += write_dec(&mut out[n..], bucket);
  out[n] = u16::from(b'_');
  n += 1;
  n += write_dec(&mut out[n..], usize::from(slot));
  out[n] = 0;
}

/// Process-local wait on the mapped address (`WaitOnAddress`).
pub(crate) fn wait_local_u32(
  atom: &AtomicU32,
  expected: u32,
  timeout: Option<Duration>,
) -> IoResult<WaitOutcome> {
  let addr = ptr::from_ref(atom).cast::<c_void>();
  let deadline = deadline_of(timeout);
  loop {
    if atom.load(Ordering::Acquire) != expected {
      return Ok(WaitOutcome::ValueMismatch);
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
      return Ok(WaitOutcome::TimedOut);
    }
    let ms = remaining_ms(deadline, Instant::now()).unwrap_or(INFINITE_MS);
    let cmp = expected;
    // SAFETY: `addr` and `cmp` reference 4-byte live storage for the call.
    let ok = unsafe { WaitOnAddress(addr, ptr::from_ref(&cmp).cast::<c_void>(), 4, ms) };
    if ok != 0 {
      return Ok(WaitOutcome::Woken);
    }
    // SAFETY: reads the thread-local last error right after a failed wait.
    if unsafe { GetLastError() } != ERROR_TIMEOUT {
      // A failed wait cannot make progress; report it instead of spinning.
      return Err(IoError::from(io::Error::last_os_error()));
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
      return Ok(WaitOutcome::TimedOut);
    }
  }
}

/// Process-local wake of one or every waiter on the mapped address.
pub(crate) fn wake_local(atom: &AtomicU32, all: bool) {
  let addr = ptr::from_ref(atom).cast::<c_void>();
  if all {
    // SAFETY: `addr` stays valid for the call.
    unsafe { WakeByAddressAll(addr) };
  } else {
    // SAFETY: `addr` stays valid for the call.
    unsafe { WakeByAddressSingle(addr) };
  }
}

/// Bucket of `atom` inside the bound shared region.
fn bucket_of<const BUCKET: usize>(
  ctx: &ShmParkCtx<'_, BUCKET>,
  atom: &AtomicU32,
) -> IoResult<usize> {
  if !ctx.table.is_initialized() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let rel = ctx
    .rel_offset(atom)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?;
  Ok(ctx.table.bucket_of(rel))
}

/// Outcome of [`register_waiter`].
enum Register {
  Waiter { epoch: u32, handle: usize },
  TimedOut,
}

/// Registers this waiter in the current epoch, returning its epoch and the
/// semaphore handle pinned for that epoch.
///
/// The handle is opened before the count increment publishes the registration.
/// A waker that observes this waiter therefore finds its named object alive in
/// this process, even when the waker's own context drops right after releasing
/// the permit; otherwise the object could be destroyed with the permit still in
/// it and a bucket-collision peer would never wake.
///
/// The count and epoch live in one word, so the CAS either observes the
/// registration in epoch `E` or retries after a waker advanced to `E + 1`; a
/// retry reopens the slot of the new epoch before publishing again.
///
/// A saturated bucket cannot accept this waiter until a waker drains it. That
/// stall honors `deadline` so a finite wait still ends in `TimedOut`; without a
/// deadline the caller waits indefinitely for the drain, as its contract says.
fn register_waiter<const BUCKET: usize>(
  ctx: &ShmParkCtx<'_, BUCKET>,
  cnt_atom: &AtomicU32,
  hash: u64,
  bucket: usize,
  deadline: Option<Instant>,
) -> IoResult<Register> {
  let mut spin_cnt = 0u32;
  loop {
    let cur = cnt_atom.load(Ordering::SeqCst);
    let (epoch, cnt) = unpack_waiter(cur);
    if cnt == WAITER_CNT_MASK {
      // A full bucket cannot take another waiter; yield until the waker drains it.
      if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok(Register::TimedOut);
      }
      if spin_cnt < 64 {
        spin_cnt += 1;
        spin_loop();
      } else {
        thread::yield_now();
      }
      continue;
    }
    let slot = (epoch & (WAITER_SLOT_CNT - 1)) as u8;
    let handle = ctx.sem.handle(hash, bucket, slot)?;
    let next = waiter_word(epoch, cnt + 1);
    if cnt_atom
      .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
      .is_ok()
    {
      return Ok(Register::Waiter { epoch, handle });
    }
  }
}

/// Drops this waiter's registration while its epoch is still current.
///
/// Returns `true` when this call decremented the count. A waker that already
/// advanced the epoch cleared the whole batch, so it must not be decremented
/// again and this returns `false`.
fn release_waiter(cnt_atom: &AtomicU32, my_epoch: u32) -> bool {
  let mut cur = cnt_atom.load(Ordering::SeqCst);
  loop {
    let (epoch, cnt) = unpack_waiter(cur);
    if epoch != my_epoch || cnt == 0 {
      return false;
    }
    let next = waiter_word(epoch, cnt - 1);
    match cnt_atom.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
      Ok(_) => return true,
      Err(observed) => cur = observed,
    }
  }
}

/// Leaves a wait without consuming a permit: de-registers in the current
/// epoch, or reclaims the permit a waker released for a superseded one.
fn leave_wait(cnt_atom: &AtomicU32, my_epoch: u32, handle: usize) {
  let current = unpack_waiter(cnt_atom.load(Ordering::SeqCst)).0 == my_epoch;
  if current && release_waiter(cnt_atom, my_epoch) {
    return;
  }
  // Either the epoch had already advanced, or it advanced between the check
  // and the CAS. Both mean the waker counted this registration and owes it a
  // permit on `handle`, so take back at most that one.
  // SAFETY: `handle` is a live cached semaphore handle.
  unsafe { WaitForSingleObject(handle as *mut c_void, 0) };
}

/// Cross-process shared wait through the region counter plus named semaphore.
///
/// Each `(hash, bucket)` rotates `WAITER_SLOT_CNT` semaphores keyed
/// by `epoch & 15`. A waker first advances the epoch and clears the batch
/// count, then releases one permit per old-batch waiter on the old slot. Once
/// a waiter wakes from a superseded slot it always re-registers on the newest
/// slot, so it can never consume a second permit owed to a same-batch peer.
pub(crate) fn wait_shared_u32<const BUCKET: usize>(
  ctx: &ShmParkCtx<'_, BUCKET>,
  atom: &AtomicU32,
  expected: u32,
  timeout: Option<Duration>,
) -> IoResult<WaitOutcome> {
  // Settle the trivial outcomes before touching the registry: an unchanged
  // value and a zero timeout both leave nothing to wait for.
  if atom.load(Ordering::Acquire) != expected {
    return Ok(WaitOutcome::ValueMismatch);
  }
  if timeout == Some(Duration::ZERO) {
    return Ok(WaitOutcome::TimedOut);
  }
  let bucket = bucket_of(ctx, atom)?;
  let hash = ctx.table.region_hash;
  let cnt_atom = &ctx.table.wait_cnt_li[bucket];
  let deadline = deadline_of(timeout);
  loop {
    let Register::Waiter {
      epoch: my_epoch,
      handle,
    } = register_waiter(ctx, cnt_atom, hash, bucket, deadline)?
    else {
      return Ok(WaitOutcome::TimedOut);
    };
    // Recheck after registration: a waker that published before the count
    // increment sees a positive count and releases a permit, so no wake is lost.
    if atom.load(Ordering::SeqCst) != expected {
      leave_wait(cnt_atom, my_epoch, handle);
      return Ok(WaitOutcome::ValueMismatch);
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
      leave_wait(cnt_atom, my_epoch, handle);
      return Ok(WaitOutcome::TimedOut);
    }
    let ms = remaining_ms(deadline, Instant::now()).unwrap_or(INFINITE_MS);
    // Wait once on this epoch's slot: re-entering the same semaphore after a
    // spurious wake could steal a permit from a still-parking same-batch peer.
    // SAFETY: `handle` is a live cached semaphore handle.
    let rc = unsafe { WaitForSingleObject(handle as *mut c_void, ms) };
    match rc {
      WAIT_OBJECT_0 => {
        // Still in `my_epoch` means a surplus permit from an earlier round.
        // If the epoch moved on, the waker already cleared this batch.
        let _ = release_waiter(cnt_atom, my_epoch);
        if atom.load(Ordering::Acquire) != expected {
          return Ok(WaitOutcome::Woken);
        }
        // Bucket collision: another address consumed the wake. Re-register on
        // the newest epoch slot instead of draining the old semaphore.
      }
      WAIT_TIMEOUT => {
        let expired = deadline.is_some_and(|dl| Instant::now() >= dl);
        leave_wait(cnt_atom, my_epoch, handle);
        if expired {
          return Ok(WaitOutcome::TimedOut);
        }
      }
      _ => {
        // A failed wait cannot make progress; report it instead of spinning.
        leave_wait(cnt_atom, my_epoch, handle);
        return Err(IoError::from(io::Error::last_os_error()));
      }
    }
  }
}

/// Cross-process shared wake of the waiters registered on `atom`'s bucket.
///
/// `wake_one` and `wake_all` advance the bucket epoch and release one permit
/// per registered waiter rather than a single permit, because two unrelated
/// addresses can hash into the same bucket: a lone permit could wake the
/// wrong waiter and strand the target. Waiters that only received a peer's
/// permit recheck their own value and re-park on the new epoch slot.
pub(crate) fn wake_shared<const BUCKET: usize>(
  ctx: &ShmParkCtx<'_, BUCKET>,
  atom: &AtomicU32,
  _all: bool,
) -> IoResult<()> {
  let bucket = bucket_of(ctx, atom)?;
  let hash = ctx.table.region_hash;
  let cnt_atom = &ctx.table.wait_cnt_li[bucket];
  // Order the caller's value store before the waiter-count transition.
  fence(Ordering::SeqCst);
  loop {
    let cur = cnt_atom.load(Ordering::SeqCst);
    let (epoch, cnt) = unpack_waiter(cur);
    if cnt == 0 {
      return Ok(());
    }
    // Resolve the old slot before the CAS so a failed create cannot lose the wake.
    let handle = ctx
      .sem
      .handle(hash, bucket, (epoch & (WAITER_SLOT_CNT - 1)) as u8)?;
    // Clear the batch and advance the epoch in one step, then release the
    // permits on the superseded slot.
    let next = waiter_word(epoch.wrapping_add(1), 0);
    if cnt_atom
      .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
      .is_err()
    {
      continue;
    }
    // `unpack_waiter` masks the count to `0..=WAITER_CNT_MASK`, so it fits `i32`.
    let release = cnt as i32;
    // SAFETY: `handle` is a live cached semaphore handle with modify access.
    let rc = unsafe { ReleaseSemaphore(handle as *mut c_void, release, ptr::null_mut()) };
    if rc == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    return Ok(());
  }
}
