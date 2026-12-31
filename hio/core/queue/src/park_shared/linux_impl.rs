use core::{
  mem::size_of_val,
  ptr,
  sync::atomic::{AtomicU32, Ordering},
  time::Duration,
};
use std::io;

use hio_trait::{IoError, IoResult, NS_PER_SEC, SyncScope, WaitOutcome};
use libc::{
  CLOCK_MONOTONIC, EAGAIN, EINTR, ETIMEDOUT, FUTEX_BITSET_MATCH_ANY, FUTEX_WAIT_BITSET, FUTEX_WAKE,
  SYS_futex, c_int, c_long, clock_gettime, syscall, timespec,
};

const FUTEX_PRIVATE_FLAG: c_int = 128;
const FUTEX_WAIT_BITSET_PRIVATE: c_int = FUTEX_WAIT_BITSET | FUTEX_PRIVATE_FLAG;
const FUTEX_WAKE_PRIVATE: c_int = FUTEX_WAKE | FUTEX_PRIVATE_FLAG;
fn abs_deadline(timeout: Duration) -> IoResult<timespec> {
  let mut ts = timespec {
    tv_sec: 0,
    tv_nsec: 0,
  };
  // SAFETY: writable stack `timespec` populated from monotonic clock.
  if unsafe { clock_gettime(CLOCK_MONOTONIC, &raw mut ts) } != 0 {
    // A silent `{0, 0}` would put the deadline in the past and turn every
    // `FUTEX_WAIT_BITSET` into an immediate `ETIMEDOUT`, i.e. a busy park that
    // reports a timeout that never elapsed.
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // `time_t` is 32-bit on some ABIs and 64-bit on others, and `tv_nsec` is a
  // `c_long`; compute in `u64` so the arithmetic is identical on every ABI,
  // then saturate into the platform `time_t` width instead of wrapping.
  // `CLOCK_MONOTONIC` is never negative, so the unsigned view is exact.
  let add_sec = timeout.as_secs();
  let add_nsec = u64::from(timeout.subsec_nanos());
  let base_sec = ts.tv_sec as u64;
  let base_nsec = ts.tv_nsec as u64;
  let sum_nsec = base_nsec.saturating_add(add_nsec);
  let sec = base_sec
    .saturating_add(add_sec)
    .saturating_add(sum_nsec / NS_PER_SEC);
  // `libc::time_t` is deprecated on musl (libc #1848), so derive the signed
  // maximum of the field's own type instead of naming the alias.
  let sec_max = (1_u64 << (size_of_val(&ts.tv_sec) * 8 - 1)) - 1;
  Ok(timespec {
    tv_sec: sec.min(sec_max) as _,
    // The remainder is always in `0..NS_PER_SEC`, which fits every `c_long`.
    tv_nsec: (sum_nsec % NS_PER_SEC) as c_long,
  })
}

pub(crate) fn wait_u32(
  scope: SyncScope,
  atom: &AtomicU32,
  expected: u32,
  timeout: Option<Duration>,
) -> IoResult<WaitOutcome> {
  let op = match scope {
    SyncScope::ProcessLocal => FUTEX_WAIT_BITSET_PRIVATE,
    SyncScope::CrossProcessShared => FUTEX_WAIT_BITSET,
  };
  let dl = timeout.map(abs_deadline).transpose()?;
  loop {
    if atom.load(Ordering::Acquire) != expected {
      return Ok(WaitOutcome::ValueMismatch);
    }
    let ts_ptr = dl.as_ref().map_or(ptr::null(), ptr::from_ref);
    // SAFETY: `SYS_futex` `FUTEX_WAIT_BITSET` inspects `atom` and `ts_ptr`
    // cleanly. Every argument is widened to `c_long` because musl's `syscall`
    // always consumes six `long` values from its `va_list`: passing a pointer
    // or an `i32` where it reads a `long` is undefined behaviour.
    let ret = unsafe {
      syscall(
        SYS_futex,
        atom.as_ptr().addr() as c_long,
        c_long::from(op),
        // `as` rather than `From`: `c_long` is `i32` on 32-bit Linux, and
        // the kernel compares the raw bits, so the signed view is exact.
        expected as c_long,
        ts_ptr.addr() as c_long,
        0 as c_long,
        c_long::from(FUTEX_BITSET_MATCH_ANY),
      )
    };
    if ret == 0 {
      return Ok(WaitOutcome::Woken);
    }
    let err = IoError::from(io::Error::last_os_error());
    match err.raw_os_error() {
      Some(EAGAIN) => return Ok(WaitOutcome::ValueMismatch),
      Some(ETIMEDOUT) => return Ok(WaitOutcome::TimedOut),
      Some(EINTR) => continue,
      _ => return Err(err),
    }
  }
}

pub(crate) fn wake_one(scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
  let op = match scope {
    SyncScope::ProcessLocal => FUTEX_WAKE_PRIVATE,
    SyncScope::CrossProcessShared => FUTEX_WAKE,
  };
  // SAFETY: wakes up to 1 waiter parked on `atom`; all six arguments are
  // widened to `c_long` so musl's variadic wrapper reads matching slots.
  let ret = unsafe {
    syscall(
      SYS_futex,
      atom.as_ptr().addr() as c_long,
      c_long::from(op),
      1 as c_long,
      0 as c_long,
      0 as c_long,
      0 as c_long,
    )
  };
  if ret < 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}

pub(crate) fn wake_all(scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
  let op = match scope {
    SyncScope::ProcessLocal => FUTEX_WAKE_PRIVATE,
    SyncScope::CrossProcessShared => FUTEX_WAKE,
  };
  // SAFETY: wakes all waiters parked on `atom`; all six arguments are widened
  // to `c_long` so musl's variadic wrapper reads matching slots.
  let ret = unsafe {
    syscall(
      SYS_futex,
      atom.as_ptr().addr() as c_long,
      c_long::from(op),
      c_long::from(c_int::MAX),
      0 as c_long,
      0 as c_long,
      0 as c_long,
    )
  };
  if ret < 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(())
}
