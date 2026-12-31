use core::{
  ffi::c_void,
  mem::transmute,
  sync::atomic::{AtomicU32, Ordering},
  time::Duration,
};
use std::{io, sync::OnceLock};

use hio_trait::{ErrorKind, IoError, IoResult, SyncScope, WaitOutcome};
use libc::{EINTR, ENOENT, ETIMEDOUT, RTLD_DEFAULT, c_char, c_int, dlsym};

const OS_SYNC_WAIT_ON_ADDRESS_NONE: u32 = 0x0000_0000;
const OS_SYNC_WAIT_ON_ADDRESS_SHARED: u32 = 0x0000_0001;
const OS_SYNC_WAKE_BY_ADDRESS_NONE: u32 = 0x0000_0000;
const OS_SYNC_WAKE_BY_ADDRESS_SHARED: u32 = 0x0000_0001;
const OS_CLOCK_MACH_ABSOLUTE_TIME: u32 = 32;

type WaitFn = unsafe extern "C" fn(*mut c_void, u64, usize, u32) -> c_int;
type WaitDeadlineFn = unsafe extern "C" fn(*mut c_void, u64, usize, u32, u32, u64) -> c_int;
type WakeFn = unsafe extern "C" fn(*mut c_void, usize, u32) -> c_int;

#[repr(C)]
struct MachTimebaseInfo {
  numer: u32,
  denom: u32,
}

unsafe extern "C" {
  fn mach_absolute_time() -> u64;
  fn mach_timebase_info(info: *mut MachTimebaseInfo) -> c_int;
}

#[derive(Clone, Copy)]
pub(crate) struct ApiTable {
  wait: WaitFn,
  wait_deadline: WaitDeadlineFn,
  wake_any: WakeFn,
  wake_all: WakeFn,
}

/// `numer`/`denom` on success, the XNU `kern_return_t` status otherwise.
type Timebase = Result<(u32, u32), i32>;

static API_TABLE: OnceLock<Option<ApiTable>> = OnceLock::new();
static TIMEBASE: OnceLock<Timebase> = OnceLock::new();

#[inline]
fn resolve_sym(name: &[u8]) -> *mut c_void {
  // SAFETY: `name` is static NUL-terminated ASCII resolved from `RTLD_DEFAULT`.
  unsafe { dlsym(RTLD_DEFAULT, name.as_ptr().cast::<c_char>()) }
}

/// Resolves the wait-on-address table once and caches it for every later call.
pub(crate) fn api() -> Option<&'static ApiTable> {
  API_TABLE.get_or_init(load_api).as_ref()
}

fn load_api() -> Option<ApiTable> {
  let w = resolve_sym(b"os_sync_wait_on_address\0");
  let wd = resolve_sym(b"os_sync_wait_on_address_with_deadline\0");
  let wa = resolve_sym(b"os_sync_wake_by_address_any\0");
  let wal = resolve_sym(b"os_sync_wake_by_address_all\0");
  if w.is_null() || wd.is_null() || wa.is_null() || wal.is_null() {
    return None;
  }
  // SAFETY: pointers returned by `dlsym` preserve function provenance and match `<os/os_sync_wait_on_address.h>`.
  unsafe {
    Some(ApiTable {
      wait: transmute::<*mut c_void, WaitFn>(w),
      wait_deadline: transmute::<*mut c_void, WaitDeadlineFn>(wd),
      wake_any: transmute::<*mut c_void, WakeFn>(wa),
      wake_all: transmute::<*mut c_void, WakeFn>(wal),
    })
  }
}

fn timebase_numer_denom() -> IoResult<(u32, u32)> {
  match *TIMEBASE.get_or_init(|| {
    let mut info = MachTimebaseInfo { numer: 0, denom: 0 };
    // SAFETY: writable stack struct passed to XNU `mach_timebase_info`.
    let ret = unsafe { mach_timebase_info(&raw mut info) };
    if ret == 0 {
      Ok((info.numer, info.denom))
    } else {
      Err(ret)
    }
  }) {
    Ok(v) => Ok(v),
    // `kern_return_t` is XNU's own status space, not an errno, so it is carried
    // as the portable kind plus the raw code instead of being dressed up as one.
    Err(code) => Err(IoError::from_os(ErrorKind::Other, code)),
  }
}

fn compute_abs_deadline(dur: Duration) -> IoResult<u64> {
  let (numer, denom) = timebase_numer_denom()?;
  // SAFETY: `mach_absolute_time` reads monotonic CPU tick counter cleanly.
  let now = unsafe { mach_absolute_time() };
  let ns = dur.as_nanos();
  let tick_cnt = ns.saturating_mul(u128::from(denom)) / u128::from(numer);
  let tick_u64 = u64::try_from(tick_cnt).unwrap_or(u64::MAX);
  Ok(now.saturating_add(tick_u64))
}

#[inline]
fn wait_flag(scope: SyncScope) -> u32 {
  match scope {
    SyncScope::ProcessLocal => OS_SYNC_WAIT_ON_ADDRESS_NONE,
    SyncScope::CrossProcessShared => OS_SYNC_WAIT_ON_ADDRESS_SHARED,
  }
}

#[inline]
fn wake_flag(scope: SyncScope) -> u32 {
  match scope {
    SyncScope::ProcessLocal => OS_SYNC_WAKE_BY_ADDRESS_NONE,
    SyncScope::CrossProcessShared => OS_SYNC_WAKE_BY_ADDRESS_SHARED,
  }
}

impl ApiTable {
  /// Blocks while `*atom == expected`, honouring the wait scope and timeout.
  pub(crate) fn wait_u32(
    &self,
    scope: SyncScope,
    atom: &AtomicU32,
    expected: u32,
    timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome> {
    let flag = wait_flag(scope);
    let addr = atom.as_ptr().cast::<c_void>();
    let deadline = timeout.map(compute_abs_deadline).transpose()?;

    loop {
      if atom.load(Ordering::Acquire) != expected {
        return Ok(WaitOutcome::ValueMismatch);
      }
      if let Some(dl) = deadline {
        // SAFETY: monotonic clock query takes no pointers.
        if unsafe { mach_absolute_time() } >= dl {
          return Ok(WaitOutcome::TimedOut);
        }
      }
      let ret = match deadline {
        Some(dl) => {
          // SAFETY: `addr` points to a 4-byte aligned `AtomicU32` alive during wait.
          unsafe {
            (self.wait_deadline)(
              addr,
              u64::from(expected),
              4,
              flag,
              OS_CLOCK_MACH_ABSOLUTE_TIME,
              dl,
            )
          }
        }
        None => {
          // SAFETY: `addr` points to a 4-byte aligned `AtomicU32` alive during wait.
          unsafe { (self.wait)(addr, u64::from(expected), 4, flag) }
        }
      };
      if ret >= 0 {
        return Ok(WaitOutcome::Woken);
      }
      let err = IoError::from(io::Error::last_os_error());
      match err.raw_os_error() {
        Some(ETIMEDOUT) => return Ok(WaitOutcome::TimedOut),
        Some(EINTR) => continue,
        _ => return Err(err),
      }
    }
  }

  /// Wakes one waiter on `atom`.
  pub(crate) fn wake_one(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    let addr = atom.as_ptr().cast::<c_void>();
    // SAFETY: `addr` names a live 4-byte aligned `AtomicU32`.
    let ret = unsafe { (self.wake_any)(addr, 4, wake_flag(scope)) };
    if ret == 0 {
      return Ok(());
    }
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() == Some(ENOENT) {
      return Ok(());
    }
    Err(err)
  }

  /// Wakes every waiter on `atom`.
  pub(crate) fn wake_all(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    let addr = atom.as_ptr().cast::<c_void>();
    // SAFETY: `addr` names a live 4-byte aligned `AtomicU32`.
    let ret = unsafe { (self.wake_all)(addr, 4, wake_flag(scope)) };
    if ret == 0 {
      return Ok(());
    }
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() == Some(ENOENT) {
      return Ok(());
    }
    Err(err)
  }
}

pub(crate) fn wait_u32(
  scope: SyncScope,
  atom: &AtomicU32,
  expected: u32,
  timeout: Option<Duration>,
) -> IoResult<WaitOutcome> {
  let Some(api) = api() else {
    return Err(IoError::new(ErrorKind::Unsupported));
  };
  api.wait_u32(scope, atom, expected, timeout)
}

pub(crate) fn wake_one(scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
  let Some(api) = api() else {
    return Err(IoError::new(ErrorKind::Unsupported));
  };
  api.wake_one(scope, atom)
}

pub(crate) fn wake_all(scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
  let Some(api) = api() else {
    return Err(IoError::new(ErrorKind::Unsupported));
  };
  api.wake_all(scope, atom)
}
