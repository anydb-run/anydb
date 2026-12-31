//! macOS hardware topology probing, QoS placement and monotonic clock.
//!
//! Apple Silicon splits its cores into performance and efficiency classes, and
//! macOS exposes no hard CPU core pinning system call. The backend therefore
//! derives the class of every logical CPU from the `hw.perflevel*` sysctls,
//! applies quality-of-service classes to the event loop and background workers,
//! and rejects hard CPU pinning requests as unsupported.

#![cfg(target_os = "macos")]

use std::{
  env,
  ffi::{CStr, c_int, c_uint},
  io,
  mem::size_of,
  num::NonZeroU32,
  ptr,
};

use hio_trait::{
  Clock, CoreKind, CpuInfo, IoError, IoResult, NumaId, ProfileEnv, ProfilePreset, Topology,
};
use libc::{CLOCK_UPTIME_RAW, clockid_t, sysctlbyname};

use crate::tune;

/// Environment switch a launcher sets when the machine runs on battery power.
const ENV_LOW_POWER: &str = "HIO_LOW_POWER";

/// Byte length of the stack buffer that backs one perflevel sysctl key.
const KEY_BUF_LEN: usize = 64;
/// Prefix shared by every perflevel sysctl key.
const KEY_PREFIX: &[u8] = b"hw.perflevel";
/// Trailing field of the perflevel logical CPU count key.
const KEY_LOGICAL: &[u8] = b"logicalcpu";
/// Trailing field of the perflevel physical CPU count key.
const KEY_PHYSICAL: &[u8] = b"physicalcpu";

unsafe extern "C" {
  fn clock_gettime_nsec_np(clock_id: clockid_t) -> u64;
  fn pthread_set_qos_class_self_np(qos_class: c_uint, relative_priority: c_int) -> c_int;
}

/// Nanoseconds elapsed on the unsleeping monotonic clock.
///
/// `CLOCK_UPTIME_RAW` is served from the commpage, so sampling it costs no
/// system call and stays monotonic across the life of the process.
pub fn mono_now_ns() -> u64 {
  // SAFETY: the call reads a fixed commpage clock and returns the count, so it
  // neither dereferences a caller pointer nor writes any memory.
  unsafe { clock_gettime_nsec_np(CLOCK_UPTIME_RAW) }
}

/// Failure reported for a probe that names a topology this backend cannot
/// represent.
///
/// `IoError` carries no message, only the portable kind, so the call sites keep
/// their explanatory text as a comment.
#[inline]
fn invalid_cfg() -> IoError {
  IoError::from(io::ErrorKind::InvalidInput)
}

/// Applies a quality-of-service class to the calling thread.
///
/// `pthread_set_qos_class_self_np` targets the calling thread directly, so a
/// backend never needs a handle to its own thread. A platform that does not
/// classify threads rejects the call, and the caller treats that as a
/// best-effort miss rather than an error.
pub(crate) fn set_qos(qos: c_uint) -> IoResult<()> {
  // SAFETY: the call only rewrites the QoS class of the calling thread and
  // dereferences no caller pointer.
  let rc = unsafe { pthread_set_qos_class_self_np(qos, 0) };
  if rc == 0 {
    Ok(())
  } else {
    Err(IoError::from(io::Error::from_raw_os_error(rc)))
  }
}

/// Applies the loop class to the calling thread, best effort.
pub fn apply_event_loop_qos() {
  let _ = set_qos(tune::event_loop_qos());
}

/// Applies the utility class to the calling worker thread, best effort.
pub fn apply_background_qos() {
  let _ = set_qos(tune::background_qos());
}

/// Worker hook that moves a blocking or file thread onto the utility class.
///
/// The function matches `hio_exec::BlockingCfg::worker_init`, so a runtime can
/// install it with `with_worker_init(Some(background_worker_init))`. A rejected
/// class leaves the worker running with the inherited class instead of failing
/// the pool.
pub fn background_worker_init() {
  apply_background_qos();
}

/// Base page the kernel maps and reclaims whole spans with.
///
/// `hw.pagesize` is the authoritative sysctl on Darwin; a missing answer falls
/// back to the cached `hio_buf::page_byte` probe and then to the 4 KiB minimum,
/// so a sandboxed process never sees a zero page.
pub fn probe_page_byte() -> u32 {
  let fallback = u32::try_from(hio_buf::page_byte()).unwrap_or(u32::MAX);
  tune::page_byte_from(sysctl_u32(c"hw.pagesize"), fallback)
}

/// Whether the process should stay in the interrupt-driven power profile.
///
/// macOS Low Power Mode has no stable sysctl, so the launcher states it through
/// `HIO_LOW_POWER`. An absent, empty or `0` value reports `false`, which keeps
/// the conservative polling rules of the runtime; an unlinked IORegistry probe
/// must never turn a battery machine into a busy-polling one by accident.
pub fn probe_low_power() -> bool {
  tune::env_flag_os(env::var_os(ENV_LOW_POWER).as_deref())
}

/// Builds the pure profile inputs of this host.
///
/// The derivation only reads the base page and the preset; the runtime builder
/// applies the power and polling gates to an explicit wait policy separately.
pub fn profile_env(preset: ProfilePreset) -> ProfileEnv {
  ProfileEnv::new(probe_page_byte()).with_preset(preset)
}

/// Commpage backed monotonic clock of the backend.
#[derive(Debug, Clone, Copy, Default)]
pub struct MacClock;

impl Clock for MacClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    mono_now_ns()
  }
}

/// Hardware facts of the machine as this process sees it.
#[derive(Debug, Clone)]
pub struct MacTopo {
  /// Allowed logical CPUs, ordered by dense `id`.
  cpu_li: Vec<CpuInfo>,
}

impl Topology for MacTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self {
      cpu_li: probe_cpu_li()?,
    })
  }

  #[inline]
  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    // macOS has no exclusive CPU pinning syscall; Mach `THREAD_AFFINITY_POLICY`
    // and QoS classes are scheduler hints only and must never pose as hard pins.
    Err(IoError::from(io::ErrorKind::Unsupported))
  }

  fn pin_verify(_cpu: u16) -> bool {
    false
  }
}

/// Discovers the logical CPUs and their core class.
fn probe_cpu_li() -> IoResult<Vec<CpuInfo>> {
  if let Some(level_cnt) = sysctl_u32(c"hw.nperflevels").filter(|&cnt| cnt >= 1) {
    return level_cpu_li(level_cnt);
  }
  fallback_cpu_li()
}

/// Collects the CPUs of every perflevel, level zero being the performance one.
fn level_cpu_li(level_cnt: u32) -> IoResult<Vec<CpuInfo>> {
  let mut cpu_li = Vec::new();
  let mut base_phys = 0;
  for level in 0..level_cnt {
    let mut logical_buf = [0; KEY_BUF_LEN];
    let Some(logical_key) = perf_level_key(&mut logical_buf, level, KEY_LOGICAL) else {
      return Err(invalid_cfg());
    };
    let logical_cnt = sysctl_u32(logical_key)
      .and_then(NonZeroU32::new)
      .ok_or_else(invalid_cfg)?;
    let mut phys_buf = [0; KEY_BUF_LEN];
    let Some(phys_key) = perf_level_key(&mut phys_buf, level, KEY_PHYSICAL) else {
      return Err(invalid_cfg());
    };
    let phys_cnt = sysctl_u32(phys_key)
      .and_then(NonZeroU32::new)
      .ok_or_else(invalid_cfg)?;
    let kind = if level == 0 {
      CoreKind::Perf
    } else {
      CoreKind::Eff
    };
    push_level_cpu_li(&mut cpu_li, kind, logical_cnt, phys_cnt, &mut base_phys)?;
  }
  Ok(cpu_li)
}

/// Collects every CPU as a performance core when the perflevel tree is absent.
fn fallback_cpu_li() -> IoResult<Vec<CpuInfo>> {
  let logical_cnt = sysctl_u32(c"hw.logicalcpu")
    .or_else(|| sysctl_u32(c"hw.ncpu"))
    .and_then(NonZeroU32::new)
    .ok_or_else(invalid_cfg)?;
  let phys_cnt = sysctl_u32(c"hw.physicalcpu")
    .and_then(NonZeroU32::new)
    .ok_or_else(invalid_cfg)?;
  let mut cpu_li = Vec::new();
  let mut base_phys = 0;
  push_level_cpu_li(
    &mut cpu_li,
    CoreKind::Perf,
    logical_cnt,
    phys_cnt,
    &mut base_phys,
  )?;
  Ok(cpu_li)
}

/// Appends one perflevel's logical CPUs and advances the physical core base.
fn push_level_cpu_li(
  cpu_li: &mut Vec<CpuInfo>,
  kind: CoreKind,
  logical_cnt: NonZeroU32,
  phys_cnt: NonZeroU32,
  base_phys: &mut u16,
) -> IoResult<()> {
  let phys_step = u16::try_from(phys_cnt.get()).map_err(|_| invalid_cfg())?;
  let level_base = *base_phys;
  *base_phys = level_base.checked_add(phys_step).ok_or_else(invalid_cfg)?;
  for ix in 0..logical_cnt.get() {
    let id = u16::try_from(cpu_li.len()).map_err(|_| invalid_cfg())?;
    let off = u16::try_from(ix % phys_cnt).map_err(|_| invalid_cfg())?;
    let smt_group = level_base.checked_add(off).ok_or_else(invalid_cfg)?;
    cpu_li.push(CpuInfo {
      id,
      kind,
      numa: NumaId(0),
      smt_group,
    });
  }
  Ok(())
}

/// Reads one integer sysctl by name, requiring exactly a 32-bit result.
fn sysctl_u32(name: &CStr) -> Option<u32> {
  let mut val = 0u32;
  let mut len = size_of::<u32>();
  // SAFETY: `name` is a valid NUL-terminated key, and `val` with `len` describe
  // one writable `u32` that the kernel may fill; the new-value arguments are
  // unused and therefore null.
  let rc = unsafe {
    sysctlbyname(
      name.as_ptr(),
      (&raw mut val).cast(),
      &raw mut len,
      ptr::null_mut(),
      0,
    )
  };
  (rc >= 0 && len == size_of::<u32>()).then_some(val)
}

/// Builds `hw.perflevel{level}.{field}` as a NUL-terminated stack string.
fn perf_level_key<'a>(
  buf: &'a mut [u8; KEY_BUF_LEN],
  level: u32,
  field: &[u8],
) -> Option<&'a CStr> {
  let mut pos = 0;
  key_push(buf, &mut pos, KEY_PREFIX)?;
  key_push_u32(buf, &mut pos, level)?;
  key_push(buf, &mut pos, b".")?;
  key_push(buf, &mut pos, field)?;
  *buf.get_mut(pos)? = 0;
  CStr::from_bytes_until_nul(buf.get(..=pos)?).ok()
}

/// Appends `part` to `buf` at `pos`, keeping one byte for the NUL terminator.
fn key_push(buf: &mut [u8; KEY_BUF_LEN], pos: &mut usize, part: &[u8]) -> Option<()> {
  let end = pos.checked_add(part.len())?;
  if end >= KEY_BUF_LEN {
    return None;
  }
  buf.get_mut(*pos..end)?.copy_from_slice(part);
  *pos = end;
  Some(())
}

/// Appends the decimal form of `val` to `buf` at `pos`.
fn key_push_u32(buf: &mut [u8; KEY_BUF_LEN], pos: &mut usize, mut val: u32) -> Option<()> {
  let mut digit = [0; 10];
  let mut ix = digit.len();
  loop {
    ix -= 1;
    digit[ix] = b'0' + (val % 10) as u8;
    val /= 10;
    if val == 0 {
      break;
    }
  }
  key_push(buf, pos, digit.get(ix..)?)
}
