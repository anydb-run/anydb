//! Windows hardware topology probing, processor-group pinning and monotonic
//! clock.
//!
//! Windows spreads logical CPUs over processor groups of at most 64 CPUs, so a
//! plain affinity mask cannot name a CPU past the first group. The backend
//! therefore encodes a CPU as `group << 6 | bit`, reports the NUMA node and
//! physical-core class of every allowed logical CPU, and pins threads through
//! the group-aware `SetThreadGroupAffinity` call.

#![cfg(target_os = "windows")]

use std::{
  ffi::c_void,
  io,
  mem::{align_of, offset_of, size_of},
  ptr, slice,
  sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering},
  },
};

use hio_trait::{Clock, CoreKind, CpuInfo, IoError, IoResult, NS_PER_SEC, NumaId, Topology};
use windows_sys::Win32::{
  Foundation::{ERROR_INSUFFICIENT_BUFFER, ERROR_INVALID_PARAMETER},
  System::{
    Kernel::PROCESSOR_NUMBER,
    Performance::{QueryPerformanceCounter, QueryPerformanceFrequency},
    Power::{GetSystemPowerStatus, SYSTEM_POWER_STATUS},
    SystemInformation::{
      GROUP_AFFINITY, GetLogicalProcessorInformationEx, LOGICAL_PROCESSOR_RELATIONSHIP,
      NUMA_NODE_RELATIONSHIP, PROCESSOR_RELATIONSHIP, RelationNumaNode, RelationNumaNodeEx,
      RelationProcessorCore, SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX,
    },
    Threading::{
      GetCurrentProcess, GetCurrentThread, GetProcessAffinityMask, GetProcessGroupAffinity,
      GetThreadGroupAffinity, GetThreadInformation, SetThreadGroupAffinity,
      SetThreadIdealProcessorEx, SetThreadInformation, SetThreadPriority,
      THREAD_POWER_THROTTLING_CURRENT_VERSION, THREAD_POWER_THROTTLING_EXECUTION_SPEED,
      THREAD_POWER_THROTTLING_STATE, THREAD_PRIORITY_NORMAL, ThreadPowerThrottling,
    },
  },
};

/// Builds the error reported when the machine reports a topology this backend
/// cannot honour.
#[inline]
fn invalid_cfg(txt: &'static str) -> IoError {
  IoError::invalid_input(txt)
}

/// In-group CPU index bits of a processor-group CPU id.
const CPU_BIT_CNT: u32 = 6;
/// Mask that extracts the in-group CPU bit from a CPU id.
const CPU_BIT_MASK: u16 = (1 << CPU_BIT_CNT) - 1;
/// Logical CPUs one processor group can address.
const GROUP_CPU_CNT: u32 = 1 << CPU_BIT_CNT;
/// Smallest processor group number that no longer fits in a `u16` CPU id.
const GROUP_NUM_MAX: u16 = 1 << (u16::BITS - CPU_BIT_CNT);
/// Attempts spent re-querying a topology buffer the kernel outgrew.
const QUERY_TRY_CNT: usize = 4;
/// Bit of `SYSTEM_POWER_STATUS::SystemStatusFlag` set while battery saver runs.
const BATTERY_SAVER_BIT: u8 = 1;
/// `SYSTEM_POWER_STATUS::ACLineStatus` value reported when AC power is offline.
const AC_OFFLINE: u8 = 0;

/// Cached ticks-per-second of the performance counter.
static QPC_FREQ: OnceLock<u64> = OnceLock::new();

/// Byte offset of the union payload inside a topology record.
///
/// Every relationship body (`NUMA_NODE_RELATIONSHIP`,
/// `PROCESSOR_RELATIONSHIP`, …) starts where the record's `Anonymous` union
/// starts, so the walker hands `visit` the bytes from this offset on and all
/// field offsets inside a body are relative to the relationship struct itself.
const REC_BODY_OFF: usize = offset_of!(SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX, Anonymous);

/// A record buffer only stays aligned when the storage alignment covers the
/// widest record field, which is a pointer-sized affinity mask.
const _: () = assert!(
  align_of::<usize>() >= align_of::<SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(),
  "the word buffer must align every topology record",
);

/// The body the walker passes must begin at the relationship's first field, so
/// offsets measured from the body equal offsets inside the relationship struct.
const _: () = assert!(
  offset_of!(NUMA_NODE_RELATIONSHIP, NodeNumber) == 0,
  "the NUMA node payload must start at the record body",
);

/// The record header (`Relationship` and `Size`) must fit before the payload.
const _: () = assert!(
  REC_BODY_OFF >= size_of::<u32>() * 2,
  "the record payload must follow the relationship header",
);

/// Nanoseconds elapsed on the unsleeping monotonic clock.
///
/// The performance counter runs at a constant frequency, so the cached
/// frequency turns its ticks into nanoseconds without a system call beyond the
/// counter read itself.
pub fn mono_now_ns() -> u64 {
  let freq = qpc_freq();
  // `QueryPerformanceFrequency` has no documented failure mode on a supported
  // Windows release; a zero here means the clock is frozen at the epoch, so
  // every deadline derived from this source is instantly expired and the loop
  // degrades to spinning instead of ever sleeping. Debug builds surface that
  // firmware/hypervisor breakage at the probe site instead.
  debug_assert!(freq != 0, "QueryPerformanceFrequency must not fail");
  if freq == 0 {
    return 0;
  }
  let mut tick = 0i64;
  // SAFETY: `tick` is a writable out-parameter and the call only writes it.
  if unsafe { QueryPerformanceCounter(&raw mut tick) } == 0 {
    return 0;
  }
  // Widen before multiplying so the tick times a billion can never overflow
  // the intermediate, whichever frequency the firmware reports. A frequency
  // small enough to push the quotient past `u64` saturates instead of wrapping.
  let ns = tick.max(0) as u128 * u128::from(NS_PER_SEC) / u128::from(freq);
  u64::try_from(ns).unwrap_or(u64::MAX)
}

/// Reads the performance-counter frequency once per process.
fn qpc_freq() -> u64 {
  *QPC_FREQ.get_or_init(|| {
    let mut freq = 0i64;
    // SAFETY: `freq` is a writable out-parameter and the call only writes it.
    if unsafe { QueryPerformanceFrequency(&raw mut freq) } == 0 {
      return 0;
    }
    u64::try_from(freq).unwrap_or(0)
  })
}

/// Reports whether Windows asks applications to trade throughput for power.
///
/// Battery saver sets the battery-saver status bit, and running on battery
/// alone is already a low-power state. A failed or unknown query reports
/// `false`, so the caller keeps the balanced tuning profile instead of guessing.
pub fn low_power() -> bool {
  let mut status = SYSTEM_POWER_STATUS::default();
  // SAFETY: `status` is writable storage of the documented layout.
  if unsafe { GetSystemPowerStatus(&raw mut status) } == 0 {
    return false;
  }
  status.SystemStatusFlag & BATTERY_SAVER_BIT != 0 || status.ACLineStatus == AC_OFFLINE
}

/// Builds the power-throttling record that selects execution-speed control.
#[inline]
const fn throttle_state(enabled: bool) -> THREAD_POWER_THROTTLING_STATE {
  THREAD_POWER_THROTTLING_STATE {
    Version: THREAD_POWER_THROTTLING_CURRENT_VERSION,
    ControlMask: THREAD_POWER_THROTTLING_EXECUTION_SPEED,
    StateMask: if enabled {
      THREAD_POWER_THROTTLING_EXECUTION_SPEED
    } else {
      0
    },
  }
}

/// Reports whether the calling thread already runs under EcoQoS.
pub fn eco_qos_enabled() -> bool {
  let mut state = throttle_state(false);
  // SAFETY: `state` is writable storage of the queried class and the calling
  // thread is the target.
  let ok = unsafe {
    GetThreadInformation(
      GetCurrentThread(),
      ThreadPowerThrottling,
      (&raw mut state).cast::<c_void>(),
      size_of::<THREAD_POWER_THROTTLING_STATE>() as u32,
    )
  };
  ok != 0 && state.StateMask & THREAD_POWER_THROTTLING_EXECUTION_SPEED != 0
}

/// Enables EcoQoS execution-speed throttling on the calling thread.
///
/// A kernel or an energy policy that rejects the request leaves the thread
/// unchanged.
pub fn set_eco_qos() -> bool {
  let state = throttle_state(true);
  // SAFETY: `state` is a fully initialized record of the exact class the call
  // expects and the calling thread is the target.
  unsafe {
    SetThreadInformation(
      GetCurrentThread(),
      ThreadPowerThrottling,
      (&raw const state).cast::<c_void>(),
      size_of::<THREAD_POWER_THROTTLING_STATE>() as u32,
    ) != 0
  }
}

/// Process-wide request that workers run under EcoQoS.
///
/// The default is off: a balanced, latency or throughput loop keeps its
/// workers on the same core class as the event loop, because a throttled
/// worker would push every blocking call it serves onto an efficiency core.
/// A caller that tunes for background or low-power operation opts in once.
static WORKER_ECO_QOS: AtomicBool = AtomicBool::new(false);

/// Opts every later worker of this process into or out of EcoQoS.
///
/// The request can only turn the policy on: a worker still runs under EcoQoS
/// while the system asks for power savings, so `false` restores the default
/// decision instead of forcing full-speed execution.
pub fn request_worker_eco_qos(enable: bool) {
  WORKER_ECO_QOS.store(enable, Ordering::Relaxed);
}

/// Whether a worker of this process should run under EcoQoS.
///
/// The policy is on when the process opted in, and also while the machine asks
/// applications to trade throughput for power (battery saver, or running on
/// battery).
pub fn worker_eco_qos() -> bool {
  WORKER_ECO_QOS.load(Ordering::Relaxed) || low_power()
}

/// Applies the worker power policy to the calling thread.
///
/// A worker of a balanced process on wall power is left as it is, because a
/// throttled worker would push every blocking call it serves onto an efficiency
/// core. The return value reports whether EcoQoS is now in force on the calling
/// thread.
pub fn apply_worker_qos() -> bool {
  worker_eco_qos() && set_eco_qos()
}

/// Restores the normal priority class on the calling thread.
///
/// The event loop runs at this class so it never outranks the blocking workers
/// a policy already lowered. A process that denies the change keeps its
/// inherited priority.
pub fn set_normal_priority() -> bool {
  // SAFETY: the calling thread is the one being adjusted and changing its
  // priority needs no other precondition.
  unsafe { SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_NORMAL) != 0 }
}

/// Soft-binds the calling thread to `cpu` without an affinity mask.
///
/// Windows has no public `SetThreadPreferredNode` export, so the backend
/// expresses the same kind of hint through [`SetThreadIdealProcessorEx`]: the
/// scheduler prefers `cpu` while the thread may still run elsewhere. This is
/// only a scheduling hint and does not set a NUMA memory policy; a thread that
/// needs guaranteed locality goes through [`Topology::pin_current`], which uses
/// a hard group affinity. A policy that rejects the hint leaves the thread
/// unbound.
pub fn set_preferred_node(cpu: &CpuInfo) -> bool {
  let processor = PROCESSOR_NUMBER {
    Group: cpu.id >> CPU_BIT_CNT,
    Number: (cpu.id & CPU_BIT_MASK) as u8,
    Reserved: 0,
  };
  // SAFETY: the calling thread is the target, `processor` is a fully
  // initialized record, and the previous-ideal out-parameter is optional.
  unsafe {
    SetThreadIdealProcessorEx(GetCurrentThread(), &raw const processor, ptr::null_mut()) != 0
  }
}

/// Performance-counter backed monotonic clock of the backend.
#[derive(Debug, Clone, Copy, Default)]
pub struct WinClock;

impl Clock for WinClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    mono_now_ns()
  }
}

/// Hardware facts of the machine as this process sees it.
#[derive(Debug, Clone)]
pub struct WinTopo {
  /// Allowed logical CPUs, ordered by node, physical core and id.
  cpu_li: Vec<CpuInfo>,
}

impl Topology for WinTopo {
  fn probe() -> IoResult<Self> {
    let numa_li = probe_numa_li()?;
    let filter = probe_filter()?;
    Ok(Self {
      cpu_li: probe_cpu_li(&numa_li, &filter)?,
    })
  }

  #[inline]
  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
    let mask = 1usize
      .checked_shl(u32::from(cpu.id & CPU_BIT_MASK))
      .ok_or(invalid_cfg("cpu bit exceeds affinity mask"))?;
    let affinity = GROUP_AFFINITY {
      Mask: mask,
      Group: cpu.id >> CPU_BIT_CNT,
      Reserved: [0; 3],
    };
    // SAFETY: the calling thread is the one being bound, and `affinity` is a
    // live, correctly typed value the kernel only reads; the previous-affinity
    // out-parameter is optional and therefore null.
    let ok =
      unsafe { SetThreadGroupAffinity(GetCurrentThread(), &raw const affinity, ptr::null_mut()) };
    if ok == 0 {
      Err(IoError::from(io::Error::last_os_error()))
    } else {
      Ok(())
    }
  }

  fn pin_verify(cpu: u16) -> bool {
    let Some(mask) = 1usize.checked_shl(u32::from(cpu & CPU_BIT_MASK)) else {
      return false;
    };
    let mut affinity = GROUP_AFFINITY::default();
    // SAFETY: the calling thread is queried, and `affinity` is a live local of
    // the exact type the kernel writes.
    let ok = unsafe { GetThreadGroupAffinity(GetCurrentThread(), &raw mut affinity) };
    ok != 0 && affinity.Group == cpu >> CPU_BIT_CNT && affinity.Mask == mask
  }
}

/// One raw topology query kept in word-aligned storage.
struct RecBuf {
  /// Backing storage, word aligned for every record it holds.
  word_li: Vec<usize>,
  /// Bytes the kernel actually filled.
  byte_len: usize,
}

impl RecBuf {
  /// Initialized bytes of the query result.
  #[inline]
  fn byte_li(&self) -> &[u8] {
    // SAFETY: `byte_len` is clamped to the allocation length and the vector is
    // zero initialized, so every byte of the window is live; `u8` accepts the
    // word alignment and the base pointer is always non-null.
    unsafe { slice::from_raw_parts(self.word_li.as_ptr().cast(), self.byte_len) }
  }
}

/// Queries one relationship class into an aligned word buffer.
fn query_rec(rel: LOGICAL_PROCESSOR_RELATIONSHIP) -> IoResult<RecBuf> {
  let mut need = 0u32;
  // SAFETY: a null buffer reports the required length, and `need` is a
  // writable out-parameter.
  let ok = unsafe { GetLogicalProcessorInformationEx(rel, ptr::null_mut(), &raw mut need) };
  if ok == 0 {
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
      return Err(err);
    }
  }
  let mut word_li = vec![0usize; (need as usize).div_ceil(size_of::<usize>()).max(1)];
  for _ in 0..QUERY_TRY_CNT {
    let cap_byte = word_li.len() * size_of::<usize>();
    let Ok(mut len) = u32::try_from(cap_byte) else {
      return Err(invalid_cfg("topology buffer exceeds u32"));
    };
    // SAFETY: `word_li` owns `cap_byte` initialized, word-aligned bytes; `len`
    // states that capacity and receives the used byte count.
    let ok =
      unsafe { GetLogicalProcessorInformationEx(rel, word_li.as_mut_ptr().cast(), &raw mut len) };
    if ok != 0 {
      return Ok(RecBuf {
        word_li,
        byte_len: (len as usize).min(cap_byte),
      });
    }
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
      return Err(err);
    }
    let grow = len as usize;
    if grow > cap_byte {
      word_li.resize(grow.div_ceil(size_of::<usize>()), 0);
    }
  }
  Err(invalid_cfg("topology changed during probe"))
}

/// Walks every record of a query result, passing its union payload bytes.
///
/// The slice handed to `visit` starts at `REC_BODY_OFF`, i.e. at byte zero of
/// the relationship body (`NUMA_NODE_RELATIONSHIP`, `PROCESSOR_RELATIONSHIP`,
/// …), so `offset_of!` offsets apply to it unchanged.
fn walk_rec(buf: &[u8], mut visit: impl FnMut(i32, &[u8]) -> IoResult<()>) -> IoResult<()> {
  let mut offset = 0;
  while offset < buf.len() {
    let Some(head_end) = offset.checked_add(size_of::<u32>() * 2) else {
      return Err(invalid_cfg("topology record header overflows"));
    };
    if head_end > buf.len() {
      return Err(invalid_cfg("truncated topology record"));
    }
    let Some(rel) = read_u32(buf, offset) else {
      return Err(invalid_cfg("truncated topology record"));
    };
    let Some(rec_size) = read_u32(buf, offset + size_of::<u32>()) else {
      return Err(invalid_cfg("truncated topology record"));
    };
    let rec_size = rec_size as usize;
    if rec_size < REC_BODY_OFF {
      return Err(invalid_cfg("short topology record"));
    }
    let Some(end) = offset.checked_add(rec_size) else {
      return Err(invalid_cfg("topology record overflows"));
    };
    if end > buf.len() {
      return Err(invalid_cfg("topology record overruns buffer"));
    }
    visit(rel as i32, &buf[offset + REC_BODY_OFF..end])?;
    offset = end;
  }
  Ok(())
}

/// Reads a native-endian `u32` at `offset`, if it fits.
#[inline]
fn read_u32(buf: &[u8], offset: usize) -> Option<u32> {
  let end = offset.checked_add(size_of::<u32>())?;
  Some(u32::from_ne_bytes(buf.get(offset..end)?.try_into().ok()?))
}

/// Reads a native-endian `u16` at `offset`, if it fits.
#[inline]
fn read_u16(buf: &[u8], offset: usize) -> Option<u16> {
  let end = offset.checked_add(size_of::<u16>())?;
  Some(u16::from_ne_bytes(buf.get(offset..end)?.try_into().ok()?))
}

/// Visits the `cnt` group affinities stored at `offset` inside `body`.
fn for_each_ga(
  body: &[u8],
  offset: usize,
  cnt: usize,
  mut visit: impl FnMut(GROUP_AFFINITY),
) -> IoResult<()> {
  let Some(end) = cnt
    .checked_mul(size_of::<GROUP_AFFINITY>())
    .and_then(|span| offset.checked_add(span))
  else {
    return Err(invalid_cfg("group affinity array overflows"));
  };
  if end > body.len() {
    return Err(invalid_cfg("group affinity array overruns record"));
  }
  let (chunk_li, _) = body[offset..end].as_chunks::<{ size_of::<GROUP_AFFINITY>() }>();
  for chunk in chunk_li {
    // SAFETY: every chunk is exactly one `GROUP_AFFINITY` long and the length
    // check keeps it inside the initialized record; `read_unaligned` accepts
    // the record's alignment whatever it is.
    let affinity = unsafe { chunk.as_ptr().cast::<GROUP_AFFINITY>().read_unaligned() };
    visit(affinity);
  }
  Ok(())
}

/// NUMA node owning one `(group, mask)` affinity.
type NumaMap = Vec<(u16, u64, NumaId)>;

/// Discovers the NUMA node that owns each `(group, mask)` affinity.
fn probe_numa_li() -> IoResult<NumaMap> {
  let buf = match query_rec(RelationNumaNodeEx) {
    Ok(buf) if buf.byte_len > 0 => buf,
    Ok(_) => query_rec(RelationNumaNode)?,
    Err(err) if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) => {
      query_rec(RelationNumaNode)?
    }
    Err(err) => return Err(err),
  };
  parse_numa_buf(buf.byte_li())
}

/// Parses the NUMA relationship records of a raw query result.
fn parse_numa_buf(buf: &[u8]) -> IoResult<NumaMap> {
  let mut numa_li = Vec::new();
  walk_rec(buf, |rel, body| {
    if rel != RelationNumaNodeEx && rel != RelationNumaNode {
      return Ok(());
    }
    let node_no = read_u32(body, offset_of!(NUMA_NODE_RELATIONSHIP, NodeNumber))
      .ok_or_else(|| invalid_cfg("NUMA record without a node number"))?;
    let numa = NumaId(u16::try_from(node_no).map_err(|_| invalid_cfg("NUMA node exceeds u16"))?);
    // `RelationNumaNode` leaves `GroupCount` invalid and always carries exactly
    // one affinity; the `Ex` form states the group count explicitly.
    let group_cnt = if rel == RelationNumaNode {
      1
    } else {
      usize::from(
        read_u16(body, offset_of!(NUMA_NODE_RELATIONSHIP, GroupCount))
          .ok_or_else(|| invalid_cfg("NUMA record without a group count"))?,
      )
    };
    if group_cnt == 0 {
      return Err(invalid_cfg("NUMA record reports zero groups"));
    }
    for_each_ga(
      body,
      offset_of!(NUMA_NODE_RELATIONSHIP, Anonymous),
      group_cnt,
      |affinity| numa_li.push((affinity.Group, affinity.Mask as u64, numa)),
    )
  })?;
  Ok(numa_li)
}

/// Processor groups and single-group mask the process may actually run on.
struct ProcFilter {
  /// Groups the process is assigned to.
  group_li: Vec<u16>,
  /// Affinity mask within the only group, when the process has just one.
  mask: Option<u64>,
}

impl ProcFilter {
  /// Reports whether `(group, bit)` survives the process placement filter.
  #[inline]
  fn allows(&self, group: u16, bit: u32) -> bool {
    group < GROUP_NUM_MAX
      && bit < GROUP_CPU_CNT
      && self.group_li.contains(&group)
      && self.mask.is_none_or(|mask| mask & (1u64 << bit) != 0)
  }
}

/// Reads the process placement restriction.
fn probe_filter() -> IoResult<ProcFilter> {
  let group_li = process_group_li()?;
  let mask = if group_li.len() == 1 {
    process_affinity_mask()
  } else {
    None
  };
  Ok(ProcFilter { group_li, mask })
}

/// Reads the processor groups the process is assigned to.
fn process_group_li() -> IoResult<Vec<u16>> {
  let mut group_cnt = 0u16;
  // SAFETY: a null array is the documented size probe, `group_cnt` is a
  // writable out-parameter, and the process pseudo-handle stays valid.
  let ok =
    unsafe { GetProcessGroupAffinity(GetCurrentProcess(), &raw mut group_cnt, ptr::null_mut()) };
  if ok == 0 {
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
      return Err(err);
    }
  }
  if group_cnt == 0 {
    return Err(invalid_cfg("process reports zero processor groups"));
  }
  let mut group_li = vec![0u16; usize::from(group_cnt)];
  for _ in 0..QUERY_TRY_CNT {
    let Ok(mut len) = u16::try_from(group_li.len()) else {
      return Err(invalid_cfg("processor group count exceeds u16"));
    };
    // SAFETY: `group_li` owns `len` writable elements, `len` states that
    // capacity and receives the used count, and the handle is valid.
    let ok =
      unsafe { GetProcessGroupAffinity(GetCurrentProcess(), &raw mut len, group_li.as_mut_ptr()) };
    if ok != 0 {
      group_li.truncate(usize::from(len).min(group_li.len()));
      if group_li.is_empty() {
        return Err(invalid_cfg("process reports zero processor groups"));
      }
      return Ok(group_li);
    }
    let err = IoError::from(io::Error::last_os_error());
    if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
      return Err(err);
    }
    let need = usize::from(len);
    if need > group_li.len() {
      group_li.resize(need, 0);
    }
  }
  Err(invalid_cfg("process group set changed during probe"))
}

/// Reads the affinity mask of a single-group process, if the kernel reports it.
fn process_affinity_mask() -> Option<u64> {
  let mut proc_mask = 0usize;
  let mut sys_mask = 0usize;
  // SAFETY: both masks are writable out-parameters of pointer size and the
  // process pseudo-handle stays valid.
  let ok =
    unsafe { GetProcessAffinityMask(GetCurrentProcess(), &raw mut proc_mask, &raw mut sys_mask) };
  (ok != 0 && proc_mask != 0).then_some(proc_mask as u64)
}

/// Discovers the allowed logical CPUs of every processor group.
fn probe_cpu_li(numa_li: &[(u16, u64, NumaId)], filter: &ProcFilter) -> IoResult<Vec<CpuInfo>> {
  let buf = query_rec(RelationProcessorCore)?;
  parse_cpu_buf(buf.byte_li(), numa_li, filter)
}

/// Parses the processor-core records of a raw query result.
fn parse_cpu_buf(
  buf: &[u8],
  numa_li: &[(u16, u64, NumaId)],
  filter: &ProcFilter,
) -> IoResult<Vec<CpuInfo>> {
  let max_eff = probe_max_eff(buf)?;
  // Next physical-core index per NUMA node, so siblings share one `smt_group`.
  let mut next_li: Vec<(NumaId, u16)> = Vec::new();
  let mut cpu_li = Vec::new();
  walk_rec(buf, |rel, body| {
    if rel != RelationProcessorCore {
      return Ok(());
    }
    let eff = body
      .get(offset_of!(PROCESSOR_RELATIONSHIP, EfficiencyClass))
      .copied()
      .unwrap_or(0);
    let kind = if eff == max_eff {
      CoreKind::Perf
    } else {
      CoreKind::Eff
    };
    let group_cnt = usize::from(
      read_u16(body, offset_of!(PROCESSOR_RELATIONSHIP, GroupCount))
        .ok_or_else(|| invalid_cfg("processor record without a group count"))?,
    );
    if group_cnt == 0 {
      return Err(invalid_cfg("processor record reports zero groups"));
    }
    let mut core_li = Vec::new();
    for_each_ga(
      body,
      offset_of!(PROCESSOR_RELATIONSHIP, GroupMask),
      group_cnt,
      |affinity| {
        let mut mask = affinity.Mask as u64;
        while mask != 0 {
          let bit = mask.trailing_zeros();
          mask &= mask - 1;
          if filter.allows(affinity.Group, bit) {
            core_li.push((affinity.Group, bit));
          }
        }
      },
    )?;
    let Some(&(group, bit)) = core_li.first() else {
      return Ok(());
    };
    let numa = numa_of(group, bit, numa_li)?;
    let smt_group = next_smt_group(&mut next_li, numa)?;
    for (group, bit) in core_li {
      let Some(id) = cpu_id(group, bit) else {
        continue;
      };
      cpu_li.push(CpuInfo {
        id,
        kind,
        numa,
        smt_group,
      });
    }
    Ok(())
  })?;
  cpu_li.sort_unstable_by_key(|cpu| (cpu.numa, cpu.smt_group, cpu.id));
  Ok(cpu_li)
}

/// Finds the highest efficiency class across the processor records.
fn probe_max_eff(buf: &[u8]) -> IoResult<u8> {
  let mut max_eff = 0u8;
  walk_rec(buf, |rel, body| {
    if rel == RelationProcessorCore
      && let Some(eff) = body.get(offset_of!(PROCESSOR_RELATIONSHIP, EfficiencyClass))
    {
      max_eff = max_eff.max(*eff);
    }
    Ok(())
  })?;
  Ok(max_eff)
}

/// Resolves the NUMA node that owns `(group, bit)`.
fn numa_of(group: u16, bit: u32, map: &[(u16, u64, NumaId)]) -> IoResult<NumaId> {
  map
    .iter()
    .find(|entry| {
      entry.0 == group
        && 1u64
          .checked_shl(bit)
          .is_some_and(|probe| entry.1 & probe != 0)
    })
    .map(|&(_, _, numa)| numa)
    .ok_or_else(|| invalid_cfg("CPU affinity is missing from the NUMA map"))
}

/// Hands out the next physical-core index of `numa`, starting at zero.
fn next_smt_group(next_li: &mut Vec<(NumaId, u16)>, numa: NumaId) -> IoResult<u16> {
  if let Some((_, next)) = next_li.iter_mut().find(|entry| entry.0 == numa) {
    let cur = *next;
    *next = cur
      .checked_add(1)
      .ok_or(invalid_cfg("physical core count exceeds u16"))?;
    return Ok(cur);
  }
  next_li.push((numa, 1));
  Ok(0)
}

/// Encodes a processor group and in-group bit as one dense CPU id.
#[inline]
fn cpu_id(group: u16, bit: u32) -> Option<u16> {
  if group >= GROUP_NUM_MAX || bit >= GROUP_CPU_CNT {
    return None;
  }
  Some((group << CPU_BIT_CNT) | bit as u16)
}
