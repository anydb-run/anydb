//! Linux hardware topology probing, hard CPU pinning and monotonic clock.
//!
//! The probe reads the affinity mask the kernel reports, so a container cpuset
//! or a `taskset` restriction is honoured without any extra filtering. Only
//! sysfs attributes are consumed beyond that first system call, which keeps the
//! backend free of a hardware library. The [`Topology`] and [`Clock`]
//! implementations ride on the same probe, so both Linux backends report the
//! identical machine view.

use std::{borrow::Cow, fs, iter::once, path::Path, ptr::null_mut};

use hio_posix::err::last_os_err;
use hio_trait::{Clock, CoreKind, CpuInfo, IoError, IoResult, NS_PER_SEC, NumaId, Topology};
use libc::{
  CLOCK_MONOTONIC, EINVAL, ENOSYS, EPERM, MPOL_PREFERRED, SYS_getcpu, SYS_sched_getaffinity,
  SYS_sched_setaffinity, SYS_set_mempolicy, c_ulong, c_void, clock_gettime, syscall, timespec,
};

/// Root of the sysfs CPU topology tree.
const CPU_ROOT: &str = "/sys/devices/system/cpu";
/// Root of the sysfs NUMA node tree.
const NODE_ROOT: &str = "/sys/devices/system/node";
/// Kernel list of x86 hybrid efficiency cores, present on hybrid parts only.
const ATOM_LIST: &str = "/sys/devices/cpu_atom/cpus";
/// Bits in one affinity mask word.
const WORD_BIT: usize = c_ulong::BITS as usize;
/// Words in the stack affinity mask: the first 1024 CPUs on a 64-bit target.
const AFFINITY_WORD_CNT: usize = 16;
/// Largest affinity mask the fallback queries, in bytes.
const AFFINITY_MASK_MAX_BYTE: usize = 8192;
/// Words in a NUMA node mask, covering `NODE_WORD_CNT * WORD_BIT` nodes.
const NODE_WORD_CNT: usize = 16;
/// Builds the `InvalidInput` error a configuration fault reports.
#[inline]
fn invalid_cfg(text: &'static str) -> IoError {
  IoError::invalid_input(text)
}

/// Collects the allowed logical CPUs with their topology facts.
pub fn probe_cpu_li() -> IoResult<Vec<CpuInfo>> {
  let id_li = affinity_id_li()?;
  let node_li = build_numa_map();
  let atom_li = build_atom_li();
  // The capacity range is tracked while the per-CPU capacities are read, so
  // each CPU is probed once.
  let mut cap_li = Vec::with_capacity(id_li.len());
  let mut min_cap: Option<u32> = None;
  let mut max_cap: Option<u32> = None;
  for &id in &id_li {
    let cap = cpu_capacity(id);
    if let Some(cap) = cap {
      min_cap = Some(min_cap.map_or(cap, |cur| cur.min(cap)));
      max_cap = Some(max_cap.map_or(cap, |cur| cur.max(cap)));
    }
    cap_li.push(cap);
  }
  let mut cpu_li: Vec<CpuInfo> = id_li
    .into_iter()
    .zip(cap_li)
    .map(|(id, cap)| CpuInfo {
      id,
      kind: core_kind(id, cap, min_cap, max_cap, &atom_li),
      numa: numa_of(id, &node_li),
      smt_group: smt_group(id),
    })
    .collect();
  cpu_li.sort_unstable_by_key(|cpu| cpu.id);
  Ok(cpu_li)
}

/// Pins the calling thread to the logical CPU of `cpu`, optionally binding its memory policy.
pub fn pin_current_with_mem(cpu: &CpuInfo, bind_mem: bool) -> IoResult<()> {
  set_affinity(cpu.id)?;
  if bind_mem {
    set_mem_policy(cpu.numa.0)
  } else {
    Ok(())
  }
}

/// Pins the calling thread to the logical CPU and NUMA node of `cpu`.
pub fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
  pin_current_with_mem(cpu, true)
}

/// Confines the calling thread to every CPU in `cpu_li`.
///
/// The whole list stays in the mask, so the scheduler spreads work over the
/// class instead of serialising it on one core; a caller that needs one CPU
/// uses [`pin_current`]. The kernel intersects the mask with the process's
/// cgroup cpuset, so a listed CPU outside it is dropped, and an empty list is
/// rejected instead of installing an empty mask. The thread keeps its current
/// memory policy.
pub fn confine_current(cpu_li: &[CpuInfo]) -> IoResult<()> {
  write_affinity_id_li(cpu_li.iter().map(|cpu| cpu.id))
}

/// Reports whether the calling thread is pinned to `cpu` and no other.
pub fn pin_verify(cpu: u16) -> bool {
  let mut stack_mask = [0; AFFINITY_WORD_CNT];
  read_affinity_view(&mut stack_mask).is_ok_and(|mask| only_cpu(&mask, cpu))
}

/// Walks a kernel CPU list such as `"0-3,5,7-8"` and calls `on_id` per CPU id.
///
/// Returns `false` when an item is malformed; repeated and surrounding
/// separators are ignored. The text is consumed in one pass, with no regex and
/// no intermediate allocation.
pub fn parse_cpu_list(text: &str, mut on_id: impl FnMut(u16)) -> bool {
  // `from` holds the first id of a range once `-` has been read, and `cur`
  // holds the id whose digits are still being accumulated.
  let mut from: Option<u16> = None;
  let mut cur: Option<u16> = None;
  // The virtual trailing separator flushes the last item without repeating the
  // flush branch after the loop.
  for byte in text.bytes().chain(once(b',')) {
    match byte {
      b'0'..=b'9' => {
        let digit = u16::from(byte - b'0');
        let next = match cur {
          Some(cur) => cur.checked_mul(10).and_then(|cur| cur.checked_add(digit)),
          None => Some(digit),
        };
        let Some(next) = next else {
          return false;
        };
        cur = Some(next);
      }
      b'-' => match cur.take() {
        Some(start) if from.is_none() => from = Some(start),
        _ => return false,
      },
      b',' | b' ' | b'\t' | b'\n' | b'\r' => {
        if let Some(end) = cur.take() {
          let start = from.take().unwrap_or(end);
          if start > end {
            return false;
          }
          for id in start..=end {
            on_id(id);
          }
        } else if from.take().is_some() {
          return false;
        }
      }
      _ => return false,
    }
  }
  true
}

/// Hardware facts of the machine as this process sees it.
#[derive(Debug, Clone)]
pub struct LinuxTopo {
  /// Allowed logical CPUs, ordered by `id`.
  cpu_li: Vec<CpuInfo>,
}

impl Topology for LinuxTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self {
      cpu_li: probe_cpu_li()?,
    })
  }

  #[inline]
  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  #[inline]
  fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
    pin_current(cpu)
  }

  #[inline]
  fn pin_verify(cpu: u16) -> bool {
    pin_verify(cpu)
  }
}

/// Monotonic clock backed by `CLOCK_MONOTONIC`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LinuxClock;

impl Clock for LinuxClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    mono_now_ns()
  }
}

/// Nanoseconds of the Linux monotonic clock.
///
/// The reading starts at an arbitrary fixed origin, never jumps and is not
/// affected by wall-clock changes, so it is the timeline a scheduler measures
/// elapsed time on.
#[inline]
pub fn mono_now_ns() -> u64 {
  let mut ts = timespec {
    tv_sec: 0,
    tv_nsec: 0,
  };
  // SAFETY: `CLOCK_MONOTONIC` always exists and `ts` is a writable `timespec`
  // for the duration of the call.
  unsafe { clock_gettime(CLOCK_MONOTONIC, &raw mut ts) };
  // A `CLOCK_MONOTONIC` reading is non-negative in both fields, and any real
  // uptime is far below `u64::MAX / NS_PER_SEC`.
  ts.tv_sec as u64 * NS_PER_SEC + ts.tv_nsec as u64
}

/// Reports whether `mask` contains `cpu` and no other logical CPU.
fn only_cpu(mask: &[c_ulong], cpu: u16) -> bool {
  let bit_cnt: u32 = mask.iter().map(|word| word.count_ones()).sum();
  let word_ix = usize::from(cpu) / WORD_BIT;
  let bit_ix = usize::from(cpu) % WORD_BIT;
  bit_cnt == 1
    && mask
      .get(word_ix)
      .is_some_and(|word| word & (1 << bit_ix) != 0)
}

/// Reads the affinity mask of the calling thread into `mask`.
fn read_affinity(mask: &mut [c_ulong]) -> IoResult<()> {
  // SAFETY: `mask` is a writable slice and `size_of_val` reports its byte
  // length, which is the buffer size the kernel may fill.
  let res = unsafe {
    syscall(
      SYS_sched_getaffinity,
      0,
      size_of_val(mask),
      mask.as_mut_ptr(),
    )
  };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(())
}

/// Reads the affinity mask into `stack`, widening on `EINVAL`.
///
/// A 1024-bit stack mask covers ordinary machines and keeps the common read
/// allocation-free. `EINVAL` means the kernel keeps a wider CPU set, so the
/// buffer doubles up to 8192 bytes, which covers every CPU id a [`CpuInfo`] can
/// hold.
fn read_affinity_view(stack: &mut [c_ulong; AFFINITY_WORD_CNT]) -> IoResult<Cow<'_, [c_ulong]>> {
  match read_affinity(stack) {
    Ok(()) => Ok(Cow::Borrowed(&stack[..])),
    Err(err) if err.raw_os_error() == Some(EINVAL) => {
      read_affinity_grow(size_of_val(stack) * 2).map(Cow::Owned)
    }
    Err(err) => Err(err),
  }
}

/// Reads the affinity mask of the calling thread.
fn read_affinity_auto() -> IoResult<Vec<c_ulong>> {
  let mut stack_mask = [0; AFFINITY_WORD_CNT];
  read_affinity_view(&mut stack_mask).map(Cow::into_owned)
}

/// Reads the affinity mask with a buffer that doubles on `EINVAL`.
fn read_affinity_grow(byte_cnt: usize) -> IoResult<Vec<c_ulong>> {
  let mut byte_cnt = byte_cnt;
  loop {
    if byte_cnt > AFFINITY_MASK_MAX_BYTE {
      return Err(invalid_cfg("affinity mask exceeds 8192 bytes"));
    }
    let mut mask = vec![0; byte_cnt / size_of::<c_ulong>()];
    match read_affinity(&mut mask) {
      Ok(()) => return Ok(mask),
      Err(err) if err.raw_os_error() == Some(EINVAL) => byte_cnt *= 2,
      Err(err) => return Err(err),
    }
  }
}

/// Collects the allowed logical CPU ids of the calling process.
fn affinity_id_li() -> IoResult<Vec<u16>> {
  let mask = read_affinity_auto()?;
  let mut id_li = Vec::with_capacity(mask.len() * WORD_BIT / 2);
  for (word_ix, &word) in mask.iter().enumerate() {
    let mut rest = word;
    while rest != 0 {
      let bit_ix = rest.trailing_zeros() as usize;
      let Ok(id) = u16::try_from(word_ix * WORD_BIT + bit_ix) else {
        return Err(invalid_cfg("cpu id exceeds u16"));
      };
      id_li.push(id);
      rest &= rest - 1;
    }
  }
  if id_li.is_empty() {
    return Err(invalid_cfg("affinity mask is empty"));
  }
  Ok(id_li)
}

/// Restricts the calling thread to the single logical CPU `id`.
fn set_affinity(id: u16) -> IoResult<()> {
  write_affinity_id_li(once(id))
}

/// Sets the affinity mask of the calling thread to every id `id_li` yields.
///
/// The kernel intersects the mask with the cgroup cpuset, so an id outside it is
/// dropped, and a mask with no permitted CPU left is rejected with `EINVAL`.
fn write_affinity_id_li(id_li: impl Iterator<Item = u16> + Clone) -> IoResult<()> {
  // The stack mask only carries the first 1024 CPUs. A wider id would make it
  // all-zero, which the kernel rejects as an empty affinity set, so the heap
  // mask is built before the first syscall instead of after a failure.
  let Some(widest) = id_li.clone().max() else {
    return Err(invalid_cfg("affinity mask is empty"));
  };
  if usize::from(widest) < AFFINITY_WORD_CNT * WORD_BIT {
    let mut stack_mask = [0; AFFINITY_WORD_CNT];
    for id in id_li.clone() {
      set_mask_bit(&mut stack_mask, id);
    }
    match write_affinity(&stack_mask) {
      // `EINVAL` means the kernel CPU set is wider than 1024 CPUs on this
      // target, so the retry below widens the mask.
      Err(err) if err.raw_os_error() == Some(EINVAL) => {}
      res => return res,
    }
  }
  // A cpuset this wide needs the largest mask the fallback queries.
  let word_cnt = AFFINITY_MASK_MAX_BYTE / size_of::<c_ulong>();
  let mut mask = vec![0; word_cnt];
  for id in id_li {
    set_mask_bit(&mut mask, id);
  }
  write_affinity(&mask)
}

/// Writes `mask` as the affinity mask of the calling thread.
fn write_affinity(mask: &[c_ulong]) -> IoResult<()> {
  // SAFETY: `mask` is a readable slice of `size_of_val(mask)` bytes and the
  // kernel only reads it.
  let res = unsafe { syscall(SYS_sched_setaffinity, 0, size_of_val(mask), mask.as_ptr()) };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(())
}

/// Binds the preferred memory policy of the calling thread to `node_id`.
///
/// The policy is an optimisation, so a kernel without the syscall, a seccomp
/// filter and a machine whose node id does not fit the mask leave pinning
/// untouched instead of failing it.
fn set_mem_policy(node_id: u16) -> IoResult<()> {
  match set_numa_policy(node_id) {
    Ok(()) => Ok(()),
    // The policy is an optimisation, so a node past the mask the kernel
    // copies, a kernel without the syscall, a seccomp filter and a machine
    // that rejects the node leave pinning untouched instead of failing it.
    Err(err) => match err.raw_os_error() {
      None | Some(ENOSYS | EPERM | EINVAL) => Ok(()),
      Some(_) => Err(err),
    },
  }
}

/// Prefers `node` for the allocations the calling thread makes next.
///
/// Reports the raw syscall failure; an optimisation caller decides which
/// errno values are acceptable. A node the mask cannot hold reports
/// `InvalidInput` without entering the kernel.
pub fn set_numa_policy(node: u16) -> IoResult<()> {
  if usize::from(node) >= NODE_WORD_CNT * WORD_BIT {
    return Err(invalid_cfg("numa node past the preferred-policy mask"));
  }
  let mut nodemask = [0; NODE_WORD_CNT];
  set_mask_bit(&mut nodemask, node);
  // `get_nodes()` decrements `maxnode` before copying, so one bit past the
  // requested id is needed to keep that id inside the copied mask.
  let maxnode = usize::from(node) + 2;
  // SAFETY: the kernel reads at most `BITS_TO_LONGS(maxnode - 1)` bits, which
  // is at most the 16 words of `nodemask` because the range check above
  // rejects an id past the bitmap; it only reads the bitmap.
  let res = unsafe {
    syscall(
      SYS_set_mempolicy,
      MPOL_PREFERRED,
      nodemask.as_ptr(),
      maxnode,
    )
  };
  if res == 0 {
    return Ok(());
  }
  Err(last_os_err())
}

/// Sets bit `id` of `mask`, ignoring an id the mask cannot hold.
fn set_mask_bit(mask: &mut [c_ulong], id: u16) {
  let word_ix = usize::from(id) / WORD_BIT;
  let bit_ix = usize::from(id) % WORD_BIT;
  if let Some(word) = mask.get_mut(word_ix) {
    *word |= 1 << bit_ix;
  }
}

/// Maps every CPU id to its NUMA node.
///
/// An absent or unreadable node tree leaves the map empty, and every CPU then
/// resolves to node zero, which is the right answer for a single-node machine.
fn build_numa_map() -> Vec<(u16, NumaId)> {
  let mut map = Vec::new();
  let Ok(dir) = fs::read_dir(NODE_ROOT) else {
    return map;
  };
  for entry in dir.flatten() {
    let name = entry.file_name();
    let Some(node_txt) = name.to_str().and_then(|name| name.strip_prefix("node")) else {
      continue;
    };
    let Ok(node_id) = node_txt.parse::<u16>() else {
      continue;
    };
    // A malformed list streams a prefix of its ids, so the map is rewound to
    // the mark instead of keeping a partial node.
    let mark = map.len();
    if !parse_cpu_file(entry.path().join("cpulist"), |id| {
      map.push((id, NumaId(node_id)));
    }) {
      map.truncate(mark);
    }
  }
  map.sort_unstable_by_key(|&(id, _)| id);
  map
}

/// Reads the x86 hybrid efficiency-core list, if the kernel exports one.
fn build_atom_li() -> Vec<u16> {
  let mut id_li = Vec::new();
  if !parse_cpu_file(ATOM_LIST, |id| id_li.push(id)) {
    return Vec::new();
  }
  id_li.sort_unstable();
  id_li.dedup();
  id_li
}

/// Resolves the NUMA node of `id` through the node map.
fn numa_of(id: u16, map: &[(u16, NumaId)]) -> NumaId {
  map
    .binary_search_by_key(&id, |&(cpu_id, _)| cpu_id)
    .ok()
    .map_or(NumaId(0), |ix| map[ix].1)
}

/// Classifies the physical core that owns `id`.
///
/// Consumes only the hybrid facts the kernel really exports: the atom list
/// (`/sys/devices/cpu_atom/cpus`) and the documented `cpu_capacity` spread.
fn core_kind(
  id: u16,
  cap: Option<u32>,
  min_cap: Option<u32>,
  max_cap: Option<u32>,
  atom_li: &[u16],
) -> CoreKind {
  if atom_li.binary_search(&id).is_ok() {
    return CoreKind::Eff;
  }
  match (min_cap, max_cap) {
    // Capacities are exported only when the cores differ, and the widest one
    // marks a performance core of the hybrid mix.
    (Some(min_cap), Some(max_cap)) if min_cap < max_cap => match cap {
      Some(cap) if cap < max_cap => CoreKind::Eff,
      _ => CoreKind::Perf,
    },
    _ => CoreKind::Perf,
  }
}

/// Reads the relative capacity of `cpu`, if the kernel exports it.
fn cpu_capacity(cpu: u16) -> Option<u32> {
  read_trim(format!("{CPU_ROOT}/cpu{cpu}/cpu_capacity"))
    .ok()
    .and_then(|txt| txt.parse().ok())
}

/// Returns the physical core id of `id`, the smallest logical CPU sharing it.
fn smt_group(id: u16) -> u16 {
  min_id_in(format!("{CPU_ROOT}/cpu{id}/topology/core_cpus_list"))
    .or_else(|| min_id_in(format!("{CPU_ROOT}/cpu{id}/topology/thread_siblings_list")))
    .unwrap_or(id)
}

/// Returns the smallest id listed in the sysfs CPU list at `path`.
fn min_id_in(path: impl AsRef<Path>) -> Option<u16> {
  let mut min_id: Option<u16> = None;
  if !parse_cpu_file(path, |id| {
    min_id = Some(min_id.map_or(id, |cur| cur.min(id)))
  }) {
    return None;
  }
  min_id
}

/// Streams one sysfs CPU list to `on_id`, reporting whether it parsed.
///
/// The attribute is read with no intermediate id list, so the common probe
/// allocates nothing. A missing or unreadable file reports `false`; a malformed
/// list may already have streamed a prefix, which a caller undoes with a mark.
fn parse_cpu_file(path: impl AsRef<Path>, on_id: impl FnMut(u16)) -> bool {
  let Ok(txt) = read_trim(path) else {
    return false;
  };
  parse_cpu_list(&txt, on_id)
}

/// Reads a sysfs attribute and drops its trailing whitespace.
pub fn read_trim(path: impl AsRef<Path>) -> IoResult<String> {
  let mut txt = fs::read_to_string(path)?;
  let len = txt.trim_end().len();
  txt.truncate(len);
  Ok(txt)
}

/// Reads the CPU the calling thread currently runs on.
///
/// Returns `None` when the kernel refuses `getcpu`, which a caller treats as an
/// unknown affinity rather than a failure.
pub fn current_cpu() -> Option<u32> {
  let mut cpu = 0u32;
  // SAFETY: `getcpu` writes the current CPU id to `cpu`; the node and cache
  // arguments may be null and are never read when they are.
  let res = unsafe {
    syscall(
      SYS_getcpu,
      &raw mut cpu,
      null_mut::<u32>(),
      null_mut::<c_void>(),
    )
  };
  (res == 0).then_some(cpu)
}
