//! Hardware topology discovery and core placement policy.
//!
//! A runtime that owns one thread per core asks three questions before it
//! starts: which logical CPUs the process may actually run on, which of them
//! are performance cores, and which share one physical core through SMT. The
//! [`Topology`] contract carries the answers upward without naming a single
//! operating-system call, so this crate stays free of platform gates.

use alloc::vec::Vec;

use crate::{IoError, IoResult};

/// Identifier of one logical CPU.
///
/// The value is the identifier the operating system reports; it is dense in the
/// common case, but a container cpuset may leave gaps, so a runtime that needs
/// a dense table keys it by its own core slot instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CoreId(pub u16);

impl CoreId {
  /// Position of this CPU in a per-core table.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

/// Identifier of one non-uniform memory access node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NumaId(pub u16);

impl NumaId {
  /// Position of this node in a per-node table.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

/// Micro-architecture class of a physical core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoreKind {
  /// Performance core: highest single-thread throughput.
  Perf,
  /// Efficiency core: lower power draw at lower throughput.
  Eff,
}

/// One logical CPU together with its place in the machine hierarchy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CpuInfo {
  /// Logical CPU identifier reported by the operating system.
  pub id: u16,
  /// Performance or efficiency class of the physical core.
  pub kind: CoreKind,
  /// NUMA node owning the memory that is local to this CPU.
  pub numa: NumaId,
  /// Physical core identifier, unique inside `numa`.
  ///
  /// Logical CPUs that share this value are SMT siblings on one physical core.
  pub smt_group: u16,
}

/// How a runtime chooses the CPUs its worker threads are pinned to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Placement {
  /// Take one primary thread per performance core first, then one per
  /// efficiency core, before using the SMT siblings of either class.
  #[default]
  PerfCoreFirst,
  /// Spread over physical cores first, then fill SMT siblings, ignoring the
  /// performance/efficiency split.
  Auto,
  /// Pin to the listed logical CPUs, in the caller's order.
  ///
  /// Ids outside the allowed set, repeated ids and any entry past the requested
  /// count are dropped, so the result is a best-effort subset of the request.
  PinList(Vec<u16>),
}

/// Hardware facts and pinning operations a thread-per-core runtime needs.
pub trait Topology: Sized + 'static {
  /// Discovers the topology of the machine as this process sees it.
  fn probe() -> IoResult<Self>;

  /// Logical CPUs this process may run on, in the backend's own order.
  ///
  /// The slice already honours a container cpuset, `taskset` and similar
  /// restrictions, so callers do not filter it again.
  fn allowed_cpu_li(&self) -> &[CpuInfo];

  /// Selects at most `cnt` CPUs to pin worker threads to.
  ///
  /// [`Placement::PinList`] resolves ids against [`Self::allowed_cpu_li`],
  /// dropping unknown ids, keeping the caller's order and the first occurrence
  /// of a repeated id. The other placements fill candidates in NUMA node,
  /// physical core and CPU id order, taking one thread per physical core before
  /// reusing an SMT sibling. A zero `cnt` or an empty allowed set yields an empty
  /// vector.
  fn select_core_li(&self, cnt: usize, place: Placement) -> Vec<CpuInfo> {
    let allowed_li = self.allowed_cpu_li();
    if cnt == 0 || allowed_li.is_empty() {
      return Vec::new();
    }
    match place {
      Placement::PinList(id_li) => pin_li(allowed_li, &id_li, cnt),
      Placement::PerfCoreFirst => {
        let cand_li = sorted_cand_li(allowed_li);
        let mut out = Vec::with_capacity(cnt.min(cand_li.len()));
        // Every performance core gets its primary thread before an efficiency
        // core is touched, and only then are the SMT siblings of either class
        // considered.
        push_stage(&cand_li, Some(CoreKind::Perf), true, cnt, &mut out);
        push_stage(&cand_li, Some(CoreKind::Eff), true, cnt, &mut out);
        push_stage(&cand_li, Some(CoreKind::Perf), false, cnt, &mut out);
        push_stage(&cand_li, Some(CoreKind::Eff), false, cnt, &mut out);
        out
      }
      Placement::Auto => {
        let cand_li = sorted_cand_li(allowed_li);
        let mut out = Vec::with_capacity(cnt.min(cand_li.len()));
        push_stage(&cand_li, None, true, cnt, &mut out);
        push_stage(&cand_li, None, false, cnt, &mut out);
        out
      }
    }
  }

  /// Validates `place` and resolves at most `cnt` CPUs in planned order.
  ///
  /// Unlike [`Self::select_core_li`], an explicit [`Placement::PinList`] rejects
  /// an empty list, duplicate CPU identifiers, or any CPU identifier outside
  /// [`Self::allowed_cpu_li`]. Automatic placements (`Auto` and `PerfCoreFirst`)
  /// fill up to available capacity, rejecting only `cnt == 0` or an empty
  /// allowed set.
  fn resolve_core_li(&self, cnt: usize, place: &Placement) -> IoResult<Vec<CpuInfo>> {
    let allowed_li = self.allowed_cpu_li();
    if cnt == 0 || allowed_li.is_empty() {
      return Err(IoError::invalid_input(
        "no eligible CPUs for the requested core placement",
      ));
    }
    match place {
      Placement::PinList(id_li) => {
        if id_li.is_empty() {
          return Err(IoError::invalid_input(
            "explicit CPU pin list must not be empty",
          ));
        }
        let mut seen_li: Vec<u16> = Vec::with_capacity(id_li.len());
        let mut out: Vec<CpuInfo> = Vec::with_capacity(cnt.min(id_li.len()));
        for &id in id_li {
          if seen_li.contains(&id) {
            return Err(IoError::invalid_input(
              "duplicate CPU id in explicit pin list",
            ));
          }
          seen_li.push(id);
          let Some(cpu) = allowed_li.iter().find(|cpu| cpu.id == id).copied() else {
            return Err(IoError::invalid_input(
              "requested CPU id is unavailable in allowed topology",
            ));
          };
          if out.len() < cnt {
            out.push(cpu);
          }
        }
        Ok(out)
      }
      Placement::PerfCoreFirst | Placement::Auto => {
        let out = self.select_core_li(cnt, place.clone());
        if out.is_empty() {
          return Err(IoError::invalid_input(
            "no eligible CPUs for the requested core placement",
          ));
        }
        Ok(out)
      }
    }
  }

  /// Pins the calling thread to `cpu`.
  fn pin_current(cpu: &CpuInfo) -> IoResult<()>;

  /// Reports whether the calling thread is pinned to `cpu` alone.
  fn pin_verify(cpu: u16) -> bool;
}

/// Resolves a caller ordered id list against the allowed CPU set.
fn pin_li(allowed_li: &[CpuInfo], id_li: &[u16], cnt: usize) -> Vec<CpuInfo> {
  let mut out: Vec<CpuInfo> = Vec::with_capacity(cnt.min(id_li.len()));
  for &id in id_li {
    if out.len() == cnt {
      break;
    }
    if out.iter().any(|cpu| cpu.id == id) {
      continue;
    }
    if let Some(cpu) = allowed_li.iter().find(|cpu| cpu.id == id) {
      out.push(*cpu);
    }
  }
  out
}

/// Copies the allowed CPUs and orders them by node, physical core and id.
fn sorted_cand_li(allowed_li: &[CpuInfo]) -> Vec<CpuInfo> {
  let mut cand_li = allowed_li.to_vec();
  cand_li.sort_unstable_by_key(|cpu| (cpu.numa, cpu.smt_group, cpu.id));
  cand_li
}

/// Appends the eligible CPUs of `cand_li` to `out`, stopping at `cnt`.
///
/// `kind` of `None` accepts both core classes. With `primary_only`, only the
/// first CPU of each distinct `(numa, smt_group)` pair is eligible: that is the
/// primary thread of the physical core. Without it, only the remaining SMT
/// siblings of those cores are eligible.
fn push_stage(
  cand_li: &[CpuInfo],
  kind: Option<CoreKind>,
  primary_only: bool,
  cnt: usize,
  out: &mut Vec<CpuInfo>,
) {
  let mut prev = None;
  for cpu in cand_li {
    if out.len() == cnt {
      return;
    }
    let group = (cpu.numa, cpu.smt_group);
    // Candidates are sorted by group, so a group repeats only right after its
    // first CPU, which makes that first CPU the primary thread.
    let is_primary = prev != Some(group);
    prev = Some(group);
    if is_primary == primary_only && kind.is_none_or(|wanted| cpu.kind == wanted) {
      out.push(*cpu);
    }
  }
}
