//! Deterministic multi-NUMA topology used by the chaos mock.

use std::cell::Cell;

use hio_trait::{CoreKind, CpuInfo, IoResult, NumaId, Topology};

// Logical CPU the calling thread is currently pinned to.
thread_local! {
  static PINNED_CPU: Cell<Option<u16>> = const { Cell::new(None) };
}

/// Number of non-uniform memory access nodes in the simulated machine.
const NUMA_CNT: u16 = 2;

/// Performance cores per node, each with two SMT siblings.
const PERF_CORE_PER_NUMA: u16 = 2;

/// Efficiency cores per node, each a single logical CPU.
const EFF_CORE_PER_NUMA: u16 = 2;

/// Builds the fixed 12-CPU heterogeneous layout.
fn build_cpu_li() -> Vec<CpuInfo> {
  let cpu_per_numa = PERF_CORE_PER_NUMA * 2 + EFF_CORE_PER_NUMA;
  let mut cpu_li = Vec::with_capacity((NUMA_CNT * cpu_per_numa) as usize);
  for numa_idx in 0..NUMA_CNT {
    let numa = NumaId(numa_idx);
    let mut next_id = numa_idx * cpu_per_numa;
    let mut smt_group = 0;
    for _ in 0..PERF_CORE_PER_NUMA {
      for _ in 0..2 {
        cpu_li.push(CpuInfo {
          id: next_id,
          kind: CoreKind::Perf,
          numa,
          smt_group,
        });
        next_id += 1;
      }
      smt_group += 1;
    }
    for _ in 0..EFF_CORE_PER_NUMA {
      cpu_li.push(CpuInfo {
        id: next_id,
        kind: CoreKind::Eff,
        numa,
        smt_group,
      });
      next_id += 1;
      smt_group += 1;
    }
  }
  cpu_li
}

/// Simulated hardware topology of the chaos backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockTopo {
  cpu_li: Vec<CpuInfo>,
}

impl MockTopo {
  /// Builds the default two-node, twelve-CPU layout.
  #[inline]
  pub fn new() -> Self {
    Self::with_cpu_li(build_cpu_li())
  }

  /// Builds a topology over a caller supplied CPU list.
  #[inline]
  pub fn with_cpu_li(cpu_li: Vec<CpuInfo>) -> Self {
    Self { cpu_li }
  }

  /// Clears the pin record of the calling thread.
  #[inline]
  pub fn reset_pin() {
    PINNED_CPU.with(|pin| pin.set(None));
  }
}

impl Default for MockTopo {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Topology for MockTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self::new())
  }

  #[inline]
  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
    PINNED_CPU.with(|pin| pin.set(Some(cpu.id)));
    Ok(())
  }

  fn pin_verify(cpu: u16) -> bool {
    PINNED_CPU.with(|pin| pin.get() == Some(cpu))
  }
}
