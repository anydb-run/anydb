//! Topology of a homogeneous bare-metal machine.

use alloc::vec::Vec;
use core::sync::atomic::{AtomicU16, Ordering};

use hio_trait::{CoreKind, CpuInfo, ErrorKind, IoError, IoResult, NumaId, Topology};

/// Completion count of the logical CPU the driver reports for `Topology`.
const BARE_CPU_CNT: u16 = 1;

/// Logical CPUs the per-core pin registry tracks.
///
/// The image topology is not known to the linker, so the registry uses a fixed
/// cap: one slot per core id keeps two cores from overwriting each other's pin
/// record, and a board reporting a larger id has its pin refused instead of
/// silently aliasing a slot it does not own.
const PIN_CPU_CAP: u16 = 64;

/// Pin record of every tracked logical CPU, indexed by core id.
///
/// `u16::MAX` is the unpinned sentinel; it can never equal a tracked id
/// because the cap is smaller.
static PIN_CPU_LI: [AtomicU16; PIN_CPU_CAP as usize] =
  [const { AtomicU16::new(u16::MAX) }; PIN_CPU_CAP as usize];

/// Topology of a homogeneous bare-metal machine.
///
/// A board with heterogeneous or non-uniform cores builds the list through
/// [`BareTopo::with_cpu_li`]; the default is one performance core, which is the
/// common unikernel image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BareTopo {
  cpu_li: Vec<CpuInfo>,
}

impl BareTopo {
  /// Builds the default single-core topology.
  #[inline]
  pub fn new() -> Self {
    let mut cpu_li = Vec::with_capacity(usize::from(BARE_CPU_CNT));
    for id in 0..BARE_CPU_CNT {
      cpu_li.push(CpuInfo {
        id,
        kind: CoreKind::Perf,
        numa: NumaId(0),
        smt_group: id,
      });
    }
    Self { cpu_li }
  }

  /// Builds a topology from a board supplied processor list.
  #[inline]
  pub fn with_cpu_li(cpu_li: Vec<CpuInfo>) -> Self {
    Self { cpu_li }
  }
}

impl Default for BareTopo {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Topology for BareTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self::new())
  }

  #[inline]
  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.cpu_li
  }

  /// Records `cpu` as the core this thread runs on.
  ///
  /// A bare-metal runtime starts one thread per core, so pinning is per-core
  /// identity: the call only publishes the id in that core's own slot for
  /// [`BareTopo::pin_verify`], and two cores pinning concurrently never
  /// overwrite each other. A core id past `PIN_CPU_CAP` has no slot, so the
  /// pin is refused instead of being recorded in the wrong place.
  fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
    let idx = usize::from(cpu.id);
    if idx >= PIN_CPU_CAP as usize {
      return Err(IoError::new(ErrorKind::Unsupported));
    }
    PIN_CPU_LI[idx].store(cpu.id, Ordering::Release);
    Ok(())
  }

  #[inline]
  fn pin_verify(cpu: u16) -> bool {
    let idx = usize::from(cpu);
    idx < PIN_CPU_CAP as usize && PIN_CPU_LI[idx].load(Ordering::Acquire) == cpu
  }
}
