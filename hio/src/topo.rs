//! Hardware topology probing and CPU affinity helpers.

use hio_trait::IoResult;
pub use hio_trait::{CoreId, CoreKind, CpuInfo, NumaId, Placement, Platform, Topology};

use crate::rt::{PlatPlatform, PlatTopo};

/// Probes hardware topology visible to the current process.
#[inline]
pub fn probe() -> IoResult<PlatTopo> {
  <PlatPlatform as Platform>::probe_topo()
}

/// Returns logical CPUs this process is allowed to run on.
#[inline]
pub fn allowed_cpu_li() -> IoResult<Vec<CpuInfo>> {
  Ok(probe()?.allowed_cpu_li().to_vec())
}

/// Pins the calling thread to `cpu`.
#[inline]
pub fn pin_current(cpu: &CpuInfo) -> IoResult<()> {
  PlatTopo::pin_current(cpu)
}

/// Reports whether the calling thread is currently pinned to logical CPU `cpu`.
#[inline]
pub fn pin_verify(cpu: u16) -> bool {
  PlatTopo::pin_verify(cpu)
}
