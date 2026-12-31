//! Entry points expanded by `#[hio::main]` and `#[hio::test]`.
//!
//! The attribute macros only know these stable, `#[doc(hidden)]` names; the
//! runtime shapes behind them may move freely.

use core::any::Any;
use std::{future::Future, io, rc::Rc};

use hio_exec::Executor;
#[cfg(feature = "mock")]
use hio_mock::MockDriver;
use hio_trait::{Clock, CoreKind, CpuInfo, DriverCfg, IoDriver, Placement, Platform, Topology};
#[cfg(feature = "mock")]
use hio_trait::{DriverPair, IoResult};

use super::{
  ExecDriverGuard, PlatPlatform, PlatTopo,
  builder::RuntimeBuilder,
  orch::{CoreCtx, run_each_with_topo},
};

/// Core specification produced by `#[hio::main]` and `#[hio::test]` for
/// `mode = "each"`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum __MacroCoreSpec {
  /// Positive core count, `1` when `core_cnt` is omitted.
  Count(usize),
  /// All allowed logical CPUs reported by the platform topology.
  All,
  /// Performance cores first (`CoreKind::Perf`), falling back to all allowed CPUs.
  PerfCore,
}

/// Builds a default core count spec of `cnt` for macro expansions.
#[doc(hidden)]
#[inline]
pub const fn __macro_core_cnt(cnt: usize) -> __MacroCoreSpec {
  __MacroCoreSpec::Count(cnt)
}

/// Builds an `"all"` core spec for macro expansions.
#[doc(hidden)]
#[inline]
pub const fn __macro_core_all() -> __MacroCoreSpec {
  __MacroCoreSpec::All
}

/// Builds a `"p_core"` core spec for macro expansions.
#[doc(hidden)]
#[inline]
pub const fn __macro_core_perf() -> __MacroCoreSpec {
  __MacroCoreSpec::PerfCore
}

/// Builds a default driver config for `#[hio::test(mock = true)]`.
#[doc(hidden)]
#[inline]
pub fn __macro_mock_cfg() -> DriverCfg {
  DriverCfg::new()
}

/// Builds the deterministic mock driver for `#[hio::test(mock = true)]`.
#[cfg(feature = "mock")]
#[doc(hidden)]
pub fn __macro_mock_driver(cfg: &DriverCfg) -> IoResult<DriverPair<MockDriver>> {
  MockDriver::new(cfg)
}

/// Runs `fut` to completion against a custom driver and clock (`hio_mock::MockDriver`).
#[doc(hidden)]
pub fn __macro_mock_block_on<D, F>(driver: Rc<D>, fut: F) -> F::Output
where
  D: IoDriver + Clock + 'static,
  F: Future,
{
  // The deterministic backend owns the timeline, so an executor over the system
  // clock would make every `sleep` in a mock test wait on real time. Driving the
  // root future on the driver clock keeps timers virtual.
  let _exec = ExecDriverGuard::enter(Rc::clone(&driver) as Rc<dyn Any>);
  Executor::with_driver_clock(driver).block_on(fut)
}

/// Resolves a `CpuInfo` descriptor matching the optional pinned logical CPU id.
fn resolve_master_cpu(topo: &PlatTopo, pinned_cpu: Option<u16>) -> CpuInfo {
  let allowed = topo.allowed_cpu_li();
  if let Some(id) = pinned_cpu
    && let Some(found) = allowed.iter().find(|cpu| cpu.id == id)
  {
    return *found;
  }
  allowed[0]
}

/// Drives `f` once inside a single-core master [`super::Runtime`], propagating its return value.
#[doc(hidden)]
pub fn __macro_run_master<F, Fut, R>(perf_core: bool, f: F) -> R
where
  F: FnOnce(CoreCtx) -> Fut,
  Fut: Future<Output = R>,
{
  // One probe serves the pin choice, the build and the reported master CPU.
  let topo =
    PlatPlatform::probe_topo().unwrap_or_else(|err| panic!("failed to probe hio topology: {err}"));
  let mut builder = RuntimeBuilder::new();
  if perf_core {
    let p_li: Vec<u16> = topo
      .allowed_cpu_li()
      .iter()
      .filter(|cpu| matches!(cpu.kind, CoreKind::Perf))
      .map(|cpu| cpu.id)
      .collect();
    if !p_li.is_empty() {
      builder = builder.pin_li(p_li);
    }
  }
  let rt = builder
    .build_with_topo(&topo)
    .unwrap_or_else(|err| panic!("failed to build hio Runtime: {err}"));
  let cpu = resolve_master_cpu(&topo, rt.pinned_cpu());
  let ctx = CoreCtx {
    core_idx: 0,
    cpu,
    driver: Rc::clone(rt.driver()),
    core_state: rt.core_state().clone(),
  };
  rt.block_on(f(ctx))
}

/// Drives `f` symmetrically across every core selected by `core_spec` via [`run_each`].
#[doc(hidden)]
pub fn __macro_run_each<F, Fut, R>(core_spec: __MacroCoreSpec, f: F) -> io::Result<Vec<R>>
where
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = R>,
  R: Send,
{
  let topo = PlatPlatform::probe_topo()?;
  let (cnt, place) = match core_spec {
    __MacroCoreSpec::Count(n) => (n, Placement::Auto),
    __MacroCoreSpec::All => (topo.allowed_cpu_li().len(), Placement::Auto),
    __MacroCoreSpec::PerfCore => {
      let p_cnt = topo
        .allowed_cpu_li()
        .iter()
        .filter(|cpu| matches!(cpu.kind, CoreKind::Perf))
        .count();
      if p_cnt > 0 {
        (p_cnt, Placement::PerfCoreFirst)
      } else {
        (topo.allowed_cpu_li().len(), Placement::Auto)
      }
    }
  };
  run_each_with_topo(&topo, cnt, place, f)
}
