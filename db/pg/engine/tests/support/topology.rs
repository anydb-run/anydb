//! Pinned `N + 1` topology over simulator engines.

use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_mock_kv::spi::ScopedMemKvStore;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::resolve_topology_plan;
use anydb_pg_engine::{
  AnyDbConfig, BootReadySignal, CoreBoot, EngineCtx, Result, TopologyHooks, TopologyOpts,
  TopologyRuntime, cdc_feed::BackgroundCdcFeed, instance::InvalidationRx, run_topology,
};
use anydb_plugin_core::PluginSet;
use hio_chan::{MAsyncRx, mpmc};

use crate::support::{TestPlane, mock_engine};

/// Type of the simulator client used by the topology.
type SimClient = ScopedMemKvStore;

/// Runs the pinned topology over simulator engines.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_mock_topology<W, Fut>(
  cfg: AnyDbConfig,
  stop: &MAsyncRx<mpmc::Null>,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx<SimClient, TestPlane>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_mock_topology_gated(cfg, stop, source, None, true, worker)
}

/// Runs the pinned topology over simulator engines behind an optional Infra boot gate.
///
/// `seed` mirrors [`TopologyOpts::with_seed`]; tests that drive catalog seeding
/// from a worker hook disable the built-in pass so the seed itself runs while
/// the Infra core is still parked inside the gate.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_mock_topology_gated<W, Fut>(
  cfg: AnyDbConfig,
  stop: &MAsyncRx<mpmc::Null>,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  boot_ready: Option<BootReadySignal>,
  seed: bool,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx<SimClient, TestPlane>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugin_set = PluginSet::new();
  let rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg, _| async move { mock_engine(&cfg) },
  };
  // Darwin has no hard CPU pinning, so the mock topology runs unpinned there.
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  let opts = TopologyOpts::unpinned();
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let opts = TopologyOpts::resolved(&topo, &cpu_li);
  let opts = opts.with_seed(seed);
  let opts = match boot_ready {
    Some(signal) => opts.with_boot_ready(signal),
    None => opts,
  };
  run_topology::<SimClient, TestPlane, BackgroundCdcFeed, _, _, _, _, _, _>(
    cfg,
    opts,
    rt,
    stop,
    source,
    TopologyHooks::new(worker),
  )
}
