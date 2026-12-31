//! On-demand cross-core mesh transport.

use core::{ops::Deref, result::Result as CoreResult};
use std::{io, rc::Rc};

use hio_mesh::Sharded as MeshSharded;
pub use hio_mesh::{
  AdoptedSock, CoreEndpoint, CoreLoadTable, CoreSelector, CoreWakeGate, InboxRx, InboxTx,
  MeshError, MeshSpscMatrix, MpscInbox, MpscPush, MpscRecv, OwnedConnGuard, RemoteJoinHandle,
  Result, SelectPolicy, SockCorePort, SockDispatchSplit, SockDispatcher, SockEnvelope, SpawnClient,
  SpawnHub, SpawnWorker, WakeMatrix, inbox_channel,
};
use hio_trait::{DriverCfg, Placement, Platform, Topology};

use crate::rt::{
  DriverGuard, PlatPlatform, PlatTopo, RuntimeBuilder, no_cpu_err, no_numa_local_env,
};

/// Cross-platform per-core `!Send` service cluster backed by [`PlatPlatform`].
pub struct Sharded<T: 'static>(MeshSharded<T>);

impl<T: 'static> Sharded<T> {
  /// Starts `core_cnt` pinned shard workers using [`Placement`] and the
  /// hardware-profile tuned driver settings.
  pub fn start<Init, E>(core_cnt: usize, place: Placement, init: Init) -> io::Result<Self>
  where
    Init: Fn(usize) -> CoreResult<T, E> + Send + Sync + 'static,
    E: Send + 'static,
  {
    Self::start_with_cfg(core_cnt, place, None, init)
  }

  /// Starts `core_cnt` pinned shard workers with explicit driver configuration.
  ///
  /// `None` selects the hardware-profile tuning a `Runtime` would pick;
  /// `Some(cfg)` applies the caller's configuration as a whole.
  pub fn start_with_cfg<Init, E>(
    core_cnt: usize,
    place: Placement,
    cfg: Option<DriverCfg>,
    init: Init,
  ) -> io::Result<Self>
  where
    Init: Fn(usize) -> CoreResult<T, E> + Send + Sync + 'static,
    E: Send + 'static,
  {
    let topo = PlatPlatform::probe_topo()?;
    let cpu_li = topo.select_core_li(core_cnt, place);
    if cpu_li.is_empty() {
      return Err(no_cpu_err());
    }
    // Resolve the same hardware-profile geometry a `Runtime` uses, so every shard
    // ring, wait mode and timer wheel follows the tuned profile instead of raw
    // defaults. `resolve` also installs the process-wide backoff tuning, so a
    // mesh-only process gets the same spin/yield depths as a `Runtime` build. An
    // explicitly supplied configuration still wins as a whole, which mirrors
    // `RuntimeBuilder`'s rule that builder geometry beats the profile.
    let (_profile, tuned_cfg, tick_ns) =
      RuntimeBuilder::new().resolve(&topo, no_numa_local_env())?;
    let cfg = cfg.unwrap_or(tuned_cfg);
    let inner = MeshSharded::start_with_enter_tick(
      cpu_li,
      move |_core_idx, cpu| {
        let _ = PlatTopo::pin_current(&cpu);
        let (driver, _wake) = PlatPlatform::new_driver(&cfg)?;
        Ok(driver)
      },
      // Keep the driver context installed for the whole shard lifetime, so
      // `hio::current_driver` and the free watch helpers work inside any
      // `invoke_on` call. The scoped form also drops the shard's driver cache
      // on exit, so no driver outlives the shard into TLS teardown.
      |driver| DriverGuard::enter_scoped(Rc::clone(driver)),
      init,
      tick_ns,
    )
    .map_err(io::Error::from)?;
    Ok(Self(inner))
  }

  /// Gracefully drains and stops all shards asynchronously.
  pub async fn stop(self) -> Result<()> {
    self.0.stop().await
  }
}

impl<T: 'static> Deref for Sharded<T> {
  type Target = MeshSharded<T>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}
