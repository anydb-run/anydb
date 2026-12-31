//! Cross-core mesh scene: one empty call dispatched to another shard.
//!
//! The scene builds one [`Sharded`] cluster lazily in `SyncCase::prep` and then
//! measures the round trip that queues a job on another core, claims its wake
//! edge and delivers the result back to the caller. It is the only row that
//! exercises the mesh inbox and wake matrix rather than a single-core runtime.

use core::convert::Infallible;

use hio::{PlatPlatform, mesh::Sharded};
use hio_trait::{Placement, Platform, Topology};

use crate::{
  ProfileMeta, Registry,
  base::{SyncCase, Work},
  rt::hio_rt::HioRt,
};

/// Shards the comparison cluster starts.
const CORE_CNT: usize = 4;
/// Scene id of the remote wake row.
const SCENE: &str = "spawn/remote_wake";

/// Probes how many shards this host can start without spawning worker threads.
fn probe_core_cnt() -> Result<usize, &'static str> {
  let topo = PlatPlatform::probe_topo().map_err(|_| "mesh topology probe failed")?;
  let core_cnt = topo
    .select_core_li(CORE_CNT, Placement::PerfCoreFirst)
    .len();
  if core_cnt == 0 {
    return Err("mesh shards have no usable core");
  }
  Ok(core_cnt)
}

/// One `Sharded<()>` cluster and the client runtime that awaits its replies.
struct RemoteWake {
  /// Mesh cluster whose shards run on their own pinned threads, started lazily in `prep`.
  sharded: Option<Sharded<()>>,
  /// Runtime the caller future runs on.
  rt: HioRt,
}

impl RemoteWake {
  /// Creates an unstarted mesh scene with its caller runtime ready for `profile_meta`.
  fn new() -> Self {
    Self {
      sharded: None,
      rt: HioRt::new(),
    }
  }
}

impl SyncCase for RemoteWake {
  const NAME: &'static str = "hio-mesh";

  fn prep(&mut self) {
    if self.sharded.is_none() {
      let sharded = Sharded::start(CORE_CNT, Placement::PerfCoreFirst, |_| {
        Ok::<(), Infallible>(())
      })
      .expect("mesh shards could not start");
      self.sharded = Some(sharded);
    }
  }

  fn run(&mut self, iter: u64) -> u64 {
    let sharded = self.sharded.as_ref().expect("mesh shards started by prep");
    let core_cnt = sharded.core_cnt();
    self.rt.drive(async move {
      for i in 0..iter {
        // The target rotates, so every shard inbox and wake gate takes part.
        sharded
          .invoke_on((i % core_cnt as u64) as usize, async |_| ())
          .await
          .expect("mesh remote wake");
      }
      iter
    })
  }

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
}

/// Registers the mesh scene, or records why this host skipped it.
pub fn reg(reg: &mut Registry) {
  match probe_core_cnt() {
    Ok(core_cnt) => {
      reg.sync(
        SCENE,
        Work::Op,
        vec![("core", core_cnt as u64)],
        RemoteWake::new,
      );
    }
    Err(reason) => reg.skip(
      SCENE,
      RemoteWake::NAME,
      Work::Op,
      vec![("core", CORE_CNT as u64)],
      reason,
    ),
  }
}
