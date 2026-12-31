#[cfg(feature = "role-consensus")]
use core::cell::RefCell;

use anydb_net::Shutdown;
#[cfg(feature = "role-consensus")]
use hio_exec::try_spawn_local_in;

use super::{CoreBootCtx, KvBootstrapArgs, KvServiceArgs, ObjHandle};
#[cfg(feature = "role-consensus")]
use crate::error::Error;
#[cfg(feature = "role-consensus")]
use crate::server::node_witness::WitnessRelayMesh;
#[cfg(feature = "role-consensus")]
use crate::server::{
  admin_uds::start_witness_admin_uds_task, bootstrap::WorkerHandle, node, sched::BACKGROUND_GROUP,
};
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::Result,
  role::ResolvedRoles,
  server::{bootstrap::ListenerHandle, node_witness::WitnessCtrlTx},
};

#[derive(Clone)]
pub(in super::super) struct MeshHandle {
  #[cfg(feature = "role-consensus")]
  witness_relay: WitnessRelayMesh,
}

impl MeshHandle {
  pub(in super::super) fn new(actual_cnt: usize, _shard_cnt: u32) -> Self {
    #[cfg(feature = "role-consensus")]
    {
      Self {
        witness_relay: WitnessRelayMesh::new(actual_cnt),
      }
    }
    #[cfg(not(feature = "role-consensus"))]
    {
      let _ = actual_cnt;
      Self {}
    }
  }

  pub(in super::super) fn plan_cache_budget(
    &self,
    cfg: &DaemonCfg,
    roles: ResolvedRoles,
  ) -> Result<()> {
    let _ = (cfg, roles);
    Ok(())
  }

  pub(in super::super) fn attach_witness(
    &self,
    admin_state: AdminState,
    roles: ResolvedRoles,
  ) -> AdminState {
    #[cfg(feature = "role-consensus")]
    if roles.consensus {
      return admin_state.with_witness(self.witness_relay.ctrl_tx());
    }
    let _ = roles;
    admin_state
  }

  pub(in super::super) fn witness_ctrl_tx(&self) -> Option<WitnessCtrlTx> {
    #[cfg(feature = "role-consensus")]
    {
      Some(self.witness_relay.ctrl_tx())
    }
    #[cfg(not(feature = "role-consensus"))]
    {
      None
    }
  }

  pub(in super::super) async fn boot_witness(
    &self,
    ctx: CoreBootCtx<'_>,
    cluster_identity: Option<[u8; 16]>,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<()> {
    #[cfg(feature = "role-consensus")]
    if let Some(witness_handle) = node::boot_node_witness_with_relay_and_cluster_identity(
      ctx.cfg,
      ctx.roles,
      node::WitnessBootOpts {
        node_id: ctx.node_id,
        core_idx: ctx.core_idx,
        relay: Some(self.witness_relay.clone()),
        cluster_identity,
      },
      ctx.stop,
    )
    .await?
    {
      handle_li.push(witness_handle);
    }
    #[cfg(not(feature = "role-consensus"))]
    let _ = (ctx, cluster_identity, handle_li);
    Ok(())
  }
}

pub(in super::super) struct KvHandle {
  #[cfg(feature = "role-consensus")]
  admin_uds: RefCell<Option<WorkerHandle>>,
}

impl KvHandle {
  pub(in super::super) async fn boot(
    _ctx: CoreBootCtx<'_>,
    _obj: &ObjHandle,
    _mesh: &MeshHandle,
    _handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<Self> {
    Ok(Self {
      #[cfg(feature = "role-consensus")]
      admin_uds: RefCell::new(None),
    })
  }

  pub(in super::super) const fn has_kv(&self) -> bool {
    false
  }

  pub(in super::super) async fn drain_admin_uds(&self, stop: &Shutdown) {
    #[cfg(feature = "role-consensus")]
    if let Some(handle) = self.admin_uds.borrow_mut().take() {
      stop.trigger();
      let _ = handle.await;
    }
    #[cfg(not(feature = "role-consensus"))]
    let _ = stop;
  }

  pub(in super::super) async fn wait_bootstrap(&self, args: KvBootstrapArgs<'_>) -> Result<bool> {
    let KvBootstrapArgs {
      cfg,
      witness_tx,
      boot_gate,
      stop,
      reload_handle,
      obj,
      preloaded,
      ..
    } = args;
    let _ = (obj, preloaded);
    #[cfg(feature = "role-consensus")]
    if let Some(admin_uds_path) = cfg.admin_uds.clone()
      && let Some(witness_tx) = witness_tx
    {
      let handle = start_witness_admin_uds_task(admin_uds_path, stop, witness_tx).await?;
      if stop.hit() {
        stop.trigger();
        let _ = handle.await;
        return Ok(false);
      }
      *self.admin_uds.borrow_mut() = Some(handle);
    }
    #[cfg(not(feature = "role-consensus"))]
    let _ = witness_tx;
    boot_gate.mark_ready();
    if let Some(rh) = reload_handle {
      rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
    }
    Ok(true)
  }

  pub(in super::super) fn spawn_s3(
    &self,
    ctx: CoreBootCtx<'_>,
    _obj: &ObjHandle,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<()> {
    #[cfg(feature = "role-consensus")]
    if let Some(handle) = self.admin_uds.borrow_mut().take() {
      let stop = ctx.stop.clone();
      let wrapped = try_spawn_local_in(BACKGROUND_GROUP, async move {
        match handle.await {
          Ok(()) if stop.hit() => Ok(()),
          Ok(()) => Err(Error::Server(String::from(
            "admin uds listener stopped unexpectedly",
          ))),
          Err(err) => Err(Error::Server(format!("admin uds task failed: {err}"))),
        }
      })
      .map_err(|err| {
        ctx.stop.trigger();
        Error::Server(format!("failed to watch admin uds task: {err}"))
      })?;
      handle_li.push(wrapped);
    }
    #[cfg(not(feature = "role-consensus"))]
    let _ = (ctx, _obj, handle_li);
    Ok(())
  }

  pub(in super::super) async fn spawn_services(&self, args: KvServiceArgs<'_>) -> Result<()> {
    let _ = (
      args.boot.cfg,
      args.boot.roles,
      args.boot.node_id,
      args.boot.core_idx,
      args.boot.stop,
      args.mask,
      args.scope,
      args.stat_li,
      args.obj,
      args.drain_gate,
      args.preloaded,
      args.deploy,
      args.handle_li,
    );
    Ok(())
  }
}
