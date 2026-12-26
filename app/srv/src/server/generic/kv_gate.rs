//! Consolidated feature-gated backend, object, witness, and service facade
//! for the generic non-SQL core loop.
//!
//! Concentrates the 8-feature KV-client gate (`role-kv`, `role-sql`,
//! `role-s3`, `role-compact`, `role-cron`, `role-worker`, `dns`, `mail_send`)
//! and optional object/consensus/service gates in one file so `generic/mod.rs`
//! and `generic/core_loop.rs` remain free of repeated `#[cfg(any(...))]` walls.

use std::{cell::RefCell, rc::Rc};

use anydb_net::Shutdown;
use hio_conn::CoreStat as ServerStat;
use sd_reload::DrainGate;

use super::ModuleServiceMask;
#[cfg(feature = "worker_workerd")]
use crate::admin::http::{DeployRx, deploy_channel};
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::AdminMailInitCfg;
#[cfg(feature = "role-compact")]
use crate::server::node::spawn_compact_worker;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::{node_obj::boot_node_obj_with_cache, obj_adapter::NodeObjStore};
#[cfg(feature = "mail_send")]
use crate::service::admin_mail_init_from_preloaded;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::Result,
  reload::ReloadHandle,
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate, bootstrap::ListenerHandle, generic::coord::OneBoolTx, scope::ModuleScope,
  },
};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::{
  error::Error,
  service::{PreloadedServices, validate_startup_for},
};

/// Validates standalone non-SQL protocol configuration when no KV backend is active.
pub(super) fn validate_missing_kv_services(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<()> {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let dns_active = mask.dns && cfg.conf_dir.join("dns.nt").exists();
    let mail_active = mask.mail && cfg.conf_dir.join("mail.nt").exists();
    if dns_active || mail_active {
      validate_startup_for(&cfg.conf_dir, dns_active, mail_active)?;
      return Err(Error::Invalid(String::from(
        "standalone non-pg protocol listeners require a configured storage backend",
      )));
    }
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  let _ = (cfg, mask);
  Ok(())
}

/// Optional preloaded DNS/Mail service configs carried into each generic core.
#[derive(Clone)]
pub(super) struct ServicePreload {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  inner: PreloadedServices,
}

impl ServicePreload {
  pub(super) fn load(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<Self> {
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    {
      Ok(Self {
        inner: PreloadedServices::load(&cfg.conf_dir, mask.dns, mask.mail)?,
      })
    }
    #[cfg(not(any(feature = "dns", feature = "mail_send")))]
    {
      let _ = (cfg, mask);
      Ok(Self {})
    }
  }

  #[cfg(feature = "mail_send")]
  pub(super) fn admin_mail_init_cfg<O>(&self, obj: Option<O>) -> AdminMailInitCfg<O> {
    admin_mail_init_from_preloaded(Some(&self.inner), obj)
  }
}

/// Optional per-core `workerd` deploy channel pair.
pub(super) struct AdminDeployHandle {
  #[cfg(feature = "worker_workerd")]
  rx: Option<DeployRx>,
}

impl AdminDeployHandle {
  pub(super) const fn empty() -> Self {
    #[cfg(feature = "worker_workerd")]
    {
      Self { rx: None }
    }
    #[cfg(not(feature = "worker_workerd"))]
    {
      Self {}
    }
  }

  pub(super) fn attach(admin_state: AdminState, roles: ResolvedRoles) -> (AdminState, Self) {
    #[cfg(feature = "worker_workerd")]
    {
      if roles.worker {
        let (tx, rx) = deploy_channel();
        return (admin_state.with_deploy(tx), Self { rx: Some(rx) });
      }
      (admin_state, Self::empty())
    }
    #[cfg(not(feature = "worker_workerd"))]
    {
      let _ = roles;
      (admin_state, Self::empty())
    }
  }
}

/// Shared per-core boot identity and shutdown context.
#[derive(Clone, Copy)]
pub(super) struct CoreBootCtx<'a> {
  pub(super) cfg: &'a DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) node_id: u32,
  pub(super) core_idx: usize,
  pub(super) stop: &'a Shutdown,
}

/// Optional per-core local/remote object store handle.
pub(super) struct ObjHandle {
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  inner: Option<NodeObjStore>,
}

impl ObjHandle {
  pub(super) async fn boot_with_cache(
    ctx: CoreBootCtx<'_>,
    raw_cache: Option<&RawDevCache>,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<Self> {
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    {
      let (obj, obj_handles) =
        boot_node_obj_with_cache(ctx.cfg, ctx.roles, ctx.core_idx, ctx.stop, raw_cache).await?;
      handle_li.extend(obj_handles);
      Ok(Self { inner: obj })
    }
    #[cfg(not(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    )))]
    {
      let _ = (ctx, raw_cache, handle_li);
      Ok(Self {})
    }
  }

  pub(super) fn spawn_compact(
    &self,
    ctx: CoreBootCtx<'_>,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<()> {
    #[cfg(feature = "role-compact")]
    if let Some(compact_handle) = spawn_compact_worker(
      ctx.cfg,
      ctx.roles,
      ctx.core_idx,
      self.inner.clone(),
      ctx.stop,
    )? {
      handle_li.push(compact_handle);
    }
    #[cfg(not(feature = "role-compact"))]
    let _ = (ctx, handle_li);
    Ok(())
  }
}

/// Parameters forwarded when awaiting core-0 KV and bootstrap readiness.
pub(super) struct KvBootstrapArgs<'a> {
  pub(super) cfg: &'a DaemonCfg,
  pub(super) boot_gate: &'a BootGate,
  pub(super) stop: &'a Shutdown,
  pub(super) reload_handle: Option<&'a ReloadHandle>,
  pub(super) obj: &'a ObjHandle,
  pub(super) preloaded: &'a ServicePreload,
}

/// Parameters forwarded when spawning per-core KV-backed protocol & background services.
pub(super) struct KvServiceArgs<'a> {
  pub(super) boot: CoreBootCtx<'a>,
  pub(super) mask: ModuleServiceMask,
  pub(super) scope: &'a Rc<ModuleScope>,
  pub(super) stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  pub(super) obj: &'a ObjHandle,
  pub(super) drain_gate: Option<&'a DrainGate>,
  pub(super) preloaded: ServicePreload,
  pub(super) deploy: AdminDeployHandle,
  pub(super) handle_li: &'a mut Vec<ListenerHandle>,
}

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod kv_imp {
  use std::rc::Rc;

  use anydb_tenant::TenantPlane;

  #[cfg(feature = "worker_workerd")]
  use super::super::worker::spawn_generic_worker_loop;
  use super::{
    super::{ModuleCoreCtx, RealModuleListener},
    AdminDeployHandle, CoreBootCtx, KvBootstrapArgs, KvServiceArgs, ObjHandle,
  };
  #[cfg(not(feature = "mail_send"))]
  use crate::server::admin_uds::spawn_admin_uds_task;
  #[cfg(feature = "mail_send")]
  use crate::server::admin_uds::spawn_admin_uds_task_with_mail;
  use crate::{
    admin::http::AdminState,
    error::{Error, Result},
    role::ResolvedRoles,
    server::{
      admin_uds::{ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher},
      bootstrap::ListenerHandle,
      kv_adapter::NodeKvBackend,
      node,
      node_kv::{KvNodeMesh, NodeKvBootOpts},
    },
  };

  #[derive(Clone)]
  pub(in crate::server::generic) struct MeshHandle {
    kv_mesh: KvNodeMesh,
  }

  impl MeshHandle {
    pub(in crate::server::generic) fn new(actual_cnt: usize, shard_cnt: u32) -> Self {
      Self {
        kv_mesh: KvNodeMesh::new(actual_cnt, shard_cnt),
      }
    }

    pub(in crate::server::generic) fn attach_witness(
      &self,
      admin_state: AdminState,
      roles: ResolvedRoles,
    ) -> AdminState {
      if roles.consensus || roles.kv {
        admin_state.with_witness(self.kv_mesh.witness_ctrl_tx())
      } else {
        admin_state
      }
    }

    pub(in crate::server::generic) async fn boot_witness(
      &self,
      ctx: CoreBootCtx<'_>,
      handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<()> {
      #[cfg(feature = "role-consensus")]
      if let Some(witness_handle) = node::boot_node_witness_with_relay(
        ctx.cfg,
        ctx.roles,
        ctx.node_id,
        ctx.core_idx,
        Some(self.kv_mesh.witness.clone()),
        ctx.stop,
      )
      .await?
      {
        handle_li.push(witness_handle);
      }
      #[cfg(not(feature = "role-consensus"))]
      let _ = (ctx, handle_li);
      Ok(())
    }
  }

  pub(in crate::server::generic) struct KvHandle {
    backend: Option<NodeKvBackend>,
  }

  impl KvHandle {
    pub(in crate::server::generic) async fn boot(
      ctx: CoreBootCtx<'_>,
      obj: &ObjHandle,
      mesh: &MeshHandle,
      handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<Self> {
      let (kv, kv_handles) = node::boot_node_kv_with_mesh(
        ctx.cfg,
        ctx.roles,
        NodeKvBootOpts {
          node_id: ctx.node_id,
          core_idx: ctx.core_idx,
          #[cfg(any(
            feature = "role-obj",
            feature = "role-kv",
            feature = "role-sql",
            feature = "role-s3",
            feature = "role-worker",
            feature = "role-compact",
            feature = "mail_send"
          ))]
          obj: obj.inner.clone(),
          mesh: Some(mesh.kv_mesh.clone()),
        },
        ctx.stop,
      )
      .await?;
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      let _ = obj;
      handle_li.extend(kv_handles);
      Ok(Self { backend: kv })
    }

    pub(in crate::server::generic) const fn has_kv(&self) -> bool {
      self.backend.is_some()
    }

    pub(in crate::server::generic) async fn wait_bootstrap(
      &self,
      args: KvBootstrapArgs<'_>,
    ) -> Result<bool> {
      let KvBootstrapArgs {
        cfg,
        boot_gate,
        stop,
        reload_handle,
        obj,
        preloaded,
      } = args;
      if let Some(kv_backend) = self.backend.as_ref() {
        let plane = Rc::new(
          TenantPlane::new(kv_backend.clone())
            .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?,
        );
        if let Some(admin_uds_path) = cfg.admin_uds.clone() {
          #[cfg(feature = "mail_send")]
          spawn_admin_uds_task_with_mail(
            Rc::clone(&plane),
            admin_uds_path,
            cfg.node_key.clone(),
            boot_gate.clone(),
            stop,
            preloaded.admin_mail_init_cfg(obj.inner.clone()),
          )
          .await?;
          #[cfg(not(feature = "mail_send"))]
          spawn_admin_uds_task(
            Rc::clone(&plane),
            admin_uds_path,
            cfg.node_key.clone(),
            boot_gate.clone(),
            stop,
          )
          .await?;
        }
        #[cfg(not(feature = "mail_send"))]
        let _ = (obj, preloaded);
        spawn_bootstrap_poll_watcher(&plane, boot_gate, stop)?;
        match ensure_startup_bootstrap_wait(&plane, cfg.node.consensus_peer_li.len() > 1, stop)
          .await
        {
          Ok(true) => boot_gate.mark_ready(),
          Ok(false) => {}
          Err(_) if stop.hit() => {}
          Err(err) => return Err(err),
        }
        if let Some(rh) = reload_handle {
          rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
        }
        return Ok(boot_gate.wait_ready(stop).await);
      }
      boot_gate.mark_ready();
      if let Some(rh) = reload_handle {
        rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
      }
      Ok(true)
    }

    pub(in crate::server::generic) fn spawn_s3(
      &self,
      ctx: CoreBootCtx<'_>,
      obj: &ObjHandle,
      handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<()> {
      #[cfg(feature = "role-s3")]
      if ctx.roles.s3 {
        handle_li.extend(node::spawn_s3_gateway(
          ctx.cfg,
          ctx.roles,
          ctx.core_idx,
          self.backend.as_ref(),
          obj.inner.clone(),
          ctx.stop,
        )?);
      }
      #[cfg(not(feature = "role-s3"))]
      let _ = (ctx, obj, handle_li);
      Ok(())
    }

    pub(in crate::server::generic) async fn spawn_services(
      &self,
      args: KvServiceArgs<'_>,
    ) -> Result<()> {
      let KvServiceArgs {
        boot,
        mask,
        scope,
        stat_li,
        obj,
        drain_gate,
        preloaded,
        deploy,
        handle_li,
      } = args;
      let Some(kv_backend) = self.backend.clone() else {
        let _ = (deploy, preloaded);
        return Ok(());
      };
      spawn_worker_or_cron(&kv_backend, obj, boot, deploy, handle_li)?;
      let module = RealModuleListener::with_mask(mask);
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      let module = module.with_preloaded(preloaded.inner);
      #[cfg(not(any(feature = "dns", feature = "mail_send")))]
      let _ = preloaded;
      let mctx = ModuleCoreCtx {
        cfg: boot.cfg,
        backend: &kv_backend,
        scope,
        node_id: boot.node_id,
        core_id: u32::try_from(boot.core_idx).unwrap_or(0),
        stop: boot.stop,
        stat_li,
      };
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let extra = module
        .spawn_li_with_obj_gated(mctx, obj.inner.clone(), drain_gate)
        .await?;
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      let extra = module.spawn_li_gated(mctx, drain_gate).await?;
      handle_li.extend(extra);
      Ok(())
    }
  }

  fn spawn_worker_or_cron(
    kv_backend: &NodeKvBackend,
    obj: &ObjHandle,
    boot: CoreBootCtx<'_>,
    deploy: AdminDeployHandle,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<()> {
    #[cfg(feature = "worker_workerd")]
    if boot.roles.worker {
      let mut deploy = deploy;
      let worker_obj = obj.inner.clone().ok_or_else(|| {
        Error::Invalid(String::from(
          "worker runtime requires a configured local or remote ObjStore",
        ))
      })?;
      handle_li.push(spawn_generic_worker_loop(
        kv_backend.clone(),
        worker_obj,
        boot.roles.cron && boot.core_idx == 0,
        boot.node_id,
        boot.stop.clone(),
        deploy.rx.take(),
      )?);
      return Ok(());
    }
    #[cfg(feature = "worker_workerd")]
    {
      let mut deploy = deploy;
      let _ = deploy.rx.take();
    }
    #[cfg(not(feature = "worker_workerd"))]
    let _ = deploy;
    #[cfg(feature = "role-cron")]
    if boot.roles.cron && boot.core_idx == 0 {
      handle_li.push(node::spawn_generic_cron_loop(
        kv_backend,
        boot.node_id,
        boot.cfg.dir_services.cron.as_ref(),
        boot.stop,
      )?);
    }
    #[cfg(not(feature = "role-cron"))]
    let _ = (kv_backend, boot, handle_li);
    let _ = obj;
    Ok(())
  }
}

#[cfg(not(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
)))]
mod kv_imp {
  use super::{CoreBootCtx, KvBootstrapArgs, KvServiceArgs, ObjHandle};
  #[cfg(feature = "role-consensus")]
  use crate::server::{node, node_witness::WitnessRelayMesh};
  use crate::{
    admin::http::AdminState, error::Result, role::ResolvedRoles, server::bootstrap::ListenerHandle,
  };

  #[derive(Clone)]
  pub(in crate::server::generic) struct MeshHandle {
    #[cfg(feature = "role-consensus")]
    witness_relay: WitnessRelayMesh,
  }

  impl MeshHandle {
    pub(in crate::server::generic) fn new(actual_cnt: usize, _shard_cnt: u32) -> Self {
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

    pub(in crate::server::generic) fn attach_witness(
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

    pub(in crate::server::generic) async fn boot_witness(
      &self,
      ctx: CoreBootCtx<'_>,
      handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<()> {
      #[cfg(feature = "role-consensus")]
      if let Some(witness_handle) = node::boot_node_witness_with_relay(
        ctx.cfg,
        ctx.roles,
        ctx.node_id,
        ctx.core_idx,
        Some(self.witness_relay.clone()),
        ctx.stop,
      )
      .await?
      {
        handle_li.push(witness_handle);
      }
      #[cfg(not(feature = "role-consensus"))]
      let _ = (
        ctx.cfg,
        ctx.roles,
        ctx.node_id,
        ctx.core_idx,
        ctx.stop,
        handle_li,
      );
      Ok(())
    }
  }

  pub(in crate::server::generic) struct KvHandle;

  impl KvHandle {
    pub(in crate::server::generic) async fn boot(
      _ctx: CoreBootCtx<'_>,
      _obj: &ObjHandle,
      _mesh: &MeshHandle,
      _handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<Self> {
      Ok(Self)
    }

    pub(in crate::server::generic) const fn has_kv(&self) -> bool {
      false
    }

    pub(in crate::server::generic) async fn wait_bootstrap(
      &self,
      args: KvBootstrapArgs<'_>,
    ) -> Result<bool> {
      let KvBootstrapArgs {
        cfg,
        boot_gate,
        stop,
        reload_handle,
        obj,
        preloaded,
      } = args;
      let _ = (obj, preloaded);
      boot_gate.mark_ready();
      if let Some(rh) = reload_handle {
        rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
      }
      Ok(true)
    }

    pub(in crate::server::generic) fn spawn_s3(
      &self,
      _ctx: CoreBootCtx<'_>,
      _obj: &ObjHandle,
      _handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<()> {
      Ok(())
    }

    pub(in crate::server::generic) async fn spawn_services(
      &self,
      args: KvServiceArgs<'_>,
    ) -> Result<()> {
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
}

pub(super) use kv_imp::{KvHandle, MeshHandle};

/// Broadcasts `initialized` across all sibling boot channels on core 0.
pub(super) fn broadcast_boot(boot_tx_li: &[OneBoolTx], initialized: bool) {
  for tx in boot_tx_li {
    let _ = tx.try_send(initialized);
  }
}
