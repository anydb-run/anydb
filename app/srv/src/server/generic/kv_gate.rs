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
pub(super) use super::core_loop::AdminDeployHandle;
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::AdminMailInitCfg;
#[cfg(feature = "role-compact")]
use crate::server::node::spawn_compact_worker;
#[cfg(feature = "worker_workerd")]
use crate::server::stat::OutboxProbeSlot;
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
  config::DaemonCfg,
  error::Result,
  reload::ReloadHandle,
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate, bootstrap::ListenerHandle, generic::coord::OneBoolTx,
    node_witness::WitnessCtrlTx, scope::ModuleScope,
  },
};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::{
  error::Error,
  service::{PreloadedServices, validate_startup_for_cfg},
};

/// Validates standalone non-SQL protocol configuration when no KV backend is active.
pub(super) fn validate_missing_kv_services(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<()> {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let dns_active = mask.dns && cfg.has_dns_nt();
    let mail_active = mask.mail && cfg.has_mail_nt();
    if dns_active || mail_active {
      validate_startup_for_cfg(cfg, dns_active, mail_active)?;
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
  pub(super) inner: PreloadedServices,
}

impl ServicePreload {
  pub(super) fn load(cfg: &DaemonCfg, mask: ModuleServiceMask) -> Result<Self> {
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    {
      Ok(Self {
        inner: PreloadedServices::from_cfg(cfg, mask.dns, mask.mail)?,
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
  pub(super) inner: Option<NodeObjStore>,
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
  pub(super) witness_tx: Option<WitnessCtrlTx>,
  pub(super) boot_gate: &'a BootGate,
  pub(super) stop: &'a Shutdown,
  pub(super) reload_handle: Option<&'a ReloadHandle>,
  pub(super) obj: &'a ObjHandle,
  pub(super) preloaded: &'a ServicePreload,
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
  pub(super) needs_bootstrap: bool,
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
  #[cfg(feature = "worker_workerd")]
  pub(super) outbox_probe: OutboxProbeSlot,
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
  use core::cell::RefCell;
  use std::rc::Rc;

  use anydb_net::Shutdown;
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  use anydb_tenant::TenantPlane;
  use hio_exec::{cold_pin, try_spawn_local_in};
  #[cfg(feature = "worker_workerd")]
  use hio_sync::Notify;

  #[cfg(feature = "role-s3")]
  use super::super::s3_accept::SharedListener;
  #[cfg(feature = "worker_workerd")]
  use super::super::worker::{GenericWorkerArgs, spawn_generic_worker_loop};
  use super::{
    super::{ModuleCoreCtx, RealModuleListener},
    CoreBootCtx, KvBootstrapArgs, KvServiceArgs, ObjHandle,
  };
  #[cfg(feature = "role-consensus")]
  use crate::server::admin_uds::start_witness_admin_uds_task;
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  use crate::server::admin_uds::witness::start_admin_uds_boot;
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  use crate::server::admin_uds::{
    AdminUdsCtrl, ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher,
  };
  #[cfg(feature = "role-kv")]
  use crate::server::node_kv::NodeCacheCtrl;
  use crate::{
    admin::http::AdminState,
    config::DaemonCfg,
    error::{Error, Result},
    role::ResolvedRoles,
    server::{
      bootstrap::{ListenerHandle, WorkerHandle},
      kv_adapter::NodeKvBackend,
      node,
      node_kv::{KvNodeMesh, NodeKvBootOpts},
      node_witness::WitnessCtrlTx,
      sched::BACKGROUND_GROUP,
    },
  };

  #[derive(Clone)]
  pub(in super::super) struct MeshHandle {
    pub(in super::super) kv_mesh: KvNodeMesh,
  }

  impl MeshHandle {
    pub(in super::super) fn new(actual_cnt: usize, shard_cnt: u32) -> Self {
      Self {
        kv_mesh: KvNodeMesh::new(actual_cnt, shard_cnt),
      }
    }

    pub(in super::super) fn plan_cache_budget(
      &self,
      cfg: &DaemonCfg,
      roles: ResolvedRoles,
    ) -> Result<()> {
      #[cfg(feature = "role-kv")]
      if roles.kv
        && let Some(ref data_dir) = cfg.engine.shared.data_dir
      {
        self.kv_mesh.plan_cache_budget_for_dir(data_dir)?;
      }
      #[cfg(not(feature = "role-kv"))]
      let _ = (cfg, roles);
      Ok(())
    }

    pub(in super::super) fn attach_witness(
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

    pub(in super::super) fn witness_ctrl_tx(&self) -> Option<WitnessCtrlTx> {
      #[cfg(feature = "role-consensus")]
      {
        Some(self.kv_mesh.witness_ctrl_tx())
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
          relay: Some(self.kv_mesh.witness.clone()),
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
    backend: Option<NodeKvBackend>,
    #[cfg(feature = "role-kv")]
    cache_ctrl: Option<NodeCacheCtrl>,
    admin_uds: RefCell<Option<WorkerHandle>>,
  }

  impl KvHandle {
    pub(in super::super) async fn boot(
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
      #[cfg(feature = "worker_workerd")]
      let kv = kv.map(|backend| {
        if ctx.roles.worker && backend.commit_wake().is_none() {
          backend.with_commit_wake(Rc::new(Notify::new()))
        } else {
          backend
        }
      });
      #[cfg(feature = "role-kv")]
      let cache_ctrl = (kv.is_some() && ctx.roles.kv).then(|| mesh.kv_mesh.cache_ctrl());
      Ok(Self {
        backend: kv,
        #[cfg(feature = "role-kv")]
        cache_ctrl,
        admin_uds: RefCell::new(None),
      })
    }

    pub(in super::super) const fn has_kv(&self) -> bool {
      self.backend.is_some()
    }
    #[cfg(any(
      feature = "role-sql",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-cron",
      feature = "dns",
      feature = "mail_send"
    ))]
    pub(in super::super) fn kv_backend(&self) -> Option<&NodeKvBackend> {
      self.backend.as_ref()
    }
    pub(in super::super) async fn drain_admin_uds(&self, stop: &Shutdown) {
      let admin_opt = self.admin_uds.borrow_mut().take();
      if let Some(admin_handle) = admin_opt {
        stop.trigger();
        let _ = admin_handle.await;
      }
    }

    fn push_admin_uds_listener(
      &self,
      stop: &Shutdown,
      handle_li: &mut Vec<ListenerHandle>,
    ) -> Result<()> {
      let Some(admin_handle) = self.admin_uds.borrow_mut().take() else {
        return Ok(());
      };
      let slot = Rc::new(RefCell::new(Some(admin_handle)));
      let task_slot = Rc::clone(&slot);
      let admin_stop = stop.clone();
      let wrapped = try_spawn_local_in(
        BACKGROUND_GROUP,
        cold_pin(move || async move {
          let Some(admin_handle) = task_slot.borrow_mut().take() else {
            return Ok(());
          };
          match admin_handle.await {
            Ok(()) if admin_stop.hit() => Ok(()),
            Ok(()) => Err(Error::Server(String::from(
              "admin uds listener stopped unexpectedly",
            ))),
            Err(err) => Err(Error::Server(format!("admin uds task failed: {err}"))),
          }
        }),
      )
      .map_err(|err| {
        stop.trigger();
        if let Some(handle) = slot.borrow_mut().take() {
          *self.admin_uds.borrow_mut() = Some(handle);
        }
        Error::Server(format!("failed to watch admin uds task: {err}"))
      })?;
      handle_li.push(wrapped);
      Ok(())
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
        needs_bootstrap,
      } = args;
      if needs_bootstrap && let Some(kv_backend) = self.backend.as_ref() {
        #[cfg(not(any(
          feature = "role-kv",
          feature = "role-sql",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-cron",
          feature = "dns",
          feature = "mail_send"
        )))]
        let _ = (kv_backend, obj, preloaded);
        #[cfg(any(
          feature = "role-kv",
          feature = "role-sql",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-cron",
          feature = "dns",
          feature = "mail_send"
        ))]
        {
          let plane = Rc::new(
            TenantPlane::new(kv_backend.clone())
              .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?,
          );
          let admin_uds_handle = if let Some(admin_uds_path) = cfg.admin_uds.clone() {
            let ctrl = AdminUdsCtrl {
              stop,
              witness_tx,
              #[cfg(feature = "role-kv")]
              cache_ctrl: self.cache_ctrl.clone(),
              #[cfg(feature = "role-sql")]
              pg_auth_inval: None,
            };
            #[cfg(feature = "mail_send")]
            let mail_cfg = preloaded.admin_mail_init_cfg(obj.inner.clone());
            Some(
              cold_pin(|| {
                start_admin_uds_boot(
                  Rc::clone(&plane),
                  admin_uds_path,
                  cfg.node_key.clone(),
                  boot_gate.clone(),
                  #[cfg(feature = "mail_send")]
                  mail_cfg,
                  ctrl,
                )
              })
              .await?,
            )
          } else {
            None
          };
          #[cfg(not(feature = "mail_send"))]
          let _ = (obj, preloaded);
          if let Err(err) = spawn_bootstrap_poll_watcher(&plane, boot_gate, stop) {
            stop.trigger();
            if let Some(handle) = admin_uds_handle {
              let _ = handle.await;
            }
            return Err(err);
          }
          let multi_node = !cfg.node.consensus_peer_li.is_empty();
          match cold_pin(|| ensure_startup_bootstrap_wait(&plane, multi_node, stop)).await {
            Ok(true) => boot_gate.mark_ready(),
            Ok(false) => {}
            Err(_) if stop.hit() => {}
            Err(err) => {
              stop.trigger();
              if let Some(handle) = admin_uds_handle {
                let _ = handle.await;
              }
              return Err(err);
            }
          }
          if let Some(rh) = reload_handle {
            rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
          }
          let ready = boot_gate.wait_ready(stop).await && !stop.hit();
          if ready {
            *self.admin_uds.borrow_mut() = admin_uds_handle;
          } else if let Some(handle) = admin_uds_handle {
            stop.trigger();
            let _ = handle.await;
          }
          return Ok(ready);
        }
      } else {
        #[cfg(feature = "role-consensus")]
        if let Some(admin_uds_path) = cfg.admin_uds.clone()
          && let Some(witness_tx) = witness_tx
        {
          let handle =
            cold_pin(|| start_witness_admin_uds_task(admin_uds_path, stop, witness_tx)).await?;
          if stop.hit() {
            stop.trigger();
            let _ = handle.await;
            return Ok(false);
          }
          *self.admin_uds.borrow_mut() = Some(handle);
        }
        #[cfg(not(feature = "role-consensus"))]
        let _ = witness_tx;
      }
      boot_gate.mark_ready();
      if let Some(rh) = reload_handle {
        rh.notify_pre_init_if_needed(cfg.admin_uds.is_some(), boot_gate.is_ready(), stop);
      }
      Ok(true)
    }

    pub(in super::super) fn spawn_s3(
      &self,
      ctx: CoreBootCtx<'_>,
      obj: &ObjHandle,
      handle_li: &mut Vec<ListenerHandle>,
      #[cfg(feature = "role-s3")] listener: Option<SharedListener>,
    ) -> Result<()> {
      self.push_admin_uds_listener(ctx.stop, handle_li)?;
      #[cfg(feature = "role-s3")]
      if ctx.roles.s3 {
        handle_li.extend(node::spawn_s3_gateway_on(
          ctx.cfg,
          ctx.roles,
          ctx.core_idx,
          node::S3GatewayBackends {
            kv: self.backend.as_ref(),
            obj: obj.inner.clone(),
            listener,
          },
          ctx.stop,
        )?);
      }
      #[cfg(not(feature = "role-s3"))]
      let _ = obj;
      Ok(())
    }

    pub(in super::super) async fn spawn_services(&self, args: KvServiceArgs<'_>) -> Result<()> {
      let KvServiceArgs {
        boot,
        mask,
        scope,
        stat_li,
        obj,
        drain_gate,
        preloaded,
        deploy,
        #[cfg(feature = "worker_workerd")]
        outbox_probe,
        handle_li,
      } = args;
      self.push_admin_uds_listener(boot.stop, handle_li)?;
      let Some(kv_backend) = self.backend.clone() else {
        #[cfg(feature = "worker_workerd")]
        let _ = outbox_probe;
        let _ = (deploy, preloaded);
        return Ok(());
      };
      #[cfg(feature = "worker_workerd")]
      {
        let mut deploy = deploy;
        if boot.roles.worker {
          let worker_obj = obj.inner.clone().ok_or_else(|| {
            Error::Invalid(String::from(
              "worker runtime requires a configured local or remote ObjStore",
            ))
          })?;
          let commit_wake = kv_backend.commit_wake().ok_or_else(|| {
            Error::Server(String::from(
              "worker runtime requires a commit wake notifier",
            ))
          })?;
          let wargs = GenericWorkerArgs {
            deploy_rx: deploy.rx.take(),
            commit_wake,
            outbox_probe,
            drain_gate: drain_gate.cloned(),
          };
          handle_li.extend(spawn_generic_worker_loop(
            kv_backend.clone(),
            worker_obj,
            boot,
            wargs,
          )?);
        } else {
          let _ = (deploy.rx.take(), outbox_probe);
          spawn_cron_if_enabled(&kv_backend, boot, handle_li)?;
        }
      }
      #[cfg(not(feature = "worker_workerd"))]
      {
        let _ = deploy;
        spawn_cron_if_enabled(&kv_backend, boot, handle_li)?;
      }
      let module = RealModuleListener::with_mask(mask);
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      let module = module.with_preloaded(preloaded.inner);
      #[cfg(not(any(feature = "dns", feature = "mail_send")))]
      let _ = preloaded;
      // A core index that cannot fit the wire core id must fail the boot
      // instead of silently reporting every core as core zero.
      let core_id = u32::try_from(boot.core_idx)
        .map_err(|_| Error::Invalid(String::from("generic core index overflows u32")))?;
      let mctx = ModuleCoreCtx {
        cfg: boot.cfg,
        backend: &kv_backend,
        scope,
        node_id: boot.node_id,
        core_id,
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
      let extra =
        cold_pin(|| module.spawn_li_with_obj_gated(mctx, obj.inner.clone(), drain_gate)).await?;
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      let extra = cold_pin(|| module.spawn_li_gated(mctx, drain_gate)).await?;
      handle_li.extend(extra);
      Ok(())
    }
  }

  fn spawn_cron_if_enabled(
    kv_backend: &NodeKvBackend,
    boot: CoreBootCtx<'_>,
    handle_li: &mut Vec<ListenerHandle>,
  ) -> Result<()> {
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
#[path = "kv_gate_fallback.rs"]
mod kv_imp;

pub(super) use kv_imp::{KvHandle, MeshHandle};

/// Broadcasts `initialized` across all sibling boot channels on core 0.
pub(super) fn broadcast_boot(boot_tx_li: &[OneBoolTx], initialized: bool) {
  for tx in boot_tx_li {
    let _ = tx.try_send(initialized);
  }
}
