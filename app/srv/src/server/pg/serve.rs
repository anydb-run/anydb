//! Single-process service assembly for an already built embedded instance.
//!
//! Tests can inject an instance to exercise the same listener and drain lifecycle.

#[path = "serve/prod.rs"]
mod prod;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::rc::Rc;

use anydb_base::{OrgId, RoleId};
use anydb_catalog::Error as CatalogError;
#[cfg(feature = "dns")]
use anydb_dns_server::DnsServerModule;
#[cfg(feature = "mail_send")]
use anydb_mail_server::MailServerModule;
use anydb_net::{CancelHub, CancelRegistry, Shutdown};
use anydb_pg_engine::{
  AnyDbInstance, EngineCtx, Error as PgEngineError,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  cluster::EmbedClusterHook,
  instance::DEFAULT_PG_DATABASE,
};
use anydb_pg_server::SessionOpenSpi;
use anydb_spi_kv::{CdcSource, KvErr, KvStore};
use anydb_spi_rel::RelErr;
use anydb_spi_tenant::{TenantErr, TenantPlaneSpi};
use anydb_spi_type::{DeadlineMs, EngineId, TenantId};
use anydb_tenant::TenantPlane;
use hio_chan::oneshot;
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_stack, select, sleep, spawn_local, timeout, try_spawn_local_in};
use hio_sync::{AbortSource, Notify};
use prod::InstanceStop;
pub(in crate::server) use prod::serve_with_plugin_set;

use super::{
  NODE_LEASE_STOP_TIMEOUT,
  sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share},
  topology::{CancelPlan, cancel_server_cnt, check_cancel_core_cnt},
  worker::{WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
  worker_bg::PgAuthInvalCtrl,
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
#[cfg(feature = "mail_send")]
use crate::admin::{mail_dkim_ensure_bridge, mail_dkim_ensure_channel};
#[cfg(feature = "worker_workerd")]
use crate::admin::{serve_worker_secrets, worker_secret_channel};
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::{AdminMailInitCfg, AdminUdsCtrl, start_admin_uds_task_with_mail};
#[cfg(not(feature = "mail_send"))]
use crate::server::admin_uds::{AdminUdsCtrl, start_admin_uds_task};
#[cfg(feature = "role-s3")]
use crate::server::kv_adapter::NodeKvBackend;
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use crate::server::node;
#[cfg(feature = "role-kv")]
use crate::server::node_kv::NodeCacheCtrl;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::obj_adapter::NodeObjStore;
#[cfg(feature = "dns")]
use crate::server::pg::dns_sql::mount_dns_bridge;
#[cfg(feature = "role-s3")]
use crate::server::pg::s3_cred::s3_cred_bridge;
#[cfg(feature = "mail_send")]
use crate::server::pg::tls_cert::mount_tls_cert_bridge;
#[cfg(feature = "worker_workerd")]
use crate::worker_runtime::load_worker_secret_keyring;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  role::{CompiledRoleMask, NodeRole, ResolvedRoles},
  server::{
    admin_uds::{BootGate, ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher},
    bootstrap::{ServerBootstrap, await_listener_li, finish_serve, prefer_primary_error},
    generic::ModuleListener,
    lease::spawn_lease_renew_task,
    node_witness::WitnessCtrlTx,
    pg::trigger::trigger_bridge,
    scope::ModuleScope,
  },
};

/// Sole physical heartbeat of an otherwise idle infrastructure core.
///
/// The node lease renews even when no client event arrives, and a committed
/// catalog batch wakes the tick immediately instead of waiting one heartbeat.
const INFRA_HEARTBEAT: Duration = Duration::from_secs(10);
const DEFAULT_PG_DB_RETRY_MIN_DELAY: Duration = Duration::from_millis(80);
const DEFAULT_PG_DB_RETRY_MAX_DELAY: Duration = Duration::from_millis(500);
const DEFAULT_PG_DB_RETRY_BUDGET: Duration = Duration::from_secs(20);

type Plane<B> = TenantPlane<B>;

fn is_kv_default_db_conflict(err: &KvErr) -> bool {
  // `is_retryable` covers Conflict, KeyLocked, StaleEpoch, NotOwner and Unavailable.
  // LockTimeout, AlreadyExists and Undetermined are also safe for this idempotent
  // read-then-create bootstrap because a committed Undetermined attempt is re-read.
  err.is_retryable()
    || matches!(
      err,
      KvErr::AlreadyExists | KvErr::LockTimeout | KvErr::Undetermined
    )
}

fn is_default_pg_db_conflict(err: &PgEngineError) -> bool {
  match err {
    PgEngineError::Kv(kv) => is_kv_default_db_conflict(kv),
    PgEngineError::Catalog(cat) => match cat.as_ref() {
      CatalogError::Kv(kv) => is_kv_default_db_conflict(kv),
      CatalogError::DatabaseExists { .. } => true,
      other => other.is_retryable(),
    },
    PgEngineError::TenantSpi(tenant) => matches!(
      tenant.as_ref(),
      TenantErr::Conflict
        | TenantErr::GateBlocked
        | TenantErr::Unavailable(_)
        | TenantErr::Timeout
        | TenantErr::Lease(_)
    ),
    PgEngineError::Rel(rel) => {
      matches!(
        rel.as_ref(),
        RelErr::AlreadyExists(_) | RelErr::UniqueViolation { .. } | RelErr::SchemaFence(_)
      ) || matches!(rel.as_ref(), RelErr::Kv(kv) if is_kv_default_db_conflict(kv))
    }
    _ => false,
  }
}

/// Idempotently ensures the default maintenance database exists under `TenantId::ROOT`
/// before production PG listeners accept connections after `anydb init` or restart.
pub async fn ensure_root_default_pg_database<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, TenantPlane<B>>>,
  stop: &Shutdown,
) -> Result<()> {
  let org_id = OrgId::new(TenantId::ROOT.get());
  let owner_id = RoleId::new(1);
  let backoff =
    ExpBackoff::from_duration(DEFAULT_PG_DB_RETRY_MIN_DELAY, DEFAULT_PG_DB_RETRY_MAX_DELAY);
  let mut waited = Duration::ZERO;
  let mut attempt = 0_u32;
  loop {
    if stop.hit() {
      return Err(Error::Server(String::from(
        "default database bootstrap aborted on stop",
      )));
    }
    match cold_stack(engine.ensure_database(org_id, DEFAULT_PG_DATABASE, owner_id)).await {
      Ok(_) => return Ok(()),
      Err(err) if is_default_pg_db_conflict(&err) => {
        let delay = backoff.equal_jitter_delay(attempt);
        if waited.saturating_add(delay) > DEFAULT_PG_DB_RETRY_BUDGET {
          return Err(err.into());
        }
        log::debug!(
          "anydbd: default database bootstrap conflict, retrying in {delay:?} (attempt {}): {err}",
          attempt.saturating_add(1)
        );
        attempt = attempt.saturating_add(1);
        match select(stop.wait(), sleep(delay)).await {
          Either::Left(()) => {
            return Err(Error::Server(String::from(
              "default database bootstrap aborted on stop",
            )));
          }
          Either::Right(()) => waited = waited.saturating_add(delay),
        }
      }
      Err(err) => return Err(err.into()),
    }
  }
}

fn record_failure(slot: &Rc<RefCell<Option<Error>>>, err: Error) {
  slot.borrow_mut().get_or_insert(err);
}

/// Finishes the boot state, preferring a primary error over a stop-induced abort.
fn merge_boot_err(res: Result<()>, boot: &ServerBootstrap) -> Result<()> {
  match (res, finish_serve(boot)) {
    (Err(err), Err(boot_err)) => Err(prefer_primary_error(err, boot_err)),
    (Err(err), Ok(())) => Err(err),
    (_, boot_res) => boot_res,
  }
}

/// Registers the static table schemas of the enabled DNS and mail server modules.
fn register_module_static_schemas<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
) {
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  {
    let mut schema_li = Vec::new();
    #[cfg(feature = "dns")]
    schema_li.extend(DnsServerModule.static_schema_li());
    #[cfg(feature = "mail_send")]
    schema_li.extend(MailServerModule.static_schema_li());
    engine.register_static_schemas(&schema_li);
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  let _ = engine;
}

struct InstanceHooks<O, H, M> {
  opener: O,
  hook: H,
  module: M,
  prod_roles: Option<ResolvedRoles>,
  witness_ctrl_tx: Option<WitnessCtrlTx>,
  #[cfg(feature = "role-kv")]
  cache_ctrl: Option<NodeCacheCtrl>,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  node_obj: Option<NodeObjStore>,
  #[cfg(feature = "mail_send")]
  mail_init: AdminMailInitCfg<NodeObjStore>,
  #[cfg(feature = "role-s3")]
  node_kv: Option<NodeKvBackend>,
  #[cfg(feature = "worker_workerd")]
  commit_wake: Option<Rc<Notify>>,
}

/// Serves one built instance until `stop` hits, injecting the caller's storage
/// plane through the opener and hook factories and the enabled engines through
/// the module listener.
///
/// # Errors
///
/// Returns the first listener, server, bind or shutdown failure.
pub async fn serve_instance<B, S, Op, O, H, M>(
  cfg: DaemonCfg,
  instance: AnyDbInstance<B, TenantPlane<B>, S>,
  stop: Shutdown,
  opener: O,
  hook: H,
  module: M,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  O: Fn(Rc<EngineCtx<B, Plane<B>>>) -> Result<Op> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B, Plane<B>>>) -> EmbedClusterHook<B, Plane<B>, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  let driver = InstanceStop(stop.child());
  let stop = driver.0.clone();
  let (tx, rx) = oneshot::channel();
  spawn_local(async move {
    let result = cold_stack(serve_instance_inner(
      cfg,
      instance,
      stop,
      InstanceHooks {
        opener,
        hook,
        module,
        prod_roles: None,
        witness_ctrl_tx: None,
        #[cfg(feature = "role-kv")]
        cache_ctrl: None,
        #[cfg(any(
          feature = "role-obj",
          feature = "role-kv",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-compact",
          feature = "mail_send"
        ))]
        node_obj: None,
        #[cfg(feature = "mail_send")]
        mail_init: AdminMailInitCfg::default(),
        #[cfg(feature = "role-s3")]
        node_kv: None,
        #[cfg(feature = "worker_workerd")]
        commit_wake: None,
      },
    ))
    .await;
    let _ = tx.send(result);
  });
  match rx.await {
    Ok(result) => result,
    Err(_) => Err(Error::Server(String::from(
      "serve task exited unexpectedly",
    ))),
  }
}

async fn serve_instance_inner<B, S, Op, O, H, M>(
  cfg: DaemonCfg,
  instance: AnyDbInstance<B, TenantPlane<B>, S>,
  stop: Shutdown,
  hooks: InstanceHooks<O, H, M>,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  O: Fn(Rc<EngineCtx<B, Plane<B>>>) -> Result<Op> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B, Plane<B>>>) -> EmbedClusterHook<B, Plane<B>, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  let InstanceHooks {
    opener,
    hook,
    #[cfg(feature = "mail_send")]
    mut module,
    #[cfg(not(feature = "mail_send"))]
    module,
    prod_roles,
    witness_ctrl_tx,
    #[cfg(feature = "role-kv")]
    cache_ctrl,
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    node_obj,
    #[cfg(feature = "mail_send")]
    mail_init,
    #[cfg(feature = "role-s3")]
    node_kv,
    #[cfg(feature = "worker_workerd")]
    commit_wake,
  } = hooks;
  let engine = instance.engine_handle();
  register_module_static_schemas(&engine);
  if !install_default_share() {
    log::debug!("anydbd: background scheduler default share unchanged outside hio runtime");
  }
  let infra_wake = instance.infra_wake();
  let scope = Rc::new(ModuleScope::new());
  let worker_cnt = instance.worker_core_cnt().max(1);
  let wire = engine.node_id_wire();
  let pg_cfg = cfg.engine_cfg(EngineId::PG);
  let pg_enabled = pg_cfg.is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled && pg_cfg.is_some_and(|cfg| cfg.tls_listen.is_some());
  let uds_enabled = pg_enabled && cfg.uds_path().is_some();
  let server_cnt = cancel_server_cnt(worker_cnt, pg_enabled, tls_enabled, uds_enabled);
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) =
    CancelHub::new(server_cnt.max(1)).map_err(|err| Error::Server(err.to_string()))?;
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  let net = pg_enabled.then(|| net_cfg(&cfg, wire)).transpose()?;
  let tls_cfg = match &net {
    Some(net) => tls_listener_cfg(&cfg, net, wire)?,
    None => None,
  };
  let need_root_pg_db = cfg.admin_uds.is_some() && pg_enabled;
  let (clustered, init_gate, boot_gate) = (
    !cfg.node.consensus_peer_li.is_empty(),
    BootGate::new(false),
    BootGate::new(false),
  );
  let listener_gate = if need_root_pg_db {
    init_gate.clone()
  } else {
    boot_gate.clone()
  };
  let boot =
    ServerBootstrap::new(&cfg, stop.clone(), Rc::clone(&engine.metric)).with_worker_cnt(worker_cnt);
  let core_cnt = usize::from(instance.core_cnt() > instance.worker_core_cnt());
  let mut admin_state = AdminState::new(
    boot.snapshot(wire, core_cnt),
    Some(Rc::clone(boot.metric())),
    Some(Rc::clone(boot.stat_li())),
    None,
  )
  .with_boot_ready(boot_gate.ready_flag());
  if let Some(wtx) = witness_ctrl_tx.clone() {
    admin_state = admin_state.with_witness(wtx);
  }
  #[cfg(feature = "mail_send")]
  if prod_roles.is_none_or(|r| r.mail) {
    let (dkim_tx, dkim_rx) = mail_dkim_ensure_channel();
    if module.attach_mail_dkim_rx(dkim_rx) {
      engine.set_mail_dkim_bridge(Some(mail_dkim_ensure_bridge(dkim_tx)));
    }
    mount_tls_cert_bridge(engine.as_ref(), module.dkim_keyring());
  }
  #[cfg(feature = "role-s3")]
  if prod_roles.is_none_or(|r| r.s3) {
    engine.set_s3_cred_bridge(Some(s3_cred_bridge(Rc::clone(engine.tenant_plane()))));
  }
  engine.set_trigger_bridge(Some(trigger_bridge(Rc::clone(engine.tenant_plane()))));
  #[cfg(feature = "dns")]
  mount_dns_bridge(engine.as_ref());
  let worker_roles = prod_roles.unwrap_or_else(|| {
    let compiled = CompiledRoleMask::current();
    ResolvedRoles {
      sql: true,
      worker: compiled.worker && cfg.node.enabled_role_li.contains(&NodeRole::Worker),
      cron: cfg!(feature = "role-cron") && cfg.node.enabled_role_li.contains(&NodeRole::Cron),
      ..ResolvedRoles::default()
    }
  });
  #[cfg(feature = "worker_workerd")]
  let (admin_state, worker_deploy_rx) = match worker_roles.worker.then(deploy_channel).unzip() {
    (Some(tx), rx) => (admin_state.with_deploy(tx), rx),
    (None, _) => (admin_state, None),
  };
  #[cfg(feature = "worker_workerd")]
  let (mut admin_state, worker_secret_rx) = {
    let (tx, rx) = worker_secret_channel();
    (admin_state.with_worker_secret(tx), rx)
  };
  #[cfg(not(feature = "worker_workerd"))]
  let worker_deploy_rx = None;
  // Bind `/healthz` and `/livez` before bootstrap waits so uninitialized nodes report 503.
  admin_state = admin_state.with_auth_plane(Rc::clone(engine.tenant_plane()));
  boot.spawn_admin(cfg.admin_listen, admin_state);
  let mut handle_li = Vec::with_capacity(boot.worker_cnt() + 2);
  #[cfg(feature = "worker_workerd")]
  {
    let plane = TenantPlane::new(engine.backend.clone())
      .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?;
    let ring = load_worker_secret_keyring(&cfg)?;
    let secret_stop = boot.stop().clone();
    handle_li.push(
      try_spawn_local_in(BACKGROUND_GROUP, async move {
        serve_worker_secrets(plane, ring, worker_secret_rx, secret_stop).await;
      })
      .map_err(|err| Error::Server(format!("failed to spawn worker secret service: {err}")))?,
    );
  }
  let mut admin_uds = None;
  let started: Result<_> = async {
    let failure = boot.failure_handle();
    let stat_li = Rc::clone(boot.stat_li());
    // Every worker of this instance shares one engine context, so their
    // listeners must share one cancel registry and one notification pipeline.
    let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
    if let Some(admin_uds_path) = cfg.admin_uds.clone() {
      let ctrl = AdminUdsCtrl {
        stop: boot.stop(),
        witness_tx: witness_ctrl_tx,
        #[cfg(feature = "role-kv")]
        cache_ctrl,
        pg_auth_inval: Some(PgAuthInvalCtrl::spawn_for_engine(
          Rc::clone(&engine),
          boot.stop(),
        )?),
      };
      #[cfg(feature = "mail_send")]
      let listener = start_admin_uds_task_with_mail(
        Rc::clone(engine.tenant_plane()),
        admin_uds_path,
        cfg.node_key.clone(),
        listener_gate.clone(),
        mail_init,
        ctrl,
      )
      .await?;
      #[cfg(not(feature = "mail_send"))]
      let listener = start_admin_uds_task(
        Rc::clone(engine.tenant_plane()),
        admin_uds_path,
        cfg.node_key.clone(),
        listener_gate.clone(),
        ctrl,
      )
      .await?;
      admin_uds = Some(listener);
    }
    spawn_bootstrap_poll_watcher(engine.tenant_plane(), &listener_gate, boot.stop())?;
    let ready =
      match ensure_startup_bootstrap_wait(engine.tenant_plane(), clustered, boot.stop()).await {
        Ok(ready) => ready,
        Err(_) if boot.stop().hit() => {
          return Err(Error::Server(String::from(
            "startup bootstrap aborted on stop",
          )));
        }
        Err(err) => return Err(err),
      };
    if ready {
      if need_root_pg_db {
        engine.tenant_plane().confirm_cdc_sync();
        ensure_root_default_pg_database(&engine, boot.stop()).await?;
        init_gate.mark_ready();
      }
      boot_gate.mark_ready();
    } else if need_root_pg_db {
      let gate_in = init_gate;
      let gate_out = boot_gate.clone();
      let gate_engine = Rc::clone(&engine);
      let gate_stop = boot.stop().clone();
      let gate_failure = Rc::clone(&failure);
      let gate_watch = try_spawn_local_in(BACKGROUND_GROUP, async move {
        if !gate_in.wait_ready(&gate_stop).await {
          return;
        }
        gate_engine.tenant_plane().confirm_cdc_sync();
        if let Err(err) = ensure_root_default_pg_database(&gate_engine, &gate_stop).await {
          gate_stop.trigger();
          record_failure(&gate_failure, err);
          return;
        }
        gate_out.mark_ready();
      })
      .map_err(|err| {
        Error::Server(format!(
          "failed to spawn default database bootstrap watcher: {err}"
        ))
      })?;
      handle_li.push(gate_watch);
    }
    let mut worker_deploy_rx = worker_deploy_rx;
    let shared_auth = auth_of(&engine);
    if let Some(roles) = prod_roles {
      #[cfg(any(feature = "role-compact", feature = "role-s3"))]
      {
        let bg_cfg = cfg.clone();
        let bg_obj = node_obj.clone();
        #[cfg(feature = "role-s3")]
        let bg_kv = node_kv.clone();
        let bg_gate = boot_gate.clone();
        let bg_stop = boot.stop().clone();
        let bg_failure = Rc::clone(&failure);
        let bg_watch = try_spawn_local_in(BACKGROUND_GROUP, async move {
          if !bg_gate.wait_ready(&bg_stop).await {
            return;
          }
          let mut bg_handles = Vec::new();
          let bg_fail = |err| {
            bg_stop.trigger();
            record_failure(&bg_failure, err);
          };
          #[cfg(feature = "role-compact")]
          match node::spawn_compact_worker(&bg_cfg, roles, 0, bg_obj.clone(), &bg_stop) {
            Ok(Some(ch)) => bg_handles.push(ch),
            Ok(None) => {}
            Err(err) => return bg_fail(err),
          }
          #[cfg(feature = "role-s3")]
          match node::spawn_s3_gateway(&bg_cfg, roles, 0, bg_kv.as_ref(), bg_obj, &bg_stop) {
            Ok(s3_li) => bg_handles.extend(s3_li),
            Err(err) => return bg_fail(err),
          }
          if !bg_handles.is_empty()
            && let Err(err) = await_listener_li(&bg_stop, bg_handles).await
          {
            bg_fail(err);
          }
        })
        .map_err(|err| {
          Error::Server(format!("failed to spawn gated background services: {err}"))
        })?;
        handle_li.push(bg_watch);
      }
      #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
      let _ = roles;
    }
    for local in 0..boot.worker_cnt() {
      let cancel = plan.for_worker(local);
      let worker_cfg = cfg.clone();
      let worker_engine = Rc::clone(&engine);
      let worker_auth = auth_of(&worker_engine);
      let worker_registry = registry.clone();
      let worker_stop = boot.stop().clone();
      let worker_stat = Rc::clone(&stat_li);
      let worker_failure = Rc::clone(&failure);
      let worker_scope = Rc::clone(&scope);
      let worker_net = net.clone();
      let worker_tls = tls_cfg.clone();
      let worker_opener = opener.clone();
      let worker_hook = hook.clone();
      #[cfg(feature = "mail_send")]
      let worker_module = {
        let mut m = module.clone();
        if local != 0 {
          m.clear_mail_dkim_rx();
        }
        m
      };
      #[cfg(not(feature = "mail_send"))]
      let worker_module = module.clone();
      let worker_gate = boot_gate.clone();
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let worker_obj = node_obj.clone();
      #[cfg(feature = "worker_workerd")]
      let worker_commit_wake = commit_wake.clone();
      let worker_deploy_rx = (local == 0).then(|| worker_deploy_rx.take()).flatten();
      let worker_handle = try_spawn_local_in(OLTP_GROUP, async move {
        let result = cold_stack(serve_worker(WorkerCtx {
          cfg: worker_cfg,
          engine: worker_engine,
          auth: worker_auth,
          worker_core_id: u32::try_from(local).unwrap_or(0),
          net_cfg: worker_net,
          tls_cfg: worker_tls,
          cancel,
          registry: worker_registry,
          scope: worker_scope,
          // All workers share one engine, so only the first owns the pipeline.
          notify: local == 0,
          stop: worker_stop.clone(),
          stat_li: worker_stat,
          inv: None,
          auth_inval_rx: None,
          peer_db: None,
          is_first: local == 0,
          stop_auth_on_exit: false,
          opener: worker_opener,
          hook: worker_hook,
          module: worker_module,
          deploy_rx: worker_deploy_rx,
          #[cfg(any(
            feature = "role-obj",
            feature = "role-kv",
            feature = "role-s3",
            feature = "role-worker",
            feature = "role-compact",
            feature = "mail_send"
          ))]
          obj: worker_obj,
          #[cfg(feature = "worker_workerd")]
          commit_wake: worker_commit_wake,
          roles: worker_roles,
          boot_gate: worker_gate,
        }))
        .await;
        if let Err(err) = result {
          worker_stop.trigger();
          record_failure(&worker_failure, err);
        }
      })
      .map_err(|err| Error::Server(format!("failed to spawn worker task {local}: {err}")))?;
      handle_li.push(worker_handle);
    }
    drop(module);

    let instance = Rc::new(RefCell::new(Some(instance)));
    let (tick_inst, tick_idle, tick_done) = (
      Rc::clone(&instance),
      Rc::new(Notify::new()),
      Rc::new(Cell::new(false)),
    );
    let (tick_idle_tx, tick_done_tx, tick_stop, tick_failure) = (
      Rc::clone(&tick_idle),
      Rc::clone(&tick_done),
      boot.stop().clone(),
      Rc::clone(&failure),
    );
    let tick_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
      struct TickExitGuard(Rc<Cell<bool>>, Rc<Notify>);
      impl Drop for TickExitGuard {
        fn drop(&mut self) {
          self.0.set(true);
          self.1.notify_one();
        }
      }
      let _guard = TickExitGuard(tick_done_tx, Rc::clone(&tick_idle_tx));
      anydb_base::update_wall_clock();
      loop {
        let Some(mut inst) = tick_inst.borrow_mut().take() else {
          break;
        };
        let mut transient = false;
        if let Err(err) = cold_stack(inst.infra_tick()).await {
          transient = prod::is_transient_infra_err(&err);
          if transient {
            log::warn!("anydbd: transient infra_tick failed: {err}");
          } else {
            log::warn!("anydbd: infra_tick failed: {err}");
            tick_stop.trigger();
            record_failure(&tick_failure, err.into());
          }
        }
        anydb_base::update_wall_clock();
        *tick_inst.borrow_mut() = Some(inst);
        tick_idle_tx.notify_one();
        // A quiet cluster wakes per lease heartbeat; committed batches wake immediately.
        if prod::wait_next_infra_tick(&tick_stop, &infra_wake, INFRA_HEARTBEAT, transient).await {
          break;
        }
      }
    })
    .map_err(|err| Error::Server(format!("failed to spawn infra_tick task: {err}")))?;

    spawn_lease_renew_task(Rc::new(auth_of(&engine)), "pg", boot.stop());
    Ok((instance, tick_handle, tick_idle, tick_done, shared_auth))
  }
  .await;
  if started.is_err() {
    boot.stop().trigger();
  }

  // Give in-flight sessions up to the configured grace period before the
  // daemon gives up on a core. `Server::run` closes every idle connection and
  // signals active ones as soon as `stop` latches.
  // Observe worker failures before waiting for the shutdown-only UDS listener.
  handle_li.extend(admin_uds);
  boot.drain_under_grace(handle_li).await;
  let (instance, tick_handle, tick_idle, tick_done, shared_auth) = match started {
    Ok(parts) => parts,
    Err(err) => return merge_boot_err(Err(err), &boot),
  };
  boot.stop().trigger();
  match timeout(NODE_LEASE_STOP_TIMEOUT, tick_handle).await {
    Ok(Ok(())) => {}
    Ok(Err(err)) => {
      log::warn!("anydbd: infra_tick task failed during shutdown: {err}");
    }
    Err(_) => {
      log::warn!("anydbd: infra_tick task exceeded stop timeout before shutdown");
    }
  }
  // Release every held connection quota slice immediately before releasing the
  // compute node lease so a restarted node reuses capacity without waiting for TTL.
  let stop_deadline = hio_exec::try_now_ms().ok().map(|ms| {
    DeadlineMs::new(
      ms.saturating_add(u64::try_from(NODE_LEASE_STOP_TIMEOUT.as_millis()).unwrap_or(5_000)),
    )
  });
  let stop_abort = AbortSource::new();
  match timeout(
    NODE_LEASE_STOP_TIMEOUT,
    shared_auth.stop(stop_deadline, &stop_abort.token()),
  )
  .await
  {
    Ok(Ok(_)) => {}
    Ok(Err(err)) => {
      log::debug!("anydbd: shared tenant plane shutdown flush failed: {err}");
    }
    Err(_) => {
      stop_abort.abort();
      log::debug!("anydbd: shared tenant plane shutdown flush timed out");
    }
  }
  engine.stop_all_subscription();
  let taken = if let Some(inst) = instance.borrow_mut().take() {
    Some(inst)
  } else {
    if !tick_done.get() {
      let _ = tick_idle;
      log::warn!("anydbd: embedded instance still held by active infra_tick after stop timeout");
    }
    None
  };
  let shutdown_res = if let Some(inst) = taken {
    cold_stack(inst.shutdown()).await.map_err(Error::from)
  } else {
    Ok(())
  };
  merge_boot_err(shutdown_res, &boot)
}
