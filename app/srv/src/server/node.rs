//! Unified per-core storage, consensus, routing, S3, and compaction assembly (`P02` + `P03`).

#[cfg(any(feature = "role-cron", feature = "role-s3"))]
use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(feature = "role-compact")]
use std::process;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send",
  feature = "role-consensus"
))]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "role-compact")]
use anydb_kv_compact_worker::{LoopCfg, run_worker_loop};
#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "role-cron"))]
use anydb_net::Shutdown;
#[cfg(feature = "role-s3")]
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway};
#[cfg(feature = "role-cron")]
use anydb_spi_cron::CronTarget;
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronResult};
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use anydb_spi_kv::{KvStore, KvTxn};
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use anydb_spi_type::EngineId;
#[cfg(feature = "role-cron")]
use anydb_spi_type::NodeId;
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use anydb_spi_worker::{FnPath, TriggerEvent};
#[cfg(feature = "role-cron")]
use anydb_worker_trigger::SysErrorSink;
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
#[cfg(any(feature = "role-compact", feature = "role-cron", feature = "role-s3"))]
use hio::try_spawn_local_in;
#[cfg(feature = "role-cron")]
use hio::{Either, select, time::sleep};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send",
  feature = "role-consensus"
))]
use hio_quic_plain::{DcidRoute, PlainCfg};
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
use hlc_clock::HlcTs;

#[cfg(feature = "role-s3")]
use super::kv_adapter::NodeKvBackend;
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
pub use super::node_kv::boot_node_kv_with_mesh;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub use super::node_obj::boot_node_obj;
pub use super::node_obj::core_io_ctx_cfg_for_core;
#[cfg(feature = "role-consensus")]
pub use super::node_witness::boot_node_witness_with_relay;
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use super::obj_adapter::NodeObjStore;
#[cfg(any(feature = "role-compact", feature = "role-cron", feature = "role-s3"))]
use super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
#[cfg(all(
  not(any(feature = "role-s3", feature = "role-compact")),
  feature = "role-cron"
))]
use crate::error::{Error, Result};
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send",
  feature = "role-consensus"
))]
pub(super) fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .unwrap_or(1)
}

/// Returns an unspecified ephemeral bind address matching `target`'s IP family.
#[must_use]
pub fn ephemeral_bind_for(target: SocketAddr) -> SocketAddr {
  match target {
    SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
    SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
  }
}

#[cfg(any(feature = "role-obj", feature = "role-consensus"))]
pub(super) fn service_peer_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  if base.port() == 0 {
    return base;
  }
  let port = base.port().saturating_add(port_offset);
  SocketAddr::new(base.ip(), port)
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send",
  feature = "role-consensus"
))]
pub(super) fn plain_cfg(core_idx: usize) -> PlainCfg {
  PlainCfg::new(DcidRoute {
    gen_id: 0,
    core_id: u8::try_from(core_idx).unwrap_or(0),
  })
}

/// Spawns shared multi-scope compaction worker loop when `roles.compact` is enabled (`P02` + `IF132`).
#[cfg(feature = "role-compact")]
pub fn spawn_compact_worker(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if !roles.compact || core_idx != 0 {
    return Ok(None);
  }
  let obj_store = obj.ok_or_else(|| {
    Error::Invalid(String::from(
      "role-compact requires local role-obj or remote obj_peer_li",
    ))
  })?;
  let node_tag = cfg.engine.node_id.unwrap_or_else(process::id);
  let loop_cfg = LoopCfg {
    worker_id: Box::from(format!("compact-node-{node_tag}-core-{core_idx}")),
    poll_ms: cfg.node.compact_poll_ms.max(50),
    heartbeat_ms: 1_000,
    lease_timeout_ms: 5_000,
    shutdown_grace_ms: cfg.shutdown_grace_ms.max(500),
    max_job_cnt: 4,
    bottommost_level: 6,
  };
  let task_stop = stop.clone();
  let handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    run_worker_loop(obj_store, &loop_cfg, task_stop.wait())
      .await
      .map_err(|err| Error::Server(format!("compact worker loop failed: {err}")))
  })
  .map_err(|err| Error::Server(format!("failed to spawn compact worker: {err}")))?;
  Ok(Some(handle))
}

/// Spawns the tenant- and bucket-scoped S3 HTTP/1.1 gateway when `roles.s3` is enabled (`IF129`).
#[cfg(feature = "role-s3")]
pub fn spawn_s3_gateway(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  kv: Option<&NodeKvBackend>,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  if !roles.s3 || core_idx != 0 {
    return Ok(Vec::new());
  }
  let listen_addr = cfg
    .dir_services
    .s3
    .as_ref()
    .and_then(|s3| s3.listen)
    .or(cfg.node.s3_listen)
    .ok_or_else(|| Error::Invalid(String::from("role-s3 requires s3_listen address")))?;
  let kv_backend = kv.cloned().ok_or_else(|| {
    Error::Invalid(String::from(
      "role-s3 gateway requires local role-kv or remote kv_peer_li",
    ))
  })?;
  let obj_store = obj.ok_or_else(|| {
    Error::Invalid(String::from(
      "role-s3 gateway requires local role-obj or remote obj_peer_li",
    ))
  })?;
  let mut gw_cfg = S3GatewayCfg {
    drain_timeout: Duration::from_millis(cfg.shutdown_grace_ms.max(500)),
    ..S3GatewayCfg::default()
  };
  if let Some(ref s3_mod) = cfg.dir_services.s3
    && let Some(domain) = s3_mod.virtual_host_domain_li.first()
  {
    gw_cfg.base_domain = Some(domain.clone());
  }
  let bound = bind_s3_gateway(listen_addr, kv_backend, obj_store, gw_cfg, stop.clone())
    .map_err(|err| Error::Server(format!("failed to bind S3 gateway on {listen_addr}: {err}")))?;
  let handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    bound
      .serve()
      .await
      .map_err(|err| Error::Server(format!("S3 gateway failed: {err}")))
  })
  .map_err(|err| Error::Server(format!("failed to spawn S3 gateway: {err}")))?;
  Ok(vec![handle])
}

/// Dispatches a due cron job on a cron-only node (without local worker/PG) into the durable outbox (`IF15`).
#[cfg(any(
  feature = "role-cron",
  all(feature = "role-sql", feature = "worker_workerd")
))]
pub(crate) async fn enqueue_cron_worker_fn<B: KvStore + Clone + 'static>(
  backend: &B,
  job: &CronJobMeta,
  fire_sec: i64,
) -> CronResult<()> {
  use anydb_worker_trigger::OutboxItem;

  let CronAction::WorkerFn { target, payload } = &job.action else {
    return Err(CronErr::Target(Box::from(
      "db cron action requires sql role",
    )));
  };
  let (module_part, version) = match target.rsplit_once('@') {
    Some((m, v)) if !v.is_empty() => (m, Some(v)),
    _ => (target.as_ref(), None),
  };
  let module_name = module_part
    .strip_suffix("/__scheduled")
    .unwrap_or(module_part);
  let target_path = FnPath::parse_single(job.tenant_id, module_name, version)
    .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
  let mut hash_buf = Vec::with_capacity(24);
  hash_buf.extend_from_slice(&job.tenant_id.get().to_be_bytes());
  hash_buf.extend_from_slice(&job.job_id.get().to_be_bytes());
  hash_buf.extend_from_slice(&fire_sec.to_be_bytes());
  let event_id = ihash::hash64(&hash_buf).max(1);
  let fire_ms = u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000);
  let item = OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::WORKER,
      origin_tenant_id: job.tenant_id,
      runner_tenant_id: job.tenant_id,
      trace_id: event_id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("cron/schedule"),
      event_kind: Box::from("scheduled"),
      ts: HlcTs::new(fire_ms, 0),
      attempt: 1,
      payload: payload.clone(),
    },
    tenant_id: job.tenant_id,
    target_path,
    is_alert_rule: false,
    next_attempt_ms: fire_ms,
    max_attempts: 3,
    base_backoff_ms: 100,
  };
  let outbox = KvTriggerOutbox::new(backend.clone());
  let mut probe_key = Vec::with_capacity(10);
  probe_key.push(b's');
  probe_key.push(8);
  probe_key.extend_from_slice(&job.tenant_id.get().to_be_bytes());
  let fence = backend
    .shard_fence(&probe_key)
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  let mut txn = backend
    .begin(None)
    .await
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  outbox
    .enqueue_in_txn(&mut txn, &item)
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  txn
    .commit(&[fence], None)
    .await
    .map(|_| ())
    .map_err(|err| CronErr::Store(err.to_string().into()))
}

/// Spawns standalone cron scheduling loop without requiring `role-sql` or `role-worker` (`IF15`).
#[cfg(feature = "role-cron")]
pub(super) fn spawn_generic_cron_loop<B: KvStore + Clone + 'static>(
  backend: &B,
  node_id: u32,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  use anydb_cron_sched::{KvCronStore, ShardCronSched};

  struct OutboxCronTarget<B: KvStore + Clone + 'static>(B);
  impl<B: KvStore + Clone + 'static> CronTarget for OutboxCronTarget<B> {
    async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
      enqueue_cron_worker_fn(&self.0, job, fire_sec).await
    }
  }

  let (kv, task_stop) = (backend.clone(), stop.clone());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let sched = ShardCronSched::new(
      kv.epoch().get(),
      NodeId::new(u64::from(node_id.max(1))),
      KvCronStore::new(kv.clone()),
      OutboxCronTarget(kv.clone()),
      SysErrorSink::new(kv.clone()),
    );
    loop {
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0);
      sched.set_owner_epoch(kv.epoch().get());
      if let Err(err) = sched.tick(now_sec, 16).await {
        log::debug!("anydbd: standalone cron tick failed: {err}");
      }
      if matches!(
        select(task_stop.wait(), sleep(Duration::from_millis(200))).await,
        Either::Left(())
      ) {
        break;
      }
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn standalone cron loop: {err}")))
}
