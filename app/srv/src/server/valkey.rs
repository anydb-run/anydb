//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. The control plane and data plane are
//! assembled once per [`ModuleScope`] through [`CoreClusterRuntime`], so the API
//! v2 keyspace layout, an explicit `keyspace_id` and the TiKV clients follow
//! the same resolution as every other engine instead of a private copy.
//! `TlsMode::Require` is rejected before the runtime is built and before the
//! background GC is spawned, so a listener without certificate material fails
//! at the configuration boundary instead of leaking a task. Valkey has no
//! in-band TLS upgrade frame, so a listener is either plain or encrypted for
//! its lifetime.
//!
//! Fan-out has one track. The plaintext and TLS listeners of one core share a
//! registry and are linked through [`ValkeyServer::link_mesh`], so a local
//! publication reaches both without a storage round trip. Every sibling core
//! of the same node, and every remote node, receives publications only through
//! the committed `SYS_VALKEY_PUBSUB` CDC rows; the daemon never calls
//! `add_remote_peer` or attaches a `CoreWakeGate`, so the same message cannot
//! be delivered twice and no wake path stays half-wired.

use core::future::Future;
use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc, time::Duration};

use anydb::{CdcFeedSpi, CoreClusterRuntime, RuntimeCdcFeed};
use anydb_base::{EngineKind, Error as AnydbBaseError, TenantId, Tso};
use anydb_kv::KvClient;
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
use anydb_tenant::parse_acl_doc_key;
use anydb_usage::UsageSender;
use anydb_valkey_server::{
  ActiveSessionTable, CDC_FEED_IDLE, CdcBatch, CdcDrainOutcome, CdcRow, CdcRowFeed,
  DATA_CDC_RANGE_LI, PhysScope, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyBootstrapReq,
  ValkeyCdcHandle, ValkeyServer, ValkeyTenantStore, ValkeyWakeMesh, bootstrap_default_valkey,
  consume_cdc_row_feed, core_cfg, meta_cdc_range,
  meta_codec::{db_map_cdc_range, decode_cancel_signal_tail},
};
use hio::{Either, net::current_net_core, select, spawn_local, time::sleep};

use super::{ModuleCtx, lease_core_id, tls_acceptor};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{
    bootstrap::ListenerHandle,
    lease::spawn_lease_renew_task,
    scope::{ModuleScope, ValkeyData, ValkeyRuntime},
  },
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
const DEFAULT_VK_TENANT: &str = "anydb";
/// Interval between background Valkey store GC drains.
const GC_INTERVAL: Duration = Duration::from_secs(1);
/// Interval between two recomputations of the blocked-consumer metadata scopes.
const CDC_SCOPE_REFRESH: Duration = Duration::from_millis(250);
/// First reconnect delay of one failed CDC feed.
const CDC_BACKOFF_MIN_MS: u64 = 50;
/// Ceiling of the exponential reconnect delay.
const CDC_BACKOFF_MAX_MS: u64 = 5_000;
/// Scope refresh ticks a metadata feed stays open after its last blocked consumer.
const META_FEED_IDLE_TICK: u32 = 3;

/// Resolved control plane, data plane and storage backend of one scope.
struct ValkeyPlaneSet {
  /// Tenant control-plane store.
  store: ValkeyTenantStore,
  /// Resolved data plane.
  data: ValkeyData,
  /// Cluster connection the runtime keeps alive.
  cluster: Rc<CoreClusterRuntime>,
}

/// Returns the core-local shared auth plane and active-session registry.
///
/// `valkey_init` is held across the asynchronous connection window, so sibling
/// workers of one event loop never race into `CoreClusterRuntime::connect_real`
/// or build two split `ActiveSessionTable` registries. The runtime is installed
/// into the scope and released with it, so a later run starts fresh.
async fn shared_valkey_runtime(
  scope: &ModuleScope,
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
  wake_mesh: Option<ValkeyWakeMesh>,
) -> Result<ValkeyRuntime> {
  let existing = scope.valkey_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let _guard = scope.valkey_init.lock().await;
  let existing = scope.valkey_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let plane_set = valkey_plane(cfg).await?;
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  bootstrap_default_valkey(
    &plane_set.store,
    &ValkeyBootstrapReq {
      tenant_name: DEFAULT_VK_TENANT,
      keyspace_id: plane_set.data.keyspace_id,
      password: passwd.as_deref(),
      timeout_ceiling: cfg.engine.default_tenant_timeout,
    },
    stop,
  )
  .await
  .map_err(|err| Error::Server(err.to_string()))?;
  let auth = ValkeyAuth::with_tikv_node(
    AUTH_TENANT_CAP,
    plane_set.store,
    cluster_node_id,
    lease_slot,
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_default_tenant(DEFAULT_VK_TENANT);
  // Each worker core owns one arena inbox driven by its real event-loop wake
  // handle, so a producer on another core never leaves a blocked consumer
  // waiting for the CDC resolved-timestamp cadence.
  let backend = ValkeyBackend::from_parts(
    plane_set.data.client.clone(),
    plane_set.data.keyspace_id,
    &plane_set.data.prefix,
    cfg.valkey.inline_value_max_byte,
  )
  .with_max_databases(cfg.valkey.max_databases);
  let (backend, pump_rx) = match wake_mesh {
    Some(mesh) => {
      let (backend, pump_rx) = mesh.into_parts(backend);
      (backend, Some(pump_rx))
    }
    // A single-event-loop deployment has no sibling core to fan out to, so its
    // queues keep their owned inbox and synchronous pump.
    None => (backend, None),
  };
  let backend = Rc::new(backend);
  // The pump owns every shared inbox read of this core, so a cross-core wake
  // is dispatched to every queue instead of being consumed by one of them.
  if let Some(pump_rx) = pump_rx {
    let pump_backend = Rc::clone(&backend);
    let pump_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(pump_stop.wait(), pump_rx.recv()).await {
          Either::Left(()) => return,
          Either::Right(Ok(())) => {
            pump_backend.pump_queue_wake();
          }
          Either::Right(Err(_)) => return,
        }
      }
    });
  }
  // The topology installs its core-level billing ring on the scope before the
  // runtime is built, so every session reports into the rollup the admin
  // endpoint serves instead of a private, unobservable ring.
  let usage = scope
    .valkey_usage
    .borrow()
    .clone()
    .ok_or_else(|| Error::Server(String::from("the module scope has no billing ring")))?;
  let control = plane_set.cluster.keyspace().sys().clone();
  *scope.valkey_plane.borrow_mut() = Some(plane_set.cluster);
  let runtime = ValkeyRuntime {
    auth: Rc::new(auth),
    active: Rc::new(ActiveSessionTable::new()),
    backend,
    control,
    usage,
  };
  spawn_lease_renew_task(Rc::clone(&runtime.auth), "valkey", stop);
  *scope.valkey_runtime.borrow_mut() = Some(runtime.clone());
  Ok(runtime)
}

/// Resolves the control-plane store and data plane once per scope.
///
/// A real deployment reuses [`CoreClusterRuntime`] for the keyspace layout and
/// the TiKV clients, so an empty PD endpoint set is rejected instead of
/// silently serving an uninitialised store.
async fn valkey_plane(cfg: &DaemonCfg) -> Result<ValkeyPlaneSet> {
  if cfg.engine.pd_endpoint_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )));
  }
  let runtime = Rc::new(
    CoreClusterRuntime::connect_real(&cfg.engine, &[EngineKind::Valkey])
      .await
      .map_err(Error::Engine)?,
  );
  let store = runtime.sys_tenant_store().map_err(Error::Engine)?;
  let backend = runtime
    .keyspace()
    .engine(EngineKind::Valkey)
    .ok_or_else(|| Error::Server(String::from("the valkey data keyspace was not resolved")))?;
  let client = backend.clone();
  let codec = runtime
    .keyspace()
    .engine_codec(EngineKind::Valkey)
    .ok_or_else(|| Error::Server(String::from("the valkey keyspace codec is missing")))?;
  Ok(ValkeyPlaneSet {
    store,
    data: ValkeyData {
      client,
      keyspace_id: codec.id(),
      prefix: codec.name().to_owned(),
    },
    cluster: runtime,
  })
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let ModuleCtx {
    cfg,
    engine_cfg,
    scope,
    cluster_node_id,
    core_id,
    stop,
    stat_li,
    wake_mesh,
  } = ctx;
  // Reject missing TLS material before the runtime is built and before the GC
  // task is spawned, so a failed listener leaves no task behind.
  if cfg.engine.tls_mode == TlsMode::Require
    && (cfg.engine.tls_cert.is_none() || cfg.engine.tls_key.is_none())
  {
    return Err(Error::Invalid(String::from(
      "TLS is required but tls_cert or tls_key is missing",
    )));
  }
  let mut handle_li = Vec::new();
  let node_id = u64::from(cluster_node_id);
  let lease_slot = lease_core_id(core_id, EngineKind::Valkey)?;
  let runtime =
    shared_valkey_runtime(scope, cfg, cluster_node_id, lease_slot, stop, wake_mesh).await?;
  spawn_store_gc(&runtime, cfg.valkey.gc_batch_size, node_id, core_id, stop);
  let mut plain_server = build_server(&runtime, node_id, core_id);
  if cfg.engine.tls_mode == TlsMode::Require {
    plain_server = plain_server.with_tls(tls_acceptor(cfg, scope)?);
  }
  let mut listen_li = vec![(engine_cfg.plain_listen, plain_server)];
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    listen_li.push((
      addr,
      build_server(&runtime, node_id, core_id).with_tls(slot),
    ));
  }
  // Every listener of this core shares one CDC consumer, so the plaintext and
  // TLS servers never open two full keyspace streams. Same-thread listeners are
  // additionally linked through the mesh for zero-latency local fan-out.
  if let Some((_, first)) = listen_li.first()
    && let Some((_, second)) = listen_li.get(1)
  {
    first.link_mesh(second);
  }
  let cdc_li: Vec<ValkeyCdcHandle<_>> = listen_li
    .iter()
    .map(|(_, server)| server.cdc_handle())
    .collect();
  spawn_cdc_consumer(scope, cdc_li, node_id, stop);
  let outbound_tap_li: Vec<_> = listen_li
    .iter()
    .map(|(_, server)| server.outbound_tap())
    .collect();
  if let Some(cluster) = scope.valkey_plane.borrow().clone() {
    let worker_stop = stop.clone();
    spawn_local(async move {
      let Some(mut resume_ts) = current_tso(&cluster, &worker_stop).await.map(Tso::new) else {
        return;
      };
      loop {
        let Ok(mut feed) = open_feed(&cluster, FeedScope::Repl, resume_ts.get()) else {
          if let Either::Left(()) = select(
            worker_stop.wait(),
            sleep(Duration::from_millis(CDC_BACKOFF_MIN_MS)),
          )
          .await
          {
            return;
          }
          continue;
        };
        loop {
          match select(worker_stop.wait(), feed.next()).await {
            Either::Left(()) => {
              feed.abort();
              return;
            }
            Either::Right(Ok(Some(batch))) => {
              for tap in &outbound_tap_li {
                if let Err(err) = tap(batch.change_li.as_slice(), batch.resolved_ts.get()) {
                  log::warn!("valkey outbound replication tap failed: {err}");
                }
              }
              resume_ts = batch.resolved_ts.max(resume_ts);
              if !batch.change_li.is_empty() {
                continue;
              }
            }
            Either::Right(Ok(None)) => {}
            Either::Right(Err(_)) => {
              feed.abort();
              break;
            }
          }
          if let Either::Left(()) = select(worker_stop.wait(), sleep(CDC_FEED_IDLE)).await {
            feed.abort();
            return;
          }
        }
        if let Either::Left(()) = select(worker_stop.wait(), sleep(CDC_FEED_IDLE)).await {
          return;
        }
      }
    });
  }
  for (addr, server) in listen_li {
    handle_li.push(spawn_listener(addr, server, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Precise key range one core consumes from the Valkey data keyspace.
#[derive(Debug, Clone, Copy)]
enum FeedScope {
  /// Control-plane metadata: cancel signals and runtime ACL documents.
  Sys,
  /// `SYS_VALKEY_PUBSUB` registry rows.
  Pubsub,
  /// `SYS_VALKEY_SCRIPT` cache rows.
  Script,
  /// `SYS_VALKEY_FUNC` registry rows.
  Func,
  /// `SYS_VALKEY_DB_MAP` rotation rows.
  DbMap,
  /// Whole data keyspace tap feeding outbound PSYNC streams.
  Repl,
  /// Metadata rows of one physical database that holds a blocked consumer.
  Meta {
    tenant_id: TenantId,
    scope: PhysScope,
  },
}

/// Tenant and physical scope of one metadata feed.
type MetaScope = (TenantId, PhysScope);

/// One open metadata feed and its idle debounce counter.
struct MetaFeedSlot {
  /// Child shutdown that stops only this feed.
  shutdown: Shutdown,
  /// Consecutive refresh ticks the scope held no blocked consumer.
  idle_tick: u32,
}

/// Control-plane rows the daemon consumes.
///
/// A cancel signal is matched by the local node prefix, and a runtime ACL
/// document by its tenant key layout, so unrelated catalog rows never reach a
/// worker core.
fn is_control_change(node_id: u64, key: &[u8]) -> bool {
  decode_cancel_signal_tail(node_id, key).is_ok()
    || parse_acl_doc_key(key).is_some_and(|(_, engine, ..)| engine == EngineKind::Valkey)
}

/// Feed adapter that projects one ordered CDC batch onto Valkey-consumable rows.
struct ValkeyCdcFeed<S: CdcFeedSpi> {
  inner: RuntimeCdcFeed<S>,
  scope: FeedScope,
  node_id: u64,
}

impl<S: CdcFeedSpi> CdcRowFeed for ValkeyCdcFeed<S> {
  fn next_row_batch(&mut self) -> impl Future<Output = anydb_base::Result<Option<CdcBatch>>> {
    let scope = self.scope;
    let node_id = self.node_id;
    async move {
      let batch = self.inner.next().await.map_err(AnydbBaseError::from)?;
      Ok(batch.map(|batch| {
        let row_li = batch
          .change_li
          .into_iter()
          .filter(|change| match scope {
            FeedScope::Sys => is_control_change(node_id, &change.key),
            FeedScope::Pubsub
            | FeedScope::Script
            | FeedScope::Func
            | FeedScope::DbMap
            | FeedScope::Meta { .. } => true,
            FeedScope::Repl => false,
          })
          .map(|change| CdcRow {
            key: change.key,
            value: change.value,
            commit_ts: change.commit_ts,
          })
          .collect();
        CdcBatch {
          resolved_ts: batch.resolved_ts,
          row_li,
        }
      }))
    }
  }

  fn abort(&mut self) {
    self.inner.abort();
  }
}

/// Opens one precise feed at `start_ts`.
fn open_feed(
  cluster: &CoreClusterRuntime,
  scope: FeedScope,
  start_ts: u64,
) -> anydb::Result<RuntimeCdcFeed<impl CdcFeedSpi>> {
  match scope {
    FeedScope::Sys => cluster.open_sys_meta_cdc(Tso::new(start_ts)),
    FeedScope::Pubsub => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[0].0.to_vec(),
      DATA_CDC_RANGE_LI[0].1.to_vec(),
    ),
    FeedScope::Script => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[1].0.to_vec(),
      DATA_CDC_RANGE_LI[1].1.to_vec(),
    ),
    FeedScope::Func => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[2].0.to_vec(),
      DATA_CDC_RANGE_LI[2].1.to_vec(),
    ),
    FeedScope::DbMap => {
      let (begin, end) = db_map_cdc_range();
      cluster.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    }
    // The outbound PSYNC tap watches every logical data row; the projector of
    // each exported scope drops the rows that belong to another tenant or
    // database.
    FeedScope::Repl => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      Vec::new(),
      vec![0xFF],
    ),
    FeedScope::Meta { tenant_id, scope } => {
      let (begin, end) = meta_cdc_range(tenant_id, scope);
      cluster.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    }
  }
}

/// Resolves the current PD TSO, retrying until it succeeds or the worker stops.
///
/// A startup read that fails must not drop every CDC range, so the failure is
/// retried with exponential backoff and only a shutdown ends the attempt.
async fn current_tso(cluster: &CoreClusterRuntime, stop: &Shutdown) -> Option<u64> {
  let mut backoff_ms = CDC_BACKOFF_MIN_MS;
  loop {
    let Some(client) = cluster.keyspace().engine(EngineKind::Valkey) else {
      log::warn!("valkey CDC consumer has no data keyspace");
      return None;
    };
    match client.tso().await {
      Ok(ts) => return Some(ts),
      Err(err) => log::warn!("valkey CDC consumer could not read its start timestamp: {err}"),
    }
    if let Either::Left(()) = select(stop.wait(), sleep(Duration::from_millis(backoff_ms))).await {
      return None;
    }
    backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
  }
}

/// Spawns one feed task with exponential-backoff reconnection.
///
/// The resume cursor is local to this stream, so a reconnect of one range can
/// never move another range's cursor or skip its rows. The backoff resets as
/// soon as a connection delivers a batch, so a healthy stream never keeps a
/// lock-step five-second delay after one transient failure.
fn spawn_feed_task(
  cluster: Rc<CoreClusterRuntime>,
  scope: FeedScope,
  handle_li: Rc<Vec<ValkeyCdcHandle>>,
  node_id: u64,
  stop: &Shutdown,
  start_ts: u64,
) {
  let worker_stop = stop.clone();
  spawn_local(async move {
    let mut resume_ts = Tso::new(start_ts);
    let mut backoff_ms = CDC_BACKOFF_MIN_MS;
    loop {
      let Ok(feed) = open_feed(&cluster, scope, resume_ts.get()) else {
        log::warn!(
          "valkey CDC feed {scope:?} could not open at {}",
          resume_ts.get()
        );
        if let Either::Left(()) =
          select(worker_stop.wait(), sleep(Duration::from_millis(backoff_ms))).await
        {
          return;
        }
        backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
        continue;
      };
      let mut feed = ValkeyCdcFeed {
        inner: feed,
        scope,
        node_id,
      };
      // A metadata feed opened after a waiter parked may start above the commit
      // that waiter missed, so one explicit wake makes every parked consumer
      // of the scope recheck before the feed starts delivering.
      if let FeedScope::Meta { tenant_id, scope } = scope {
        for handle in handle_li.iter() {
          handle.wake_scope(tenant_id, scope);
        }
      }
      let progressed = match consume_cdc_row_feed(
        &mut feed,
        handle_li.as_slice(),
        &worker_stop,
        &mut resume_ts,
      )
      .await
      {
        Ok(CdcDrainOutcome::Stop) => return,
        Ok(CdcDrainOutcome::Reconnect { progressed }) => progressed,
        Err(err) => {
          log::warn!("valkey CDC feed {scope:?} apply failed: {err}");
          false
        }
      };
      // A reconnect may have skipped rows, so every locally cached metadata
      // plane reloads from the control plane before it is trusted again.
      for handle in handle_li.iter() {
        handle.mark_resync();
      }
      if progressed {
        backoff_ms = CDC_BACKOFF_MIN_MS;
      }
      log::warn!(
        "valkey CDC feed {scope:?} reconnecting from {}",
        resume_ts.get()
      );
      if let Either::Left(()) =
        select(worker_stop.wait(), sleep(Duration::from_millis(backoff_ms))).await
      {
        return;
      }
      backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
    }
  });
}

/// Builds one child shutdown that also fires when its parent stops.
///
/// The linker exits as soon as either side fires, so a metadata feed that is
/// closed early never leaves a watcher behind.
fn child_shutdown(parent: &Shutdown) -> Shutdown {
  let child = Shutdown::new();
  let parent_wait = parent.clone();
  let child_wait = child.clone();
  let child_trigger = child.clone();
  spawn_local(async move {
    if let Either::Left(()) = select(parent_wait.wait(), child_wait.wait()).await {
      child_trigger.trigger();
    }
  });
  child
}

/// Coordinates the metadata feeds of the databases that currently block.
///
/// A new scope opens at a fresh TSO, so it can never start behind PD's GC
/// safepoint. A scope that stays unblocked beyond the debounce window is
/// closed through its own child shutdown and released from the list, so a
/// burst of short-lived blockers cannot leak one feed per historical scope.
fn spawn_meta_coordinator(
  cluster: Rc<CoreClusterRuntime>,
  handle_li: Rc<Vec<ValkeyCdcHandle>>,
  node_id: u64,
  stop: Shutdown,
) {
  spawn_local(async move {
    // The blocked-scope set of one core is tiny, so a flat list keeps the
    // bookkeeping trivial and needs no hash dependency in this crate.
    let mut opened_li: Vec<(MetaScope, MetaFeedSlot)> = Vec::new();
    loop {
      let mut seen_li: Vec<MetaScope> = Vec::new();
      for handle in handle_li.iter() {
        for key in handle.blocked_scope_li() {
          if !seen_li.contains(&key) {
            seen_li.push(key);
          }
        }
      }
      let mut closing_li = Vec::new();
      for (key, slot) in &mut opened_li {
        if seen_li.contains(key) {
          slot.idle_tick = 0;
        } else {
          slot.idle_tick = slot.idle_tick.saturating_add(1);
          if slot.idle_tick >= META_FEED_IDLE_TICK {
            closing_li.push(*key);
          }
        }
      }
      for key in closing_li {
        if let Some(pos) = opened_li.iter().position(|(held, _)| *held == key) {
          let (_, slot) = opened_li.swap_remove(pos);
          slot.shutdown.trigger();
        }
      }
      for key in &seen_li {
        if opened_li.iter().any(|(held, _)| held == key) {
          continue;
        }
        let (tenant_id, scope) = *key;
        let Some(start_ts) = current_tso(&cluster, &stop).await else {
          return;
        };
        let child = child_shutdown(&stop);
        opened_li.push((
          *key,
          MetaFeedSlot {
            shutdown: child.clone(),
            idle_tick: 0,
          },
        ));
        spawn_feed_task(
          Rc::clone(&cluster),
          FeedScope::Meta { tenant_id, scope },
          Rc::clone(&handle_li),
          node_id,
          &child,
          start_ts,
        );
      }
      if let Either::Left(()) = select(stop.wait(), sleep(CDC_SCOPE_REFRESH)).await {
        return;
      }
    }
  });
}

/// Spawns one CDC consumer set for every listener of this worker core.
///
/// The consumer observes the control-plane cancel/ACL prefixes and the three
/// precise data-plane registries, and opens a metadata feed per database that
/// actually holds a blocked consumer. Every committed change is applied to
/// every listener handle of the core, so a plaintext and a TLS listener share
/// one state instead of pulling two full keyspace streams.
fn spawn_cdc_consumer(
  scope: &ModuleScope,
  handle_li: Vec<ValkeyCdcHandle>,
  node_id: u64,
  stop: &Shutdown,
) {
  let Some(cluster) = scope.valkey_plane.borrow().clone() else {
    log::warn!("valkey CDC consumer has no resolved cluster runtime");
    return;
  };
  let handle_li = Rc::new(handle_li);
  let worker_stop = stop.clone();
  spawn_local(async move {
    let Some(start_ts) = current_tso(&cluster, &worker_stop).await else {
      return;
    };
    for feed_scope in [
      FeedScope::Sys,
      FeedScope::Pubsub,
      FeedScope::Script,
      FeedScope::Func,
      FeedScope::DbMap,
    ] {
      spawn_feed_task(
        Rc::clone(&cluster),
        feed_scope,
        Rc::clone(&handle_li),
        node_id,
        &worker_stop,
        start_ts,
      );
    }
    spawn_meta_coordinator(
      Rc::clone(&cluster),
      Rc::clone(&handle_li),
      node_id,
      worker_stop.clone(),
    );
  });
}

/// Spawns the background store GC drain of every active tenant and database.
///
/// The task shares the listener backend, so it drains the same deferred expiry
/// queue the foreground commands fill instead of keeping a private store map.
fn spawn_store_gc(
  runtime: &ValkeyRuntime,
  batch: usize,
  node_id: u64,
  core_id: u32,
  stop: &Shutdown,
) {
  let server = build_server(runtime, node_id, core_id);
  let worker_stop = stop.clone();
  spawn_local(async move {
    loop {
      let failed = server.drain_all_gc(batch).await;
      if failed > 0 {
        log::warn!("valkey store GC failed for {failed} tenant/database pairs");
      }
      if let Either::Left(()) = select(worker_stop.wait(), sleep(GC_INTERVAL)).await {
        return;
      }
    }
  });
}

/// Builds one server sharing the scope-local auth, backend and active-session registry.
fn build_server(runtime: &ValkeyRuntime, node_id: u64, core_id: u32) -> ValkeyServer {
  valkey_server(
    Rc::clone(&runtime.auth),
    Rc::clone(&runtime.backend),
    runtime.control.clone(),
    Rc::clone(&runtime.active),
    runtime.usage.clone(),
    node_id,
  )
  .with_core_id(core_id)
}

/// Assembles one Valkey server over explicit planes and binds `usage` to every session.
#[must_use]
pub fn valkey_server<B: KvClient + 'static>(
  auth: Rc<ValkeyAuthPlane<B>>,
  backend: Rc<ValkeyBackend<B>>,
  control: B,
  active: Rc<ActiveSessionTable>,
  usage: UsageSender,
  node_id: u64,
) -> ValkeyServer<B> {
  ValkeyServer::with_backend(auth, backend)
    .with_control_client(control)
    .with_shared_active_table(active)
    .with_usage(usage)
    .with_node_id(node_id)
}

/// Serves one bound Valkey listener until shutdown.
fn spawn_listener(
  addr: SocketAddr,
  server: ValkeyServer,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let hook = server.hook();
  let worker_stop = stop.clone();
  let mut core = CoreServer::build(listener, server, hook, core_cfg(), worker_stop.clone())
    .map_err(Error::Net)?;
  stat_li.borrow_mut().push(core.stat());
  Ok(spawn_local(async move {
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
