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
//! Fan-out and replication alignment follow two explicit boundaries:
//! - Intra-node cross-core: the plaintext and TLS listeners of one core share
//!   one [`OutboundPlane`] and link via [`ValkeyServer::link_mesh`], while
//!   sibling cores of a multi-core topology wire [`ValkeyServerMesh`] through
//!   [`ValkeyWakeMesh`] so cross-core `WAIT`, `KeyWakeMsg` and local
//!   publications deliver with zero polling and no manual `add_remote_peer`.
//! - Cross-node CDC: remote nodes consume committed rows via
//!   [`spawn_cdc_consumer`]. When cross-core mesh is wired on a multi-core node,
//!   all cores of the origin node skip their own `SYS_VALKEY_PUBSUB` CDC echo so
//!   no publication is ever delivered twice.
//!
//! The assembly is split by responsibility: [`runtime`] resolves the shared
//! planes, [`cdc`] consumes the committed change feeds and [`gc`] drains the
//! deferred expiry queue.

use core::cell::RefCell;
use std::{net::SocketAddr, rc::Rc, time::Duration};

use anydb_base::{EngineKind, Tso};
use anydb_kv::{GcPd, KvClient};
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
use anydb_usage::UsageSender;
use anydb_valkey_server::{
  ActiveSessionTable, NoopWake, TiKvClient, ValkeyAuthPlane, ValkeyBackend, ValkeyCdcHandle,
  ValkeyServer, ValkeyServerMesh, core_cfg,
};
use hio::{Either, current_net_core, select, spawn_local, time::sleep};

use super::{ModuleCtx, lease_core_id, tls_acceptor};
use crate::{
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{bootstrap::ListenerHandle, scope::ValkeyRuntime},
};

mod cdc;
pub(super) mod gc;
mod runtime;

use cdc::spawn_cdc_consumer;
pub use gc::gc_pace_until;
use gc::spawn_store_gc;
use runtime::shared_valkey_runtime;

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;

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
  let (runtime, server_mesh) =
    shared_valkey_runtime(scope, cfg, cluster_node_id, lease_slot, stop, wake_mesh).await?;
  spawn_store_gc(&runtime, cfg.valkey.gc_batch_size, node_id, core_id, stop);
  let mut plain_server = build_listener_server(&runtime, node_id, core_id, server_mesh.as_ref());
  if cfg.engine.tls_mode == TlsMode::Require {
    plain_server = plain_server.with_tls(tls_acceptor(cfg, scope)?);
  }
  let mut listen_li = vec![(engine_cfg.plain_listen, plain_server)];
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    let tls_server = build_listener_server(&runtime, node_id, core_id, server_mesh.as_ref())
      .with_tls(slot)
      .with_shared_outbound_from(&listen_li[0].1);
    listen_li.push((addr, tls_server));
  }
  for (_, server) in &listen_li {
    scope.attach_policy(server.cpu_policy())?;
  }
  // Every listener of this core shares one CDC consumer, so the plaintext and
  // TLS servers never open two full keyspace streams. Same-thread listeners are
  // additionally linked through the mesh for zero-latency local fan-out.
  if let Some((_, first)) = listen_li.first()
    && let Some((_, second)) = listen_li.get(1)
  {
    first.link_mesh(second);
  }
  let cdc_li: Vec<ValkeyCdcHandle<TiKvClient>> = listen_li
    .iter()
    .map(|(_, server)| server.cdc_handle())
    .collect();
  spawn_cdc_consumer(scope, cdc_li, node_id, stop);
  if let Some(cluster) = scope.valkey_plane.borrow().clone()
    && let Some((_, primary)) = listen_li.first()
  {
    let outbound_tap = primary.outbound_tap();
    let worker_stop = stop.clone();
    spawn_local(async move {
      let Some(mut resume_ts) = cdc::current_tso(&cluster, &worker_stop).await.map(Tso::new) else {
        return;
      };
      loop {
        let Ok(mut feed) = cdc::open_repl_feed(&cluster, resume_ts.get()) else {
          if let Either::Left(()) = select(
            worker_stop.wait(),
            sleep(Duration::from_millis(cdc::CDC_BACKOFF_MIN_MS)),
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
              // Plaintext and TLS listeners on this core share one `OutboundPlane`,
              // so projecting once covers both without duplicating the backlog.
              if let Err(err) = outbound_tap(batch.change_li.as_slice(), batch.resolved_ts.get()) {
                log::warn!("valkey outbound replication tap failed: {err}");
                feed.abort();
                break;
              }
              resume_ts = batch.resolved_ts.max(resume_ts);
            }
            // A feed that ends without rows is a closed or synthetic source; a
            // real cluster feed parks inside `next`. The reconnect below backs
            // off instead of spinning on empty turns, so no fixed-period wake
            // is armed for this path.
            Either::Right(Ok(None)) | Either::Right(Err(_)) => {
              feed.abort();
              break;
            }
          }
        }
        // Reopening after a feed error backs off so a broken feed never spins;
        // this path is not reached while the cluster is quiet.
        if let Either::Left(()) = select(
          worker_stop.wait(),
          sleep(Duration::from_millis(cdc::CDC_BACKOFF_MIN_MS)),
        )
        .await
        {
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

/// Builds one listener server bound to the optional cross-core server mesh.
fn build_listener_server(
  runtime: &ValkeyRuntime,
  node_id: u64,
  core_id: u32,
  server_mesh: Option<&Rc<ValkeyServerMesh>>,
) -> ValkeyServer {
  let server = build_server(runtime, node_id, core_id);
  match server_mesh {
    Some(mesh) => server.with_core_mesh(Rc::clone(mesh)),
    None => server,
  }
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
pub fn valkey_server<B: KvClient + 'static, P: GcPd + Clone + 'static>(
  auth: Rc<ValkeyAuthPlane<B>>,
  backend: Rc<ValkeyBackend<B, P>>,
  control: B,
  active: Rc<ActiveSessionTable>,
  usage: UsageSender,
  node_id: u64,
) -> ValkeyServer<B, NoopWake, P> {
  let server = ValkeyServer::with_backend(auth, backend)
    .with_control_client(control)
    .with_shared_active_table(active)
    .with_usage(usage)
    .with_node_id(node_id);
  server.cpu_policy().enable();
  server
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
  let core = CoreServer::build(listener, server, hook, core_cfg(), worker_stop.clone())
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
