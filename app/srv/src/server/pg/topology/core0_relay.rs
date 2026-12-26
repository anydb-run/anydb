//! Core 0 boot coordination, stop relays, and listener readiness gates.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  result::Result as CoreResult,
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_pg_engine::{EngineCtx, Error as EngineError};
use hio::{Either, select, try_spawn_local_in};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::sleep;

use super::bus::{CoreBootHandoff, send_stop_all};
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use crate::role::ResolvedRoles;
#[cfg(not(feature = "mail_send"))]
use crate::server::admin_uds::spawn_admin_uds_task;
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::spawn_admin_uds_task_with_mail;
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use crate::server::{node, obj_adapter::NodeObjStore};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  reload::ReloadHandle,
  server::{
    admin_uds::{BootGate, ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher},
    bootstrap::{ListenerHandle, StopTx, await_listener_li},
    generic::RealModuleListener,
    hook::WakeTap,
    kv_adapter::NodeKvBackend,
    pg::sched::BACKGROUND_GROUP,
  },
};

pub(super) struct Core0RelayCfg {
  pub(super) cfg: DaemonCfg,
  #[cfg(any(feature = "role-compact", feature = "role-s3"))]
  pub(super) roles: ResolvedRoles,
  #[cfg(any(feature = "role-compact", feature = "role-s3"))]
  pub(super) worker_core_idx: usize,
  pub(super) expected_pg_stat_cnt: usize,
  pub(super) boot_gate: BootGate,
  pub(super) stop: Shutdown,
  pub(super) failure: Rc<RefCell<Option<Error>>>,
  pub(super) stat_li: Rc<RefCell<Vec<ServerStat>>>,
  pub(super) module_bound: Rc<Cell<bool>>,
  pub(super) reload_handle: Option<ReloadHandle>,
  pub(super) boot_tx_li: Vec<MAsyncTx<mpmc::One<bool>>>,
  pub(super) ready_rx_li: Vec<MAsyncRx<mpmc::One<bool>>>,
  #[cfg(any(feature = "role-compact", feature = "role-s3"))]
  pub(super) obj: Option<NodeObjStore>,
  #[cfg(feature = "role-s3")]
  pub(super) kv: NodeKvBackend,
  pub(super) engine: Rc<EngineCtx<NodeKvBackend>>,
}

pub(super) async fn wait_local_listeners_bound(
  stop: &Shutdown,
  boot_gate: &BootGate,
  module_bound: &Rc<Cell<bool>>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  expected_pg_stat_cnt: usize,
) -> bool {
  let mut tap: Option<WakeTap> = None;
  loop {
    if stop.hit() {
      return false;
    }
    if boot_gate.is_ready() && module_bound.get() && stat_li.borrow().len() >= expected_pg_stat_cnt
    {
      return true;
    }
    let wake_tap = tap.get_or_insert_with(WakeTap::register);
    if matches!(select(stop.wait(), wake_tap.wait()).await, Either::Left(())) {
      return false;
    }
  }
}

/// Spawns core 0's shutdown coordinator that waits for SQL workers before closing Infra.
pub(super) fn spawn_core0_coord(
  core_stop: &Shutdown,
  shutdown_grace_ms: u64,
  worker_cnt: usize,
  infra_stop_tx: CloseHandle<mpmc::Null>,
  worker_exit_rx: MAsyncRx<mpmc::Ring<()>>,
  stop_tx_all: &[StopTx],
) {
  let coord_stop = core_stop.clone();
  let coord_grace = Duration::from_millis(shutdown_grace_ms).saturating_add(Duration::from_secs(5));
  if try_spawn_local_in(BACKGROUND_GROUP, async move {
    coord_stop.wait().await;
    let mut deadline = pin!(sleep(coord_grace));
    let mut done = 0_usize;
    while done < worker_cnt {
      match select(&mut deadline, worker_exit_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(())) => done = done.saturating_add(1),
      }
    }
    if done >= worker_cnt {
      sleep(Duration::from_millis(20)).await;
    }
    drop(infra_stop_tx);
  })
  .is_err()
  {
    core_stop.trigger();
    send_stop_all(stop_tx_all, false);
  }
}

/// Bridges `core_stop` and delayed post-flush `b_stop_rx` onto `backend_stop`.
pub(super) fn spawn_backend_stop_bridges(
  core_stop: &Shutdown,
  backend_stop: &Shutdown,
  b_stop_rx: MAsyncRx<mpmc::One<()>>,
) -> CoreResult<MAsyncTx<mpmc::One<()>>, EngineError> {
  if core_stop.hit() {
    backend_stop.trigger();
  }
  let (boot_ok_tx, boot_ok_rx) = mpmc::one_async::<()>();
  let boot_core_stop = core_stop.clone();
  let boot_backend_stop = backend_stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    if !matches!(
      select(boot_ok_rx.recv(), boot_core_stop.wait()).await,
      Either::Left(Ok(()))
    ) {
      boot_backend_stop.trigger();
    }
  }) {
    core_stop.trigger();
    backend_stop.trigger();
    return Err(EngineError::Runtime(Box::new(format!(
      "failed to spawn backend boot-abort bridge: {err}"
    ))));
  }

  let post_stop = backend_stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _ = select(post_stop.wait(), b_stop_rx.recv()).await;
    post_stop.trigger();
  }) {
    core_stop.trigger();
    backend_stop.trigger();
    return Err(EngineError::Runtime(Box::new(format!(
      "failed to spawn backend post-flush bridge: {err}"
    ))));
  }
  Ok(boot_ok_tx)
}

/// Watches per-core backend listener handles until `backend_stop` fires after Infra usage flush.
pub(super) fn spawn_backend_extra_watcher(
  core_stop: &Shutdown,
  backend_stop: &Shutdown,
  extra_handles: Vec<ListenerHandle>,
  b_done_tx: MAsyncTx<mpmc::One<Result<()>>>,
  stop_tx_all: &[StopTx],
  core0_err_sender: Option<MAsyncTx<mpmc::One<Error>>>,
) -> CoreResult<(), EngineError> {
  if extra_handles.is_empty() {
    let _ = b_done_tx.try_send(Ok(()));
    return Ok(());
  }
  let watch_b_stop = backend_stop.clone();
  let watch_c_stop = core_stop.clone();
  let stop_tx_err = stop_tx_all.to_vec();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    match await_listener_li(&watch_b_stop, extra_handles).await {
      Ok(()) => {
        let _ = b_done_tx.try_send(Ok(()));
      }
      Err(err) => {
        if !watch_b_stop.hit() {
          watch_b_stop.trigger();
          watch_c_stop.trigger();
          send_stop_all(&stop_tx_err, false);
        }
        if let Some(err_tx) = core0_err_sender {
          let msg = err.to_string();
          let _ = err_tx.try_send(err);
          let _ = b_done_tx.try_send(Err(Error::Server(msg)));
        } else {
          let _ = b_done_tx.try_send(Err(err));
        }
      }
    }
  })
  .map(|_| ())
  .map_err(|err| {
    core_stop.trigger();
    backend_stop.trigger();
    send_stop_all(stop_tx_all, false);
    EngineError::Runtime(Box::new(format!(
      "failed to spawn backend listener watcher: {err}"
    )))
  })
}

/// Bridges `core_stop` with the worker core.
pub(super) fn spawn_core_stop_relay(
  core_stop: &Shutdown,
  w_exit_tx: Option<MAsyncTx<mpmc::Ring<()>>>,
) -> CoreResult<CoreBootHandoff, EngineError> {
  let (boot_stop_tx, boot_stop_rx) = mpmc::one_async::<()>();
  let (worker_stop_tx, worker_stop_rx) = mpmc::one_async::<()>();
  let relay_stop = core_stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    match select(relay_stop.wait(), worker_stop_rx.recv()).await {
      Either::Left(()) => {
        let _ = boot_stop_tx.try_send(());
      }
      Either::Right(Ok(())) => {
        relay_stop.trigger();
      }
      Either::Right(Err(_)) => {
        relay_stop.wait().await;
        let _ = boot_stop_tx.try_send(());
      }
    }
  }) {
    core_stop.trigger();
    return Err(EngineError::Runtime(Box::new(format!(
      "failed to spawn worker stop relay: {err}"
    ))));
  }

  Ok(CoreBootHandoff {
    w_exit_tx,
    boot_stop_rx,
    worker_stop_tx,
  })
}

pub(super) fn bridge_worker_shutdown(
  worker_stop: &Shutdown,
  boot_stop_rx: MAsyncRx<mpmc::One<()>>,
  worker_stop_tx: MAsyncTx<mpmc::One<()>>,
) -> Result<()> {
  if boot_stop_rx.try_recv().is_ok() {
    worker_stop.trigger();
    return Ok(());
  }
  let ws_stop = worker_stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    match select(ws_stop.wait(), boot_stop_rx.recv()).await {
      Either::Left(()) => {
        let _ = worker_stop_tx.try_send(());
      }
      Either::Right(Ok(())) => {
        ws_stop.trigger();
      }
      Either::Right(Err(_)) => {
        ws_stop.wait().await;
        let _ = worker_stop_tx.try_send(());
      }
    }
  })
  .map_err(|err| {
    worker_stop.trigger();
    Error::Server(format!("failed to spawn worker shutdown bridge: {err}"))
  })?;
  Ok(())
}

pub(super) async fn init_worker_boot_gate(
  local: usize,
  cfg: &DaemonCfg,
  engine: &Rc<EngineCtx<NodeKvBackend>>,
  module: &RealModuleListener,
  boot_rx: Option<MAsyncRx<mpmc::One<bool>>>,
  stop: &Shutdown,
) -> Result<BootGate> {
  if local == 0 {
    let gate = BootGate::new(false);
    if let Some(admin_uds_path) = cfg.admin_uds.clone() {
      #[cfg(feature = "mail_send")]
      spawn_admin_uds_task_with_mail(
        Rc::clone(engine.tenant_plane()),
        admin_uds_path,
        cfg.node_key.clone(),
        gate.clone(),
        stop,
        module.admin_mail_init_cfg(engine.backend.obj()),
      )
      .await?;
      #[cfg(not(feature = "mail_send"))]
      spawn_admin_uds_task(
        Rc::clone(engine.tenant_plane()),
        admin_uds_path,
        cfg.node_key.clone(),
        gate.clone(),
        stop,
      )
      .await?;
    }
    #[cfg(not(feature = "mail_send"))]
    let _ = module;
    spawn_bootstrap_poll_watcher(engine.tenant_plane(), &gate, stop)?;
    return Ok(gate);
  }
  let gate = BootGate::new(false);
  let rx = boot_rx
    .ok_or_else(|| Error::Server(String::from("boot gate channel missing for sibling core")))?;
  let gate_share = gate.clone();
  let gate_stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    if matches!(
      select(gate_stop.wait(), rx.recv()).await,
      Either::Right(Ok(true))
    ) {
      gate_share.mark_ready();
    }
  }) {
    stop.trigger();
    return Err(Error::Server(format!(
      "failed to spawn boot-gate waiter task: {err}"
    )));
  }
  Ok(gate)
}

/// Ensures worker-core relay services consume core 0's shared object client, never a split local store.
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
fn resolve_shared_relay_obj(
  roles: ResolvedRoles,
  worker_core_idx: usize,
  obj: Option<NodeObjStore>,
) -> Result<Option<NodeObjStore>> {
  if !roles.obj || worker_core_idx == 0 {
    return Ok(obj);
  }
  match obj {
    Some(NodeObjStore::Remote(_)) => Ok(obj),
    #[cfg(feature = "role-obj")]
    Some(NodeObjStore::Local(_) | NodeObjStore::Pool(_)) => Err(Error::Invalid(format!(
      "worker core {worker_core_idx} must route via core 0 ObjRpcServer rather than a split local store"
    ))),
    None => Err(Error::Invalid(String::from(
      "role-obj worker relay requires shared core 0 object client",
    ))),
  }
}

pub(super) fn spawn_core0_boot_relay(relay: Core0RelayCfg) -> Result<()> {
  let stop = relay.stop.clone();
  let fut = async move {
    let mut reload_handle = relay.reload_handle;
    match ensure_startup_bootstrap_wait(
      relay.engine.tenant_plane(),
      relay.cfg.node.consensus_peer_li.len() > 1,
      &relay.stop,
    )
    .await
    {
      Ok(true) => relay.boot_gate.mark_ready(),
      Ok(false) => {}
      Err(_) if relay.stop.hit() => return,
      Err(err) => {
        let mut slot = relay.failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
        relay.stop.trigger();
        return;
      }
    }
    if let Some(rh) = reload_handle.as_ref() {
      rh.notify_pre_init_if_needed(
        relay.cfg.admin_uds.is_some(),
        relay.boot_gate.is_ready(),
        &relay.stop,
      );
    }
    let initialized = relay.boot_gate.wait_ready(&relay.stop).await;
    for tx in relay.boot_tx_li {
      let _ = tx.try_send(initialized);
    }
    if !initialized {
      return;
    }
    #[cfg(any(feature = "role-compact", feature = "role-s3"))]
    const SINGLE_INSTANCE_GATE_CORE: usize = 0;
    #[cfg(any(feature = "role-compact", feature = "role-s3"))]
    let mut bg_handles = Vec::new();
    #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
    let bg_handles: Vec<ListenerHandle> = Vec::new();
    #[cfg(any(feature = "role-compact", feature = "role-s3"))]
    let shared_obj = match resolve_shared_relay_obj(relay.roles, relay.worker_core_idx, relay.obj) {
      Ok(obj) => obj,
      Err(err) => {
        let mut slot = relay.failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
        relay.stop.trigger();
        return;
      }
    };
    #[cfg(feature = "role-compact")]
    {
      #[cfg(feature = "role-s3")]
      let compact_obj = shared_obj.clone();
      #[cfg(not(feature = "role-s3"))]
      let compact_obj = shared_obj;
      match node::spawn_compact_worker(
        &relay.cfg,
        relay.roles,
        // `node::spawn_compact_worker` gates single-instance startup on `core_idx == 0`,
        // while `compact_obj` routes through core 0's authoritative `ObjRpcServer`.
        SINGLE_INSTANCE_GATE_CORE,
        compact_obj,
        &relay.stop,
      ) {
        Ok(Some(compact_handle)) => bg_handles.push(compact_handle),
        Ok(None) => {}
        Err(err) => {
          let mut slot = relay.failure.borrow_mut();
          if slot.is_none() {
            *slot = Some(err);
          }
          relay.stop.trigger();
          return;
        }
      }
    }
    #[cfg(feature = "role-s3")]
    match node::spawn_s3_gateway(
      &relay.cfg,
      relay.roles,
      // `node::spawn_s3_gateway` gates single-instance startup on `core_idx == 0`,
      // while `shared_obj` routes through core 0's authoritative `ObjRpcServer`.
      SINGLE_INSTANCE_GATE_CORE,
      Some(&relay.kv),
      shared_obj,
      &relay.stop,
    ) {
      Ok(s3_li) => bg_handles.extend(s3_li),
      Err(err) => {
        let mut slot = relay.failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
        relay.stop.trigger();
        return;
      }
    }
    #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
    let _ = &relay.cfg;

    let local_bound = wait_local_listeners_bound(
      &relay.stop,
      &relay.boot_gate,
      &relay.module_bound,
      &relay.stat_li,
      relay.expected_pg_stat_cnt,
    )
    .await;
    let mut all_ready = local_bound && !relay.stop.hit();
    for rx in relay.ready_rx_li {
      if !matches!(
        select(relay.stop.wait(), rx.recv()).await,
        Either::Right(Ok(true))
      ) {
        all_ready = false;
        break;
      }
    }
    if all_ready
      && !relay.stop.hit()
      && let Some(rh) = reload_handle.take()
    {
      let _ = rh.notify_status_ready("ready");
    }
    if !bg_handles.is_empty()
      && let Err(err) = await_listener_li(&relay.stop, bg_handles).await
    {
      let mut slot = relay.failure.borrow_mut();
      if slot.is_none() {
        *slot = Some(err);
      }
      relay.stop.trigger();
    }
  };
  try_spawn_local_in(BACKGROUND_GROUP, fut).map_err(|err| {
    stop.trigger();
    Error::Server(format!("failed to spawn boot-gate relay task: {err}"))
  })?;
  Ok(())
}
