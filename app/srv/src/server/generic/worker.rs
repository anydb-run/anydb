//! Generic worker and cron execution loop for non-SQL topologies.

use core::net::SocketAddr;
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::NodeId;
use anydb_tenant::TenantPlane;
use hio_exec::{cold_pin, try_spawn_local_in};
use hio_sync::Notify;
use sd_reload::DrainGate;

use super::kv_gate::CoreBootCtx;
use crate::{
  admin::http::DeployRx,
  error::{Error, Result},
  role::{worker_limits, worker_refresh_ms},
  server::{
    bootstrap::ListenerHandle, kv_adapter::NodeKvBackend, sched::BACKGROUND_GROUP,
    stat::OutboxProbeSlot,
  },
  service::worker_http::spawn_worker_http,
  worker_host::GenericCoreFactory,
  worker_runtime::{
    FetchRx, FetchTx, WorkerKv, WorkerdRuntime, fetch_channel, load_worker_secret_keyring,
  },
};

pub(super) struct GenericWorkerArgs {
  pub(super) deploy_rx: Option<DeployRx>,
  pub(super) commit_wake: Rc<Notify>,
  pub(super) outbox_probe: OutboxProbeSlot,
  pub(super) drain_gate: Option<DrainGate>,
}

type GenericWorkerdRuntime<O> =
  WorkerdRuntime<NodeKvBackend, O, GenericCoreFactory<NodeKvBackend, O>>;

#[inline(never)]
fn build_generic_worker_runtime<O: ObjStore + ObjStreamStore + Clone + 'static>(
  backend: NodeKvBackend,
  obj: O,
  boot: CoreBootCtx<'_>,
) -> Result<(GenericWorkerdRuntime<O>, u64)> {
  let owner_node = NodeId::new(u64::from(boot.node_id.max(1)));
  let first = boot.core_idx == 0;
  let plane =
    Rc::new(TenantPlane::new(backend.clone()).map_err(|err| Error::Server(err.to_string()))?);
  let (memory_budget, max_workers, timeout_ms) = worker_limits(boot.cfg)?;
  let factory =
    GenericCoreFactory::new(plane, obj.clone(), memory_budget, max_workers).with_stream_store();
  let runtime = WorkerdRuntime::from_node(
    backend,
    owner_node,
    Some(obj),
    Some(factory),
    boot.roles.cron && first,
    Some(WorkerKv::for_node(boot.cfg, boot.roles, first)),
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_refresh_ms(worker_refresh_ms(boot.cfg))
  .with_exec_timeout(timeout_ms)
  .with_secret_keyring(load_worker_secret_keyring(boot.cfg)?);
  Ok((runtime, timeout_ms))
}

#[inline(never)]
fn spawn_worker_http_listener(
  addr: SocketAddr,
  fetch_tx: FetchTx,
  timeout_ms: u64,
  stop: &Shutdown,
  drain_gate: Option<DrainGate>,
) -> Result<Option<ListenerHandle>> {
  spawn_worker_http(addr, fetch_tx, timeout_ms, stop, drain_gate)
}

#[inline(never)]
fn spawn_worker_runtime_task<O: ObjStore + ObjStreamStore + Clone + 'static>(
  runtime: GenericWorkerdRuntime<O>,
  stop: Shutdown,
  deploy_rx: Option<DeployRx>,
  fetch_rx: Option<FetchRx>,
  commit_wake: Rc<Notify>,
) -> Result<ListenerHandle> {
  // Isolate the large worker polling future on the heap inside `cold_pin`'s
  // transient frame so neither the spawner nor `take_output_task` reserves it.
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      runtime
        .run_with_secret_cdc_and_fetch(stop, deploy_rx, fetch_rx, Some(commit_wake))
        .await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}

#[inline(never)]
pub(super) fn spawn_generic_worker_loop<O: ObjStore + ObjStreamStore + Clone + 'static>(
  backend: NodeKvBackend,
  obj: O,
  boot: CoreBootCtx<'_>,
  args: GenericWorkerArgs,
) -> Result<Vec<ListenerHandle>> {
  let GenericWorkerArgs {
    deploy_rx,
    commit_wake,
    outbox_probe,
    drain_gate,
  } = args;
  let stop = boot.stop.clone();
  let (runtime, timeout_ms) = build_generic_worker_runtime(backend, obj, boot)?;
  *outbox_probe.borrow_mut() = runtime.outbox_probe();
  let mut handle_li = Vec::with_capacity(2);
  let (fetch_tx, fetch_rx) = boot
    .cfg
    .node
    .worker_http_listen
    .map(|_| fetch_channel())
    .unzip();
  if let (Some(addr), Some(tx)) = (boot.cfg.node.worker_http_listen, fetch_tx)
    && let Some(http_handle) =
      spawn_worker_http_listener(addr, tx, timeout_ms, boot.stop, drain_gate)?
  {
    handle_li.push(http_handle);
  }
  let worker_handle = spawn_worker_runtime_task(runtime, stop, deploy_rx, fetch_rx, commit_wake)?;
  handle_li.push(worker_handle);
  Ok(handle_li)
}
