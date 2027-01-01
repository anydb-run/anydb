//! Generic worker and cron execution loop for non-SQL topologies.

use std::rc::Rc;

use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::NodeId;
use anydb_tenant::TenantPlane;
use hio_exec::try_spawn_local_in;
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
  worker_runtime::{WorkerKv, WorkerdRuntime, fetch_channel, load_worker_secret_keyring},
};

pub(super) struct GenericWorkerArgs {
  pub(super) deploy_rx: Option<DeployRx>,
  pub(super) commit_wake: Rc<Notify>,
  pub(super) outbox_probe: OutboxProbeSlot,
  pub(super) drain_gate: Option<DrainGate>,
}

pub(super) fn spawn_generic_worker_loop<O: ObjStore + ObjStreamStore + Clone + 'static>(
  backend: NodeKvBackend,
  obj: O,
  boot: CoreBootCtx<'_>,
  args: GenericWorkerArgs,
) -> Result<Vec<ListenerHandle>> {
  let owner_node = NodeId::new(u64::from(boot.node_id.max(1)));
  let stop = boot.stop.clone();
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
  *args.outbox_probe.borrow_mut() = runtime.outbox_probe();
  let mut handle_li = Vec::with_capacity(2);
  let (fetch_tx, fetch_rx) = boot
    .cfg
    .node
    .worker_http_listen
    .map(|_| fetch_channel())
    .unzip();
  if let (Some(addr), Some(tx)) = (boot.cfg.node.worker_http_listen, fetch_tx)
    && let Some(http_handle) = spawn_worker_http(addr, tx, timeout_ms, boot.stop, args.drain_gate)?
  {
    handle_li.push(http_handle);
  }
  let worker_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    runtime
      .run_with_secret_cdc_and_fetch(stop, args.deploy_rx, fetch_rx, Some(args.commit_wake))
      .await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))?;
  handle_li.push(worker_handle);
  Ok(handle_li)
}
