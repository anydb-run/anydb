//! Generic worker and cron execution loop for non-SQL topologies.

use std::rc::Rc;

use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use anydb_tenant::TenantPlane;
use hio_exec::try_spawn_local_in;
use hio_sync::Notify;

use super::kv_gate::CoreBootCtx;
use crate::{
  admin::http::DeployRx,
  error::{Error, Result},
  role::{worker_limits, worker_refresh_ms},
  server::{
    bootstrap::ListenerHandle, kv_adapter::NodeKvBackend, sched::BACKGROUND_GROUP,
    stat::OutboxProbeSlot,
  },
  worker_host::GenericCoreFactory,
  worker_runtime::{WorkerKv, WorkerdRuntime, load_worker_secret_keyring},
};

pub(super) fn spawn_generic_worker_loop<O: ObjStore + Clone + 'static>(
  backend: NodeKvBackend,
  obj: O,
  boot: CoreBootCtx<'_>,
  deploy_rx: Option<DeployRx>,
  commit_wake: Rc<Notify>,
  outbox_probe: OutboxProbeSlot,
) -> Result<ListenerHandle> {
  let owner_node = NodeId::new(u64::from(boot.node_id.max(1)));
  let stop = boot.stop.clone();
  let first = boot.core_idx == 0;
  let plane =
    Rc::new(TenantPlane::new(backend.clone()).map_err(|err| Error::Server(err.to_string()))?);
  let (memory_budget, max_workers, timeout_ms) = worker_limits(boot.cfg)?;
  let factory = GenericCoreFactory::new(plane, obj.clone(), memory_budget, max_workers);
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
  *outbox_probe.borrow_mut() = runtime.outbox_probe();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    runtime
      .run_with_secret_cdc(stop, deploy_rx, Some(commit_wake))
      .await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}
