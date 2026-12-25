//! Generic worker and cron execution loop for non-SQL topologies.

use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use anydb_spi_worker::{
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerEngine, WorkerReq, WorkerRes,
  WorkerResult,
};
use hio::try_spawn_local_in;

use crate::{
  admin::http::DeployRx,
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP},
  worker::WorkerdEngine,
  worker_host::{GenericWorkerHost, HostOpGate},
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime},
};

struct GenericWorkerdCore<O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<GenericWorkerHost<O>>,
  host: Box<GenericWorkerHost<O>>,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreRunner for GenericWorkerdCore<O> {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self.host.prepare_bundle(bundle)
  }

  async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self
      .engine
      .call_trigger_batch(bundle, event_li, self.host.as_ref())
      .await
  }

  async fn call_fetch(&mut self, bundle: &WorkerBundle, req: WorkerReq) -> WorkerResult<WorkerRes> {
    self
      .engine
      .call_fetch(bundle, req, self.host.as_ref())
      .await
  }

  async fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    self
      .engine
      .call_scheduled(bundle, event, self.host.as_ref())
      .await
  }
}

struct GenericCoreFactory<O: ObjStore + Clone + 'static> {
  obj: O,
  memory_budget: u64,
  max_workers: usize,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreFactory for GenericCoreFactory<O> {
  type Core = GenericWorkerdCore<O>;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    let host = Box::new(GenericWorkerHost::new(self.obj.clone(), Rc::clone(&gate))?);
    let engine = WorkerdEngine::new(host.as_ref(), self.memory_budget, self.max_workers)?;
    Ok((GenericWorkerdCore { engine, host }, gate))
  }
}

pub(super) fn spawn_generic_worker_loop<
  B: anydb_spi_kv::KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  enable_cron: bool,
  node_id: u32,
  stop: Shutdown,
  deploy_rx: Option<DeployRx>,
) -> Result<ListenerHandle> {
  let owner_node = NodeId::new(u64::from(node_id.max(1)));
  let factory = GenericCoreFactory {
    obj: obj.clone(),
    memory_budget: 64 * 1024 * 1024,
    max_workers: 8,
  };
  let runtime = WorkerdRuntime::from_factory(
    backend,
    owner_node,
    Some(obj),
    Some(factory),
    enable_cron,
    true,
  )
  .map_err(|err| Error::Server(err.to_string()))?;
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    runtime.run_with_wake(stop, deploy_rx, None).await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}
