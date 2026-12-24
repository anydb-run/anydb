//! Compile-time worker engine wiring for per-core daemon loops.

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use std::rc::Rc;

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_pg_engine::EngineCtx;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_obj::ObjStore;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle,
  WorkerReq, WorkerRes,
};
#[cfg(feature = "worker_workerd")]
use anydb_spi_worker::{WorkerEngine, WorkerHost, WorkerResult};
#[cfg(feature = "worker_workerd")]
pub use anydb_worker_workerd::WorkerdEngine;

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::worker_host::ServerWorkerHost;

/// Returns whether the offline mock worker engine was compiled in.
#[cfg(feature = "worker_mock")]
pub const fn mock_enabled() -> bool {
  true
}

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(feature = "worker_workerd")]
pub const fn workerd_enabled() -> bool {
  true
}

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(not(feature = "worker_workerd"))]
pub const fn workerd_enabled() -> bool {
  false
}

/// Constructs a per-core embedded workerd engine bound to `host`.
#[cfg(feature = "worker_workerd")]
pub fn new_workerd_engine<H>(
  host: &H,
  memory_budget: u64,
  max_workers: usize,
) -> WorkerResult<WorkerdEngine<H>>
where
  H: WorkerHost + 'static,
  H::Stream: 'static,
{
  WorkerdEngine::new(host, memory_budget, max_workers)
}

/// Minimal `!Send` worker engine used when `worker_workerd` is disabled.
#[cfg(feature = "worker_mock")]
struct MockEntry {
  tenant_id: u64,
  module: Box<str>,
  version: Box<str>,
  weight_byte: usize,
}

#[cfg(feature = "worker_mock")]
pub struct MockWorkerEngine {
  cached_li: Vec<MockEntry>,
  budget_byte: usize,
  evict_cnt: u64,
  call_cnt: u64,
}

#[cfg(feature = "worker_mock")]
impl Default for MockWorkerEngine {
  fn default() -> Self {
    Self {
      cached_li: Vec::new(),
      budget_byte: 64 * 1024 * 1024,
      evict_cnt: 0,
      call_cnt: 0,
    }
  }
}

#[cfg(feature = "worker_mock")]
impl MockWorkerEngine {
  /// Creates an empty mock engine.
  pub fn new() -> Self {
    Self::default()
  }
}

#[cfg(feature = "worker_mock")]
impl anydb_spi_worker::WorkerEngine for MockWorkerEngine {
  fn preload(
    &mut self,
    bundle: &anydb_spi_worker::WorkerBundle,
  ) -> anydb_spi_worker::WorkerResult<()> {
    let version = bundle
      .path
      .version
      .as_deref()
      .ok_or_else(|| anydb_spi_worker::WorkerErr::Bundle(Box::from("missing bundle version")))?;
    let tenant_id = bundle.path.tenant_id.get();
    if self.cached_li.iter().any(|entry| {
      entry.tenant_id == tenant_id
        && entry.module.as_ref() == bundle.path.module.as_ref()
        && entry.version.as_ref() == version
    }) {
      return Ok(());
    }
    self.cached_li.push(MockEntry {
      tenant_id,
      module: bundle.path.module.clone(),
      version: Box::from(version),
      weight_byte: usize::try_from(bundle.estimated_weight_byte()).unwrap_or(usize::MAX),
    });
    Ok(())
  }

  fn evict(&mut self, tenant_id: anydb_spi_type::TenantId, module: &str) -> usize {
    let before = self.cached_li.len();
    self
      .cached_li
      .retain(|entry| !(entry.tenant_id == tenant_id.get() && entry.module.as_ref() == module));
    let removed = before - self.cached_li.len();
    self.evict_cnt += removed as u64;
    removed
  }

  fn set_mem_budget(&mut self, budget_byte: usize) {
    self.budget_byte = budget_byte;
  }

  fn stats(&self) -> anydb_spi_worker::EngineStats {
    anydb_spi_worker::EngineStats {
      cached_bundle_cnt: self.cached_li.len(),
      cached_byte: self.cached_li.iter().map(|entry| entry.weight_byte).sum(),
      budget_byte: self.budget_byte,
      evict_cnt: self.evict_cnt,
      call_cnt: self.call_cnt,
    }
  }

  async fn call_fetch<H: anydb_spi_worker::WorkerHost>(
    &mut self,
    _bundle: &anydb_spi_worker::WorkerBundle,
    _req: anydb_spi_worker::WorkerReq,
    _host: &H,
  ) -> anydb_spi_worker::WorkerResult<anydb_spi_worker::WorkerRes> {
    self.call_cnt += 1;
    Err(anydb_spi_worker::WorkerErr::Engine(Box::from(
      "worker_mock does not execute bundles",
    )))
  }

  async fn call_scheduled<H: anydb_spi_worker::WorkerHost>(
    &mut self,
    _bundle: &anydb_spi_worker::WorkerBundle,
    _event: &anydb_spi_worker::ScheduledEvent,
    _host: &H,
  ) -> anydb_spi_worker::WorkerResult<()> {
    self.call_cnt += 1;
    Ok(())
  }

  async fn call_trigger_batch<H: anydb_spi_worker::WorkerHost>(
    &mut self,
    _bundle: &anydb_spi_worker::WorkerBundle,
    event_li: &[anydb_spi_worker::TriggerEvent],
    _host: &H,
  ) -> anydb_spi_worker::WorkerResult<Vec<anydb_spi_worker::TriggerOutcome>> {
    self.call_cnt += 1;
    Ok(vec![anydb_spi_worker::TriggerOutcome::Ack; event_li.len()])
  }
}

/// Creates a mock engine when the `worker_mock` feature is enabled.
#[cfg(feature = "worker_mock")]
pub fn new_mock_engine() -> MockWorkerEngine {
  MockWorkerEngine::new()
}

/// Per-core embedded workerd runtime owning its host adapter and engine.
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
pub struct WorkerdCore<
  B: anydb_spi_kv::KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
> {
  engine: WorkerdEngine<ServerWorkerHost<B, O>>,
  _host: Box<ServerWorkerHost<B, O>>,
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>
  WorkerdCore<B, O>
{
  /// Builds one worker core bound to `engine`, `obj`, and its binding specifications.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    obj: O,
    db_binding_li: &[DbBindingSpec],
    bucket_binding_li: &[BucketBindingSpec],
    memory_budget: u64,
    max_workers: usize,
  ) -> anydb_spi_worker::WorkerResult<Self> {
    let host = Box::new(ServerWorkerHost::new(
      engine,
      obj,
      db_binding_li,
      bucket_binding_li,
    )?);
    let engine = WorkerdEngine::new_with_email(host.as_ref(), memory_budget, max_workers)?;
    Ok(Self {
      engine,
      _host: host,
    })
  }

  /// Mutable access to the underlying worker engine.
  pub fn engine_mut(&mut self) -> &mut WorkerdEngine<ServerWorkerHost<B, O>> {
    &mut self.engine
  }

  /// Registers one bundle's SQL and object bindings on the per-core host.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self._host.prepare_bundle(bundle)
  }

  /// Runs one trigger micro-batch against `bundle` using the per-core host.
  pub async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    if let Some(first) = event_li.first() {
      self._host.set_trigger_ctx(
        anydb_spi_tenant::TriggerCtx {
          trace_id: first.trace_id,
          hop_depth: first.hop_depth,
        },
        first.ts.physical_ms,
      );
    }
    self
      .engine
      .call_trigger_batch(bundle, event_li, self._host.as_ref())
      .await
  }

  /// Runs one HTTP fetch invocation against `bundle` using the per-core host.
  pub async fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
  ) -> WorkerResult<WorkerRes> {
    self
      ._host
      .set_trigger_ctx(anydb_spi_tenant::TriggerCtx::new(0), 0);
    self
      .engine
      .call_fetch(bundle, req, self._host.as_ref())
      .await
  }

  /// Runs one scheduled cron tick against `bundle` using the per-core host.
  pub async fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    self._host.set_trigger_ctx(
      anydb_spi_tenant::TriggerCtx::new(0),
      event.scheduled_time_ms,
    );
    self
      .engine
      .call_scheduled(bundle, event, self._host.as_ref())
      .await
  }
}
