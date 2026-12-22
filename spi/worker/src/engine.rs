//! Per-core `!Send` pluggable worker engine, bundle, and composed host traits.

use std::future::Future;

use anydb_spi_tenant::TenantId;

use crate::{
  email::{EmailBindingSpec, InboundEmailAction, InboundEmailEvent},
  error::{WorkerErr, WorkerResult},
  event::{TriggerEvent, TriggerOutcome},
  host::{EmailBinding, FetchHost, ObjHost, SocketHost, SqlHost},
  http::{WorkerQuota, WorkerReq, WorkerRes},
  obj::BucketBindingSpec,
  path::FnPath,
  sql::DbBindingSpec,
};

/// Plain string environment variable entry injected into `env.<KEY>`.
pub type EnvVarPair = (Box<str>, Box<str>);

/// Explicit media kind for one module chunk inside a [`WorkerBundle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerChunkKind {
  /// ES module JavaScript source.
  Esm,
  /// Compiled WebAssembly binary module.
  Wasm,
  /// Raw UTF-8 text asset imported as a module.
  Text,
  /// Raw binary asset imported as a module.
  Data,
  /// JSON data module.
  Json,
}

/// One typed payload chunk belonging to an immutable worker bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerChunk {
  /// Relative path inside the bundle root (e.g. `index.js` or `chunks/a.js`).
  pub path: Box<str>,
  /// Explicit chunk media kind (zero heuristic guessing).
  pub kind: WorkerChunkKind,
  /// Raw chunk payload bytes.
  pub data: Vec<u8>,
}

/// Self-contained immutable worker bundle handed to a [`WorkerEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerBundle {
  /// Canonical path carrying an immutable `version` pin for cache keying.
  pub path: FnPath,
  /// Cloudflare compatibility date (e.g. `2026-01-01`).
  pub compat_date: Box<str>,
  /// Enabled compatibility flags (e.g. `nodejs_compat`).
  pub compat_flag_li: Vec<Box<str>>,
  /// Entry module path relative to bundle root.
  pub entry: Box<str>,
  /// Typed payload chunks contained in this bundle.
  pub chunk_li: Vec<WorkerChunk>,
  /// In-process D1-style SQL bindings injected into `env.<BINDING>`.
  pub db_binding_li: Vec<DbBindingSpec>,
  /// In-process R2-style object storage bindings injected into `env.<BUCKET>`.
  pub bucket_binding_li: Vec<BucketBindingSpec>,
  /// In-process email bindings injected into `env.<BINDING>`.
  pub email_binding_li: Vec<EmailBindingSpec>,
  /// Plain string environment variables injected into `env.<NAME>`.
  pub env_var_li: Vec<EnvVarPair>,
  /// Per-invocation resource limits.
  pub quota: WorkerQuota,
}

impl WorkerBundle {
  /// Estimates the byte weight charged to an adaptive module cache.
  pub fn estimated_weight_byte(&self) -> u32 {
    let total: usize = self.chunk_li.iter().map(|chunk| chunk.data.len()).sum();
    let weighted = total.saturating_mul(2).max(1024);
    u32::try_from(weighted).unwrap_or(u32::MAX)
  }
}

/// Cron trigger descriptor passed to [`WorkerEngine::call_scheduled`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledEvent {
  /// Cron expression that triggered this execution.
  pub cron: Box<str>,
  /// Scheduled Unix timestamp in milliseconds.
  pub scheduled_time_ms: u64,
  /// Optional opaque payload bytes.
  pub payload: Vec<u8>,
}

/// Runtime cache and invocation statistics exposed by [`WorkerEngine::stats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EngineStats {
  /// Number of cached bundle entries currently warm in this engine.
  pub cached_bundle_cnt: usize,
  /// Total estimated bytes occupied by cached bundles.
  pub cached_byte: usize,
  /// Active adaptive memory budget in bytes.
  pub budget_byte: usize,
  /// Cumulative bundle evictions performed.
  pub evict_cnt: u64,
  /// Cumulative invocations processed.
  pub call_cnt: u64,
}

/// Unified per-core `!Send` host capability bridge composed from fine-grained traits.
pub trait WorkerHost: FetchHost + SocketHost {
  /// Concrete R2-style object binding handle resolved for one bucket binding name.
  type Obj<'a>: ObjHost
  where
    Self: 'a;

  /// Concrete D1-style SQL binding handle resolved for one database binding name.
  type Sql<'a>: SqlHost
  where
    Self: 'a;

  /// Resolves an object-storage binding handle for `binding`.
  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>>;

  /// Resolves a SQL database binding handle for `binding`.
  fn sql_binding(&self, binding: &str) -> WorkerResult<Self::Sql<'_>>;
}

/// Pluggable per-core `!Send` worker runtime engine contract.
pub trait WorkerEngine {
  /// Compiles and warms `bundle` inside the engine cache.
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()>;

  /// Evicts all cached versions matching `(tenant_id, module)`, returning removed count.
  fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize;

  /// Updates the adaptive memory budget ceiling in bytes.
  fn set_mem_budget(&mut self, budget_byte: usize);

  /// Returns current cache and invocation metrics.
  fn stats(&self) -> EngineStats;

  /// Invokes the worker's `fetch` handler for an HTTP request.
  fn call_fetch<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
    host: &H,
  ) -> impl Future<Output = WorkerResult<WorkerRes>>;

  /// Invokes the worker's `scheduled` handler for a cron tick.
  fn call_scheduled<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
    host: &H,
  ) -> impl Future<Output = WorkerResult<()>>;

  /// Invokes a micro-batch of trigger events sharing the same target `bundle`.
  fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    host: &H,
  ) -> impl Future<Output = WorkerResult<Vec<TriggerOutcome>>>;

  /// Invokes the worker's `email` handler for one inbound message.
  fn call_email<H: WorkerHost + EmailBinding>(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &InboundEmailEvent,
    _host: &H,
  ) -> impl Future<Output = WorkerResult<InboundEmailAction>> {
    async move { Err(WorkerErr::Engine(Box::from("call_email disabled"))) }
  }
}

/// Loads immutable worker bundles from object storage or local registries.
pub trait BundleLoader {
  /// Fetches the bundle addressed by `path`.
  fn load_bundle(&self, path: &FnPath) -> impl Future<Output = WorkerResult<WorkerBundle>>;
}
