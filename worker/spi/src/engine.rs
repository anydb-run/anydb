//! Per-core `!Send` pluggable worker engine, bundle, and unified host traits.

use std::{future::Future, time::Duration};

use crate::{
  error::{WorkerErr, WorkerResult},
  email::{
    EmailBindingSpec, EmailBlobRef, InboundEmailAction, InboundEmailEvent, OutboundEmailReq,
    OutboundEmailRes,
  },
  event::{TriggerEvent, TriggerOutcome},
  host::{SocketStream, SqlTx},
  http::{WorkerQuota, WorkerReq, WorkerRes},
  obj::{BucketBindingSpec, ObjGetOpt, ObjGetRes, ObjInfo, ObjListOpt, ObjListRes, ObjPutOpt},
  path::FnPath,
  sql::{DbBindingSpec, SqlMeta, SqlRes, SqlRow, SqlStmt},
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

/// SQL operation kind forwarded from D1-style `env.<BINDING>` calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlCallKind {
  /// Positional rows without column metadata (`.raw()`).
  Raw,
  /// Full rows, column names, and metadata (`.all()`).
  All,
  /// Metadata-only execution (`.run()`).
  Run,
  /// Raw SQL execution (`.exec()`).
  Exec,
  /// Atomic batch of statements (`.batch()`).
  Batch,
}

/// Object-storage operation forwarded from R2-style `env.<BUCKET>` calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjCall {
  /// Metadata lookup without body (`head`).
  Head {
    /// Relative key inside the bucket scope.
    key: Box<str>,
  },
  /// Object read with optional range and `onlyIf` (`get`).
  Get {
    /// Relative key inside the bucket scope.
    key: Box<str>,
    /// Range and ETag preconditions.
    opt: ObjGetOpt,
  },
  /// Object write with `Overwrite` or `IfAbsent` (`put`).
  Put {
    /// Relative key inside the bucket scope.
    key: Box<str>,
    /// Raw payload bytes.
    data: Vec<u8>,
    /// Put options.
    opt: ObjPutOpt,
  },
  /// Batch deletion returning removed count (`delete`).
  Delete {
    /// Relative keys to remove.
    key_li: Vec<Box<str>>,
  },
  /// Paginated prefix listing with delimiter folding (`list`).
  List {
    /// List options.
    opt: ObjListOpt,
  },
}

/// Result envelope returned by [`WorkerHost::obj`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjCallRes {
  /// Response to `head`.
  Head(Option<ObjInfo>),
  /// Response to `get`.
  Get(ObjGetRes),
  /// Response to `put`.
  Put(Option<ObjInfo>),
  /// Response to `delete`.
  Deleted(usize),
  /// Response to `list`.
  List(ObjListRes),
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

/// Unified per-core `!Send` host capability bridge injected into each engine call.
pub trait WorkerHost {
  /// Concrete TCP/TLS stream returned by socket dial operations.
  type Stream: SocketStream;

  /// Concrete interactive transaction handle returned by [`WorkerHost::sql_begin`].
  type Tx: SqlTx;

  /// Executes an outbound HTTP `fetch()` request.
  fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> impl Future<Output = WorkerResult<WorkerRes>>;

  /// Opens a plain TCP connection (`cloudflare:sockets::connect`).
  fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Self::Stream>>;

  /// Opens a direct TLS-over-TCP connection (`cloudflare:sockets::connect`).
  fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Self::Stream>>;

  /// Executes one or more D1-style in-process SQL statements against `binding`.
  fn sql(
    &self,
    binding: &str,
    kind: SqlCallKind,
    stmt_li: &[SqlStmt],
  ) -> impl Future<Output = WorkerResult<Vec<SqlRes>>>;

  /// Begins an interactive SQL transaction bound to `binding`.
  fn sql_begin(&self, binding: &str) -> impl Future<Output = WorkerResult<Self::Tx>>;

  /// Executes one R2-style in-process object storage operation against `binding`.
  fn obj(&self, binding: &str, call: ObjCall) -> impl Future<Output = WorkerResult<ObjCallRes>>;

  /// Sends one outbound email through an in-process email binding.
  fn send_email(
    &self,
    _binding: &str,
    _req: OutboundEmailReq,
    _ctx: crate::TriggerCtx,
  ) -> impl Future<Output = WorkerResult<OutboundEmailRes>> {
    async move { Err(WorkerErr::EmailDenied(Box::from("send_email disabled"))) }
  }

  /// Reads one bounded raw email chunk from `obj/`.
  fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    _offset: u64,
    _len: usize,
  ) -> impl Future<Output = WorkerResult<Vec<u8>>> {
    async move { Err(WorkerErr::EmailDenied(Box::from("read_email_raw disabled"))) }
  }
}

/// Pluggable per-core `!Send` worker runtime engine contract.
pub trait WorkerEngine {
  /// Compiles and warms `bundle` inside the engine cache.
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()>;

  /// Evicts all cached versions matching `(tenant_id, module)`, returning removed count.
  fn evict(&mut self, tenant_id: u64, module: &str) -> usize;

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
  fn call_email<H: WorkerHost>(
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

/// Zero-allocation socket stub rejecting all outbound socket operations.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopSocketStream;

impl SocketStream for NoopSocketStream {
  async fn read(&mut self, _max_len: usize, _timeout: Duration) -> WorkerResult<Vec<u8>> {
    Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
  }

  async fn write_all(&mut self, _buf: &[u8], _timeout: Duration) -> WorkerResult<()> {
    Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
  }

  async fn shutdown_write(&mut self) -> WorkerResult<()> {
    Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
  }

  async fn upgrade_tls(self, _server_name: &str, _timeout: Duration) -> WorkerResult<Self> {
    Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
  }
}

/// Zero-allocation SQL transaction stub rejecting all database calls.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopSqlTx;

impl SqlTx for NoopSqlTx {
  async fn query_raw(&mut self, _stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn query_all(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn exec(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn commit(self) -> WorkerResult<()> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn rollback(self) -> WorkerResult<()> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }
}

/// Default host stub denying all external and storage capabilities for isolated tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWorkerHost;

impl WorkerHost for NoopWorkerHost {
  type Stream = NoopSocketStream;
  type Tx = NoopSqlTx;

  async fn fetch(
    &self,
    _req: WorkerReq,
    _timeout: Duration,
    _max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::EgressDenied(Box::from("fetch disabled")))
  }

  async fn connect_tcp(
    &self,
    _host: &str,
    _port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("connect disabled")))
  }

  async fn connect_tls(
    &self,
    _host: &str,
    _port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("connect disabled")))
  }

  async fn sql(
    &self,
    _binding: &str,
    _kind: SqlCallKind,
    _stmt_li: &[SqlStmt],
  ) -> WorkerResult<Vec<SqlRes>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn sql_begin(&self, _binding: &str) -> WorkerResult<Self::Tx> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn obj(&self, _binding: &str, _call: ObjCall) -> WorkerResult<ObjCallRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }
}
