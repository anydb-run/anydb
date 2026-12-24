//! Deny-all worker stubs: outbound sockets, SQL transactions, object storage,
//! email bindings, and every host capability are rejected so isolated tests can
//! wire the worker host without IO.

#![forbid(unsafe_code)]

pub mod conformance;

use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, EngineStats, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt,
  ObjListRes, ObjPutOpt, OutboundEmailReq, OutboundEmailRes, ScheduledEvent, SocketHost,
  SocketStream, SqlHost, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
};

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

/// Zero-allocation object binding stub rejecting all R2-style operations.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObjHost;

impl ObjHost for NoopObjHost {
  async fn head(&self, _key: &str) -> WorkerResult<Option<ObjMeta>> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }

  async fn get(&self, _key: &str, _opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }

  async fn put(
    &self,
    _key: &str,
    _data: &[u8],
    _opt: ObjPutOpt,
  ) -> WorkerResult<Option<ObjMeta>> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }

  async fn delete_batch(&self, _key_li: &[&str]) -> WorkerResult<usize> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }

  async fn list(&self, _opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }
}

/// Zero-allocation SQL binding stub rejecting all D1-style operations.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopSqlHost;

impl SqlHost for NoopSqlHost {
  type Tx = NoopSqlTx;

  async fn query_raw(&self, _stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn batch(&self, _stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }
}

/// Zero-allocation email binding stub rejecting all email operations.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopEmailBinding;

impl EmailBinding for NoopEmailBinding {
  async fn send_email(
    &self,
    _binding: &str,
    _req: OutboundEmailReq,
    _ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    Err(WorkerErr::EmailDenied(Box::from("send_email disabled")))
  }

  async fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    _offset: u64,
    _len: usize,
  ) -> WorkerResult<Vec<u8>> {
    Err(WorkerErr::EmailDenied(Box::from("read_email_raw disabled")))
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    Err(WorkerErr::EmailDenied(Box::from("create_account disabled")))
  }
}

/// Default host stub denying all external and storage capabilities for isolated tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWorkerHost;

impl FetchHost for NoopWorkerHost {
  async fn fetch(
    &self,
    _req: WorkerReq,
    _timeout: Duration,
    _max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::EgressDenied(Box::from("fetch disabled")))
  }
}

impl SocketHost for NoopWorkerHost {
  type Stream = NoopSocketStream;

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
}

impl WorkerHost for NoopWorkerHost {
  type Obj<'a> = NoopObjHost;
  type Sql<'a> = NoopSqlHost;

  fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
    Ok(NoopObjHost)
  }

  fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
    Ok(NoopSqlHost)
  }
}

impl EmailBinding for NoopWorkerHost {
  async fn send_email(
    &self,
    _binding: &str,
    _req: OutboundEmailReq,
    _ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    Err(WorkerErr::EmailDenied(Box::from("send_email disabled")))
  }

  async fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    _offset: u64,
    _len: usize,
  ) -> WorkerResult<Vec<u8>> {
    Err(WorkerErr::EmailDenied(Box::from("read_email_raw disabled")))
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    Err(WorkerErr::EmailDenied(Box::from("create_account disabled")))
  }
}

struct MockEntry {
  tenant_id: u64,
  module: Box<str>,
  version: Box<str>,
  weight_byte: usize,
}

/// Minimal `!Send` mock [`WorkerEngine`] for isolated tests (`IF197`).
pub struct MockWorkerEngine {
  cached_li: Vec<MockEntry>,
  budget_byte: usize,
  evict_cnt: u64,
  call_cnt: u64,
}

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

impl MockWorkerEngine {
  /// Creates an empty mock engine.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }
}

impl WorkerEngine for MockWorkerEngine {
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let version = bundle
      .path
      .version
      .as_deref()
      .ok_or_else(|| WorkerErr::Bundle(Box::from("missing bundle version")))?;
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

  fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize {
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

  fn stats(&self) -> EngineStats {
    EngineStats {
      cached_bundle_cnt: self.cached_li.len(),
      cached_byte: self.cached_li.iter().map(|entry| entry.weight_byte).sum(),
      budget_byte: self.budget_byte,
      evict_cnt: self.evict_cnt,
      call_cnt: self.call_cnt,
    }
  }

  async fn call_fetch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _req: WorkerReq,
    _host: &H,
  ) -> WorkerResult<WorkerRes> {
    self.call_cnt += 1;
    Err(WorkerErr::Engine(Box::from(
      "mock worker engine does not execute bundles",
    )))
  }

  async fn call_scheduled<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
    _host: &H,
  ) -> WorkerResult<()> {
    self.call_cnt += 1;
    Ok(())
  }

  async fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    _host: &H,
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self.call_cnt += 1;
    Ok(vec![TriggerOutcome::Ack; event_li.len()])
  }
}
