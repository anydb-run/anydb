//! Pure SPI `WorkerEngine` / `WorkerHost` implementation for the offline ops_cert demo.

#[cfg(not(feature = "worker_workerd"))]
use core::marker::PhantomData;
use std::{cell::RefCell, future::Future, rc::Rc, time::Duration};

use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EngineStats, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt,
  ScheduledEvent, SocketHost, SocketStream, SqlHost, SqlMeta, SqlRes, SqlStmt, SqlTx, TriggerEvent,
  TriggerOutcome, WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq, WorkerRes,
  WorkerResult,
};
#[cfg(feature = "worker_workerd")]
use anydb_worker_workerd::WorkerdEngine;

use crate::{
  mock_ext::MockExtBridge,
  worker_dispatch::{alert_notify, cert_dispatch},
  worker_logic::cert_scan,
};

const ALERT_MODULE: &str = "ops/alert/notify";
const DISPATCH_MODULE: &str = "ops/cert/dispatch";
const SCAN_MODULE: &str = "ops/cert/scan";

/// Offline socket stream recording mock TCP pushes through [`MockExtBridge`].
pub struct DemoSocketStream<O> {
  bridge: Rc<MockExtBridge<O>>,
  host: String,
  port: u16,
  tls: bool,
  reply_li: Vec<Vec<u8>>,
}

impl<O: ObjStore + Clone + 'static> SocketStream for DemoSocketStream<O> {
  async fn read(&mut self, _max_len: usize, _timeout: Duration) -> WorkerResult<Vec<u8>> {
    Ok(self.reply_li.pop().unwrap_or_default())
  }

  async fn write_all(&mut self, buf: &[u8], _timeout: Duration) -> WorkerResult<()> {
    let reply = self
      .bridge
      .connect_sync(&self.host, self.port, self.tls, buf)?;
    self.reply_li.push(reply);
    Ok(())
  }

  async fn shutdown_write(&mut self) -> WorkerResult<()> {
    Ok(())
  }

  async fn upgrade_tls(self, _server_name: &str, _timeout: Duration) -> WorkerResult<Self> {
    Ok(Self { tls: true, ..self })
  }
}

/// Offline SQL transaction handle delegating directly to [`MockExtBridge`].
pub struct DemoSqlTx<O> {
  bridge: Rc<MockExtBridge<O>>,
}

impl<O: ObjStore + Clone + 'static> SqlTx for DemoSqlTx<O> {
  async fn query_all(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    self.bridge.exec_sql(stmt)
  }

  async fn exec(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(self.bridge.exec_sql(stmt)?.meta)
  }

  async fn commit(self) -> WorkerResult<()> {
    Ok(())
  }

  async fn rollback(self) -> WorkerResult<()> {
    Ok(())
  }
}

/// `!Send` host adapter bridging mock outbound calls to the SPI [`WorkerHost`] contract.
pub struct DemoHost<O> {
  bridge: Rc<MockExtBridge<O>>,
}

impl<O> DemoHost<O> {
  /// Wraps an offline mock bridge.
  pub fn new(bridge: Rc<MockExtBridge<O>>) -> Self {
    Self { bridge }
  }
}

/// Owned R2-style object binding handle for [`DemoHost`].
pub struct DemoObjBinding<O> {
  bridge: Rc<MockExtBridge<O>>,
}

impl<O: ObjStore + Clone + 'static> ObjHost for DemoObjBinding<O> {
  async fn head(&self, key: &str) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    self.bridge.obj_head_sync(key)
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    self.bridge.obj_get_sync(key, opt)
  }

  async fn put(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutOpt,
  ) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    self.bridge.obj_put_sync(key, data, opt)
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    self.bridge.obj_delete_sync(key_li)
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    self.bridge.obj_list_sync(opt)
  }
}

/// Owned D1-style SQL binding handle for [`DemoHost`].
pub struct DemoSqlBinding<O> {
  bridge: Rc<MockExtBridge<O>>,
}

impl<O: ObjStore + Clone + 'static> SqlHost for DemoSqlBinding<O> {
  type Tx = DemoSqlTx<O>;

  async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    self.bridge.exec_sql(stmt)
  }

  async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(self.bridge.exec_sql(stmt)?.meta)
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    let mut out = Vec::with_capacity(stmt_li.len());
    for stmt in stmt_li {
      out.push(self.bridge.exec_sql(stmt)?);
    }
    Ok(out)
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    Ok(DemoSqlTx {
      bridge: Rc::clone(&self.bridge),
    })
  }
}

impl<O: ObjStore + Clone + 'static> FetchHost for DemoHost<O> {
  async fn fetch(
    &self,
    req: WorkerReq,
    _timeout: Duration,
    _max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    self.bridge.fetch_sync(req)
  }
}

impl<O: ObjStore + Clone + 'static> SocketHost for DemoHost<O> {
  type Stream = DemoSocketStream<O>;

  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Ok(DemoSocketStream {
      bridge: Rc::clone(&self.bridge),
      host: host.to_owned(),
      port,
      tls: false,
      reply_li: Vec::new(),
    })
  }

  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Ok(DemoSocketStream {
      bridge: Rc::clone(&self.bridge),
      host: host.to_owned(),
      port,
      tls: true,
      reply_li: Vec::new(),
    })
  }
}

impl<O: ObjStore + Clone + 'static> WorkerHost for DemoHost<O> {
  type Obj<'a> = DemoObjBinding<O>;
  type Sql<'a> = DemoSqlBinding<O>;

  fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
    Ok(DemoObjBinding {
      bridge: Rc::clone(&self.bridge),
    })
  }

  fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
    Ok(DemoSqlBinding {
      bridge: Rc::clone(&self.bridge),
    })
  }
}

/// Minimal cache-aware `!Send` engine for the offline demo bundles.
pub struct DemoEngine {
  cached_li: Vec<(u64, Box<str>)>,
  budget_byte: usize,
  evict_cnt: u64,
  call_cnt: u64,
}

impl Default for DemoEngine {
  fn default() -> Self {
    Self {
      cached_li: Vec::new(),
      budget_byte: 64 * 1024 * 1024,
      evict_cnt: 0,
      call_cnt: 0,
    }
  }
}

impl DemoEngine {
  /// Creates an empty demo engine.
  pub fn new() -> Self {
    Self::default()
  }
}

impl WorkerEngine for DemoEngine {
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let key = (bundle.path.tenant_id.get(), bundle.path.module.clone());
    if !self.cached_li.contains(&key) {
      self.cached_li.push(key);
    }
    Ok(())
  }

  fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize {
    let before = self.cached_li.len();
    self
      .cached_li
      .retain(|(tid, name)| !(*tid == tenant_id.get() && name.as_ref() == module));
    let removed = before - self.cached_li.len();
    self.evict_cnt += removed as u64;
    removed
  }

  fn set_mem_budget(&mut self, budget_byte: usize) {
    self.budget_byte = budget_byte;
  }

  fn stats(&self) -> EngineStats {
    let cached_byte = self.cached_li.len().saturating_mul(1024);
    EngineStats {
      cached_bundle_cnt: self.cached_li.len(),
      cached_byte,
      budget_byte: self.budget_byte,
      evict_cnt: self.evict_cnt,
      call_cnt: self.call_cnt,
    }
  }

  fn call_fetch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _req: WorkerReq,
    _host: &H,
  ) -> impl Future<Output = WorkerResult<WorkerRes>> {
    self.call_cnt += 1;
    async move {
      Err(WorkerErr::Engine(Box::from(
        "demo worker has no fetch handler",
      )))
    }
  }

  fn call_scheduled<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
    host: &H,
  ) -> impl Future<Output = WorkerResult<()>> {
    self.call_cnt += 1;
    let is_scan = bundle.path.module.as_ref() == SCAN_MODULE;
    async move {
      if !is_scan {
        return Err(WorkerErr::Engine(Box::from(
          "demo worker has no scheduled handler",
        )));
      }
      cert_scan(host, event).await
    }
  }

  fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    host: &H,
  ) -> impl Future<Output = WorkerResult<Vec<TriggerOutcome>>> {
    self.call_cnt += 1;
    let module = bundle.path.module.clone();
    let cnt = event_li.len();
    let event_ref_li: Vec<&TriggerEvent> = event_li.iter().collect();
    async move {
      let mut out = Vec::with_capacity(cnt);
      for event in event_ref_li {
        let outcome = if module.as_ref() == DISPATCH_MODULE {
          cert_dispatch(host, event).await
        } else if module.as_ref() == ALERT_MODULE {
          alert_notify(host, event).await
        } else {
          return Err(WorkerErr::Engine(Box::from(
            "demo worker has no trigger handler",
          )));
        };
        match outcome {
          Ok(v) => out.push(v),
          Err(err) => out.push(TriggerOutcome::Retry {
            code: Box::from("WORKER_ERR"),
            msg: err.to_string().into_boxed_str(),
          }),
        }
      }
      Ok(out)
    }
  }
}

/// Engine selected at compile time: offline demo logic or embedded workerd.
pub enum PinnedEngine<O: ObjStore + Clone + 'static> {
  /// Pure Rust offline demo engine.
  #[cfg(not(feature = "worker_workerd"))]
  Demo(DemoEngine, PhantomData<fn() -> O>),
  /// Real embedded workerd engine driven by hio.
  #[cfg(feature = "worker_workerd")]
  Workerd(WorkerdEngine<DemoHost<O>>),
}

impl<O: ObjStore + Clone + 'static> PinnedEngine<O> {
  /// Builds the compile-time selected engine around `host`.
  pub fn new(host: &DemoHost<O>) -> WorkerResult<Self> {
    #[cfg(feature = "worker_workerd")]
    {
      Ok(Self::Workerd(WorkerdEngine::new(
        host,
        64 * 1024 * 1024,
        8,
      )?))
    }
    #[cfg(not(feature = "worker_workerd"))]
    {
      let _ = host;
      Ok(Self::Demo(DemoEngine::new(), PhantomData))
    }
  }
}

impl<O: ObjStore + Clone + 'static> WorkerEngine for PinnedEngine<O> {
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.preload(bundle),
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.preload(bundle),
    }
  }

  fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.evict(tenant_id, module),
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.evict(tenant_id, module),
    }
  }

  fn set_mem_budget(&mut self, budget_byte: usize) {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.set_mem_budget(budget_byte),
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.set_mem_budget(budget_byte),
    }
  }

  fn stats(&self) -> EngineStats {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.stats(),
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.stats(),
    }
  }

  async fn call_fetch<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
    host: &H,
  ) -> WorkerResult<WorkerRes> {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.call_fetch(bundle, req, host).await,
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.call_fetch(bundle, req, host).await,
    }
  }

  async fn call_scheduled<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
    host: &H,
  ) -> WorkerResult<()> {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.call_scheduled(bundle, event, host).await,
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.call_scheduled(bundle, event, host).await,
    }
  }

  async fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    host: &H,
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    match self {
      #[cfg(not(feature = "worker_workerd"))]
      Self::Demo(engine, _) => engine.call_trigger_batch(bundle, event_li, host).await,
      #[cfg(feature = "worker_workerd")]
      Self::Workerd(engine) => engine.call_trigger_batch(bundle, event_li, host).await,
    }
  }
}

/// Shared engine handle used by cron and trigger adapters on one core.
pub type SharedDemoEngine<O> = Rc<RefCell<Option<PinnedEngine<O>>>>;
