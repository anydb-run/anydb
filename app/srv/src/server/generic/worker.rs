//! Generic worker and cron execution loop for non-SQL topologies.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  slice::from_ref,
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_net::Shutdown;
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronResult, CronTarget};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use anydb_spi_worker::{
  BundleLoader, FetchHost, FnPath, ScheduledEvent, SocketHost, SqlHost, SqlMeta, SqlRes, SqlRow,
  SqlStmt, SqlTx, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerEngine, WorkerErr, WorkerHost,
  WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_host::{
  EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter,
};
use anydb_worker_trigger::{
  KvTriggerOutbox, SysErrorSink, TriggerDispatcher, WorkerInvoker, outcome_pad,
};
use hio::{Either, select, try_spawn_local_in};
use hio_exec::sleep;
use ihash::{HashMap, HashMapExt};

use crate::{
  admin::http::{DeployReply, DeployRx},
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP},
  worker::WorkerdEngine,
  worker_deploy::WorkerDeployService,
};

struct NoSqlTx;

fn no_sql<T>() -> WorkerResult<T> {
  Err(WorkerErr::Db(Box::from("sql binding requires role-sql")))
}

impl SqlTx for NoSqlTx {
  async fn query_raw(&mut self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    no_sql()
  }
  async fn query_all(&mut self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }
  async fn exec(&mut self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }
  async fn commit(self) -> WorkerResult<()> {
    no_sql()
  }
  async fn rollback(self) -> WorkerResult<()> {
    no_sql()
  }
}

struct NoSqlHost;

impl SqlHost for NoSqlHost {
  type Tx = NoSqlTx;
  async fn query_raw(&self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    no_sql()
  }
  async fn query_all(&self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }
  async fn exec(&self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }
  async fn batch(&self, _: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    no_sql()
  }
  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    no_sql()
  }
}

type ObjAdapterMap<O> = RefCell<HashMap<(u64, Box<str>), ObjHostAdapter<O>>>;

struct GenericWorkerHost<O: ObjStore + Clone + 'static> {
  obj: O,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  obj_map: ObjAdapterMap<O>,
  active_tenant: Cell<u64>,
}

impl<O: ObjStore + Clone + 'static> GenericWorkerHost<O> {
  fn new(obj: O) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    Ok(Self {
      obj,
      fetch: HioFetchHost::new(egress.clone(), 4)?,
      socket: HioSocketHost::new(egress),
      obj_map: RefCell::new(HashMap::new()),
      active_tenant: Cell::new(0),
    })
  }

  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let tid = bundle.path.tenant_id;
    for spec in &bundle.bucket_binding_li {
      let prefix = format!("tenant/{tid}/{}", spec.prefix.trim_matches('/'));
      let adapter = ObjHostAdapter::scoped(self.obj.clone(), &prefix, spec.read_only)?;
      self
        .obj_map
        .borrow_mut()
        .insert((tid.get(), spec.binding.clone()), adapter);
    }
    self.active_tenant.set(tid.get());
    Ok(())
  }
}

impl<O: ObjStore + Clone + 'static> FetchHost for GenericWorkerHost<O> {
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    self.fetch.fetch(req, timeout, max_res_byte).await
  }
}

impl<O: ObjStore + Clone + 'static> SocketHost for GenericWorkerHost<O> {
  type Stream = HioSocketStream;
  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    self.socket.connect_tcp(host, port, timeout).await
  }
  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    self.socket.connect_tls(host, port, timeout).await
  }
}

impl<O: ObjStore + Clone + 'static> WorkerHost for GenericWorkerHost<O> {
  type Obj<'a> = ObjHostAdapter<O>;
  type Sql<'a> = NoSqlHost;
  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let key = (self.active_tenant.get(), Box::<str>::from(binding));
    self
      .obj_map
      .borrow()
      .get(&key)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))
  }
  fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
    no_sql()
  }
}

struct GenericWorkerdCore<O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<GenericWorkerHost<O>>,
  host: Box<GenericWorkerHost<O>>,
}

struct GenericInvoker<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  core: RefCell<Option<GenericWorkerdCore<O>>>,
  loader: WorkerDeployService<B, O>,
}

impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>
  GenericInvoker<B, O>
{
  async fn resolve_bundle(&self, path: &FnPath) -> CoreResult<WorkerBundle, String> {
    let pinned = if path.version.is_some() {
      path.clone()
    } else {
      let m = self
        .loader
        .load_current(path.tenant_id.get(), &path.module)
        .await?
        .ok_or_else(|| String::from("worker bundle is not deployed"))?;
      let mut next = path.clone();
      next.version = Some(m.etag.into_boxed_str());
      next
    };
    self
      .loader
      .load_bundle(&pinned)
      .await
      .map_err(|err| err.to_string())
  }

  async fn trigger_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
    let bundle = match self.resolve_bundle(path).await {
      Ok(b) => b,
      Err(msg) => {
        return vec![
          TriggerOutcome::Retry {
            code: Box::from("BUNDLE_LOAD_FAILED"),
            msg: msg.into(),
          };
          event_li.len()
        ];
      }
    };
    let Some(mut core) = self.core.borrow_mut().take() else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_BUSY"),
          msg: Box::from("worker core unavailable"),
        };
        event_li.len()
      ];
    };
    let res = match core.host.prepare_bundle(&bundle) {
      Ok(()) => {
        core
          .engine
          .call_trigger_batch(&bundle, event_li, core.host.as_ref())
          .await
      }
      Err(err) => Err(err),
    };
    *self.core.borrow_mut() = Some(core);
    match res {
      Ok(out_li) => outcome_pad(out_li, event_li.len()),
      Err(err) => vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_ERROR"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ],
    }
  }

  async fn scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { target, payload } = &job.action else {
      return Err(CronErr::InvalidExpr(Box::from(
        "db cron action unsupported in worker runtime",
      )));
    };
    let (module_part, version) = match target.rsplit_once('@') {
      Some((m, v)) if !v.is_empty() => (m, Some(v)),
      _ => (target.as_ref(), None),
    };
    let module_name = module_part
      .strip_suffix("/__scheduled")
      .unwrap_or(module_part);
    let path = FnPath::parse_single(job.tenant_id, module_name, version)
      .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
    let bundle = self
      .resolve_bundle(&path)
      .await
      .map_err(|msg| CronErr::Target(msg.into()))?;
    let Some(mut core) = self.core.borrow_mut().take() else {
      return Err(CronErr::Target(Box::from("worker core unavailable")));
    };
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000),
      payload: payload.clone(),
    };
    let res = match core.host.prepare_bundle(&bundle) {
      Ok(()) => {
        core
          .engine
          .call_scheduled(&bundle, &event, core.host.as_ref())
          .await
      }
      Err(err) => Err(err),
    };
    *self.core.borrow_mut() = Some(core);
    res.map_err(|err| CronErr::Target(err.to_string().into()))
  }
}

struct InvokerRef<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  Rc<GenericInvoker<B, O>>,
);

impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerInvoker
  for InvokerRef<B, O>
{
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    self
      .0
      .trigger_batch(path, from_ref(event))
      .await
      .into_iter()
      .next()
      .unwrap_or(TriggerOutcome::Retry {
        code: Box::from("EMPTY_OUTCOME"),
        msg: Box::from("empty trigger outcome"),
      })
  }

  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    self.0.trigger_batch(path, event_li).await
  }
}

struct CronRef<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  Rc<GenericInvoker<B, O>>,
);

impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> CronTarget
  for CronRef<B, O>
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    self.0.scheduled(job, fire_sec).await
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
  mut deploy_rx: Option<DeployRx>,
) -> Result<ListenerHandle> {
  let host =
    Box::new(GenericWorkerHost::new(obj.clone()).map_err(|err| Error::Server(err.to_string()))?);
  let engine = WorkerdEngine::new(host.as_ref(), 64 * 1024 * 1024, 8)
    .map_err(|err| Error::Server(err.to_string()))?;
  let inv = Rc::new(GenericInvoker {
    core: RefCell::new(Some(GenericWorkerdCore { engine, host })),
    loader: WorkerDeployService::new(backend.clone(), obj.clone()),
  });
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    const MIN_IDLE_REFRESH_TICKS: u64 = 5;
    const MAX_IDLE_REFRESH_TICKS: u64 = 50;
    let deploy_svc = WorkerDeployService::new(backend.clone(), obj);
    let outbox = KvTriggerOutbox::new(backend.clone());
    let dispatcher = TriggerDispatcher::new(
      outbox.clone(),
      InvokerRef(Rc::clone(&inv)),
      SysErrorSink::new(backend.clone()),
    );
    let cron = enable_cron.then(|| {
      ShardCronSched::new(
        backend.epoch().get(),
        NodeId::new(u64::from(node_id.max(1))),
        KvCronStore::new(backend.clone()),
        CronRef(Rc::clone(&inv)),
        SysErrorSink::new(backend.clone()),
      )
    });
    let tick = Duration::from_millis(200);
    let mut idle_ticks: u64 = 0;
    let mut next_refresh_ticks: u64 = MIN_IDLE_REFRESH_TICKS;
    loop {
      if stop.hit() {
        break;
      }
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0);
      if let Some(sched) = &cron {
        sched.set_owner_epoch(backend.epoch().get());
        if let Err(err) = sched.tick(now_sec, 16).await {
          log::debug!("anydbd: generic worker cron tick failed: {err}");
        }
      }
      let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
      match dispatcher.dispatch_once(now_ms, 16).await {
        Ok(stats) if stats.polled > 0 => {
          idle_ticks = 0;
          next_refresh_ticks = MIN_IDLE_REFRESH_TICKS;
        }
        Ok(_) => {
          idle_ticks = idle_ticks.saturating_add(1);
          if idle_ticks >= next_refresh_ticks {
            outbox.refresh_tenants();
            idle_ticks = 0;
            next_refresh_ticks = (next_refresh_ticks.saturating_mul(2)).min(MAX_IDLE_REFRESH_TICKS);
          }
        }
        Err(err) => {
          log::debug!("anydbd: generic worker trigger dispatch failed: {err}");
        }
      }
      match deploy_rx.as_mut() {
        Some(rx) => match select(stop.wait(), select(rx.recv(), sleep(tick))).await {
          Either::Left(()) => break,
          Either::Right(Either::Left(Ok(req))) => {
            let reply = match deploy_svc.deploy_json(&req.body, req.now_sec).await {
              Ok(m) => DeployReply::Ok(m.etag),
              Err(msg) => DeployReply::Err(msg),
            };
            let _ = req.reply.try_send(reply);
          }
          Either::Right(Either::Left(Err(_))) => deploy_rx = None,
          Either::Right(Either::Right(())) => {}
        },
        None => {
          if matches!(select(stop.wait(), sleep(tick)).await, Either::Left(())) {
            break;
          }
        }
      }
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}
