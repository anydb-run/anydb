use std::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_worker::NoopWorkerHost;
use anydb_spi_worker::{
  BucketBindingSpec, BundleLoader, DbBindingSpec, EngineId, EngineStats, FnPath, HeaderItem,
  ObjCall, ObjGetOpt, ObjListOpt, ObjOnlyIf, ObjPutMode, ObjPutOpt, ObjRange, ScheduledEvent,
  SocketStream, SqlCallKind, SqlStmt, SqlTx, SqlVal, TenantId, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerErr, WorkerHost, WorkerMethod,
  WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use hlc_clock::HlcTs;

#[test]
fn worker_err_size_and_fn_path_parsing() {
  assert!(size_of::<WorkerErr>() <= 96);

  let single = FnPath::parse_single(7, "/ops/cert/", Some("etag-1")).unwrap();
  assert_eq!(single.tenant_id, 7);
  assert_eq!(&*single.module, "ops/cert");
  assert_eq!(&*single.sub_path, "/");
  assert_eq!(single.obj_key(), "worker/7/ops/cert/@etag-1");

  let root = FnPath::parse_bundle(7, "ops/cert", "/ops/cert", None).unwrap();
  assert_eq!(&*root.sub_path, "/");
  assert_eq!(root.obj_key(), "worker/7/ops/cert");

  let sub = FnPath::parse_bundle(7, "/ops/cert/", "/ops/cert/dispatch", None).unwrap();
  assert_eq!(&*sub.module, "ops/cert");
  assert_eq!(&*sub.sub_path, "/dispatch");

  assert!(FnPath::parse_bundle(7, "ops/cert", "/ops/cert2/x", None).is_err());
  assert!(FnPath::parse_single(7, "../escape", None).is_err());
  assert!(FnPath::parse_single(7, "   ", None).is_err());
}

#[test]
fn request_quota_and_sql_binding_types() {
  let quota = WorkerQuota::default();
  assert!(quota.max_res_byte > 0);
  assert!(quota.max_redirect > 0);

  let req = WorkerReq {
    method: WorkerMethod::Post,
    url: Box::from("https://example.com/hook"),
    header_li: vec![HeaderItem::new("content-type", "application/json")],
    body: b"{}".to_vec(),
  };
  assert_eq!(req.method.as_str(), "POST");

  let spec = DbBindingSpec {
    binding: Box::from("OPS"),
    tenant_id: 1,
    db_name: Box::from("ops"),
    read_only: false,
  };
  let stmt = SqlStmt::new("SELECT * FROM cert.job WHERE domain_id = $1")
    .with_param_li(vec![SqlVal::I64(42)]);
  assert_eq!(&*spec.binding, "OPS");
  assert_eq!(stmt.param_li.len(), 1);

  let bucket = BucketBindingSpec {
    binding: Box::from("CERTS"),
    tenant_id: 7,
    prefix: Box::from("certs/prod"),
    read_only: false,
  };
  let get_opt = ObjGetOpt {
    range: Some(ObjRange {
      offset: 4,
      length: 12,
    }),
    only_if: Some(ObjOnlyIf {
      etag_matches: Some(99),
      etag_does_not_match: None,
    }),
  };
  let put_opt = ObjPutOpt {
    mode: ObjPutMode::IfAbsent,
    content_type: Some(Box::from("application/pem-certificate-chain")),
    custom_meta: vec![(Box::from("env"), Box::from("prod"))],
  };
  let list_opt = ObjListOpt::default();
  assert_eq!(&*bucket.binding, "CERTS");
  assert!(get_opt.range.is_some());
  assert_eq!(put_opt.mode, ObjPutMode::IfAbsent);
  assert_eq!(list_opt.limit, 1000);
  assert_eq!(TriggerOutcome::Ack, TriggerOutcome::Ack);
}

fn poll_once<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("mock future unexpectedly returned Pending"),
  }
}

type CachedEntry = (u64, Box<str>, usize);

struct MockEngine {
  cached_li: Vec<CachedEntry>,
  budget_byte: usize,
  evict_cnt: u64,
  call_cnt: u64,
}

impl MockEngine {
  fn new(budget_byte: usize) -> Self {
    Self {
      cached_li: Vec::new(),
      budget_byte,
      evict_cnt: 0,
      call_cnt: 0,
    }
  }
}

impl WorkerEngine for MockEngine {
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let weight = bundle.estimated_weight_byte() as usize;
    self
      .cached_li
      .push((bundle.path.tenant_id, bundle.path.module.clone(), weight));
    Ok(())
  }

  fn evict(&mut self, tenant_id: u64, module: &str) -> usize {
    let before = self.cached_li.len();
    self
      .cached_li
      .retain(|(tid, name, _)| !(*tid == tenant_id && name.as_ref() == module));
    let removed = before - self.cached_li.len();
    self.evict_cnt += removed as u64;
    removed
  }

  fn set_mem_budget(&mut self, budget_byte: usize) {
    self.budget_byte = budget_byte;
  }

  fn stats(&self) -> EngineStats {
    let cached_byte = self.cached_li.iter().map(|(_, _, w)| *w).sum();
    EngineStats {
      cached_bundle_cnt: self.cached_li.len(),
      cached_byte,
      budget_byte: self.budget_byte,
      evict_cnt: self.evict_cnt,
      call_cnt: self.call_cnt,
    }
  }

  async fn call_fetch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    req: WorkerReq,
    _host: &H,
  ) -> WorkerResult<WorkerRes> {
    self.call_cnt += 1;
    Ok(WorkerRes {
      status: 200,
      header_li: vec![HeaderItem::new("x-url", req.url)],
      body: b"ok".to_vec(),
    })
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
    Ok(event_li.iter().map(|_| TriggerOutcome::Ack).collect())
  }
}

struct MockLoader {
  bundle: WorkerBundle,
}

impl BundleLoader for MockLoader {
  async fn load_bundle(&self, _path: &FnPath) -> WorkerResult<WorkerBundle> {
    Ok(self.bundle.clone())
  }
}

fn run_fetch<E: WorkerEngine, H: WorkerHost>(
  engine: &mut E,
  bundle: &WorkerBundle,
  req: WorkerReq,
  host: &H,
) -> WorkerResult<WorkerRes> {
  poll_once(engine.call_fetch(bundle, req, host))
}

fn run_batch<E: WorkerEngine, H: WorkerHost>(
  engine: &mut E,
  bundle: &WorkerBundle,
  event_li: &[TriggerEvent],
  host: &H,
) -> WorkerResult<Vec<TriggerOutcome>> {
  poll_once(engine.call_trigger_batch(bundle, event_li, host))
}

fn sample_bundle(size_byte: usize) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(7, "ops/cert", Some("etag-1")).unwrap(),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: vec![Box::from("nodejs_compat")],
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: vec![b'a'; size_byte],
    }],
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: 7,
      db_name: Box::from("ops"),
      read_only: false,
    }],
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from("CERTS"),
      tenant_id: 7,
      prefix: Box::from("certs"),
      read_only: false,
    }],
    email_binding_li: Vec::new(),
    env_var_li: vec![(Box::from("ENV"), Box::from("test"))],
    quota: WorkerQuota::default(),
  }
}

#[test]
fn worker_engine_bundle_and_noop_host_contracts() {
  let small = sample_bundle(16);
  assert_eq!(small.estimated_weight_byte(), 1024);

  let large = sample_bundle(2048);
  assert_eq!(large.estimated_weight_byte(), 4096);

  let loader = MockLoader { bundle: large };
  let bundle = poll_once(loader.load_bundle(&small.path)).unwrap();

  let mut engine = MockEngine::new(8192);
  engine.preload(&bundle).unwrap();
  engine.set_mem_budget(16384);
  assert_eq!(engine.stats().cached_bundle_cnt, 1);
  assert_eq!(engine.stats().cached_byte, 4096);
  assert_eq!(engine.stats().budget_byte, 16384);

  let host = NoopWorkerHost;
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://worker.test/ping"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let res = run_fetch(&mut engine, &bundle, req.clone(), &host).unwrap();
  assert_eq!(res.status, 200);
  assert_eq!(res.body, b"ok");

  let sched = ScheduledEvent {
    cron: Box::from("* * * * *"),
    scheduled_time_ms: 1_700_000_000_000,
    payload: Vec::new(),
  };
  poll_once(engine.call_scheduled(&bundle, &sched, &host)).unwrap();

  let event_li = vec![TriggerEvent {
    event_id: 1,
    source: EngineId::PG,
    origin_tenant_id: TenantId::ROOT,
    runner_tenant_id: TenantId::ROOT,
    trace_id: 1,
    hop_depth: 0,
    truncated: false,
    locator: None,
    source_path: Box::from("cert.cert"),
    event_kind: Box::from("INSERT"),
    ts: HlcTs::new(100, 0),
    attempt: 1,
    payload: b"{}".to_vec(),
  }];
  let outcome_li = run_batch(&mut engine, &bundle, &event_li, &host).unwrap();
  assert_eq!(outcome_li, vec![TriggerOutcome::Ack]);
  assert_eq!(engine.stats().call_cnt, 3);

  assert_eq!(engine.evict(7, "ops/cert"), 1);
  assert_eq!(engine.stats().cached_bundle_cnt, 0);
  assert_eq!(engine.stats().evict_cnt, 1);

  assert!(matches!(
    poll_once(host.fetch(req, Duration::from_secs(1), 1024)),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(host.connect_tcp("example.com", 443, Duration::from_secs(1))),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(host.connect_tls("example.com", 443, Duration::from_secs(1))),
    Err(WorkerErr::EgressDenied(_))
  ));
  let mut stream = match poll_once(host.connect_tcp("example.com", 80, Duration::from_secs(1))) {
    Ok(s) => s,
    Err(_) => anydb_mock_worker::NoopSocketStream,
  };
  assert!(matches!(
    poll_once(stream.read(16, Duration::from_secs(1))),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(stream.write_all(b"x", Duration::from_secs(1))),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(stream.shutdown_write()),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(stream.upgrade_tls("example.com", Duration::from_secs(1))),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    poll_once(host.sql("OPS", SqlCallKind::All, &[])),
    Err(WorkerErr::Db(_))
  ));
  assert!(matches!(
    poll_once(host.sql_begin("OPS")),
    Err(WorkerErr::Db(_))
  ));
  let mut tx = anydb_mock_worker::NoopSqlTx;
  let stmt = SqlStmt::new("SELECT 1");
  assert!(matches!(
    poll_once(tx.query_raw(&stmt)),
    Err(WorkerErr::Db(_))
  ));
  assert!(matches!(
    poll_once(tx.query_all(&stmt)),
    Err(WorkerErr::Db(_))
  ));
  assert!(matches!(poll_once(tx.exec(&stmt)), Err(WorkerErr::Db(_))));
  assert!(matches!(poll_once(tx.commit()), Err(WorkerErr::Db(_))));
  assert!(matches!(
    poll_once(anydb_mock_worker::NoopSqlTx.rollback()),
    Err(WorkerErr::Db(_))
  ));
  assert!(matches!(
    poll_once(host.obj(
      "CERTS",
      ObjCall::Head {
        key: Box::from("a")
      }
    )),
    Err(WorkerErr::Obj(_))
  ));
}
