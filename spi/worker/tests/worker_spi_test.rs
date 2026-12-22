use std::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_worker::NoopWorkerHost;
use anydb_spi_obj::{PutMode, RangeSpec};
use anydb_spi_tenant::{EngineId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, BundleLoader, DbBindingSpec, EmailBinding, EmailBindingSpec, EmailBlobRef,
  EngineStats, ErrorRecord, FnPath, InboundEmailAction, InboundEmailEvent,
  ObjGetOpt, ObjHost, ObjListOpt, ObjOnlyIf, ObjPutOpt, OutboundEmailReq, ScheduledEvent,
  SocketHost, SocketStream, SqlHost, SqlStmt, SqlTx, SqlVal, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerErr, WorkerHost, WorkerMethod,
  WorkerQuota, WorkerReq, WorkerRes, WorkerResult, HeaderItem,
};
use hlc_clock::HlcTs;

#[test]
fn worker_err_size_and_fn_path_parsing() {
  assert!(size_of::<WorkerErr>() <= 24);

  let tid = TenantId::new(7).unwrap();
  let single = FnPath::parse_single(tid, "/ops/cert/", Some("etag-1")).unwrap();
  assert_eq!(single.tenant_id, tid);
  assert_eq!(&*single.module, "ops/cert");
  assert_eq!(&*single.sub_path, "/");
  assert_eq!(single.obj_key(), "worker/7/ops/cert/@etag-1");

  let root = FnPath::parse_bundle(tid, "ops/cert", "/ops/cert", None).unwrap();
  assert_eq!(&*root.sub_path, "/");
  assert_eq!(root.obj_key(), "worker/7/ops/cert");

  let sub = FnPath::parse_bundle(tid, "/ops/cert/", "/ops/cert/dispatch", None).unwrap();
  assert_eq!(&*sub.module, "ops/cert");
  assert_eq!(&*sub.sub_path, "/dispatch");

  assert!(FnPath::parse_bundle(tid, "ops/cert", "/ops/cert2/x", None).is_err());
  assert!(FnPath::parse_single(tid, "../escape", None).is_err());
  assert!(FnPath::parse_single(tid, "   ", None).is_err());
}

#[test]
fn bundle_bindings_and_types_exercise_spi_obj_reuse() {
  let tid = TenantId::new(7).unwrap();
  let range = RangeSpec { off: 4, len: 12 };
  let get_opt = ObjGetOpt {
    range: Some(range),
    only_if: Some(ObjOnlyIf {
      etag_matches: Some(9),
      etag_does_not_match: None,
    }),
  };
  assert_eq!(get_opt.range.unwrap().len, 12);

  let put_opt = ObjPutOpt {
    mode: PutMode::IfAbsent,
    content_type: Some(Box::from("application/wasm")),
    custom_meta: vec![(Box::from("k"), Box::from("v"))],
  };
  assert_eq!(put_opt.mode, PutMode::IfAbsent);

  let bundle = WorkerBundle {
    path: FnPath::parse_single(tid, "ops/cert", Some("v1")).unwrap(),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: vec![b'a'; 2048],
    }],
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: tid,
      db_name: Box::from("ops"),
      read_only: false,
    }],
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from("CERTS"),
      tenant_id: tid,
      prefix: Box::from("cert/"),
      read_only: false,
    }],
    email_binding_li: vec![EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 2,
    }],
    env_var_li: vec![(Box::from("ENV"), Box::from("prod"))],
    quota: WorkerQuota::default(),
  };
  assert_eq!(bundle.estimated_weight_byte(), 4096);

  let event = InboundEmailEvent {
    tenant_id: tid,
    message_id: 1,
    from: Box::from("a@example.com"),
    to: Box::from("b@example.com"),
    header_li: vec![HeaderItem::new("x-test", "1")],
    raw_size_byte: 4,
    blob: EmailBlobRef {
      tenant_id: tid,
      account_id: 2,
      message_id: 1,
      object_key: Box::from("mail/raw"),
      len: 4,
    },
    trace_id: 9,
    hop_depth: 0,
  };
  assert_eq!(event.tenant_id, event.blob.tenant_id);

  let err_rec = ErrorRecord {
    event_id: 1,
    tenant_id: tid,
    target_path: Box::from("ops/cert"),
    err_code: Box::from("ERR"),
    err_msg: Box::from("boom"),
    ts: HlcTs::new(10, 0),
    attempt: 1,
  };
  assert_eq!(err_rec.tenant_id, tid);
}

struct DummyEngine {
  cached: Vec<(TenantId, Box<str>)>,
  calls: u64,
}

impl WorkerEngine for DummyEngine {
  fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self
      .cached
      .push((bundle.path.tenant_id, bundle.path.module.clone()));
    Ok(())
  }

  fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize {
    let before = self.cached.len();
    self
      .cached
      .retain(|(tid, m)| !(*tid == tenant_id && m.as_ref() == module));
    before - self.cached.len()
  }

  fn set_mem_budget(&mut self, _budget_byte: usize) {}

  fn stats(&self) -> EngineStats {
    EngineStats {
      cached_bundle_cnt: self.cached.len(),
      call_cnt: self.calls,
      ..EngineStats::default()
    }
  }

  async fn call_fetch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    req: WorkerReq,
    host: &H,
  ) -> WorkerResult<WorkerRes> {
    self.calls += 1;
    let _ = host.fetch(req, Duration::from_secs(1), 1024).await;
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body: b"ok".to_vec(),
    })
  }

  async fn call_scheduled<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
    host: &H,
  ) -> WorkerResult<()> {
    self.calls += 1;
    let _ = host.sql_binding("OPS")?.query_all(&SqlStmt::new("SELECT 1")).await;
    Ok(())
  }

  async fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    host: &H,
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self.calls += event_li.len() as u64;
    let _ = host.obj_binding("CERTS")?.head("a").await;
    Ok(vec![TriggerOutcome::Ack; event_li.len()])
  }
}

struct DummyLoader;

impl BundleLoader for DummyLoader {
  async fn load_bundle(&self, path: &FnPath) -> WorkerResult<WorkerBundle> {
    Ok(WorkerBundle {
      path: path.clone(),
      compat_date: Box::from("2026-01-01"),
      compat_flag_li: Vec::new(),
      entry: Box::from("index.js"),
      chunk_li: Vec::new(),
      db_binding_li: Vec::new(),
      bucket_binding_li: Vec::new(),
      email_binding_li: Vec::new(),
      env_var_li: Vec::new(),
      quota: WorkerQuota::default(),
    })
  }
}

fn poll_once<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("dummy future unexpectedly pending"),
  }
}

#[test]
fn composed_worker_host_and_email_binding_contracts() {
  let tid = TenantId::new(7).unwrap();
  let host = NoopWorkerHost;

  assert!(poll_once(host.connect_tcp("example.com", 80, Duration::from_secs(1))).is_err());
  let sql_binding = host.sql_binding("OPS").unwrap();
  assert!(poll_once(sql_binding.query_all(&SqlStmt::new("SELECT 1").with_param_li(vec![SqlVal::I64(1)]))).is_err());
  let obj_binding = host.obj_binding("CERTS").unwrap();
  assert!(poll_once(obj_binding.head("k")).is_err());
  assert!(poll_once(obj_binding.list(ObjListOpt::default())).is_err());
  assert!(
    poll_once(host.send_email(
      "MAIL",
      OutboundEmailReq {
        from: Box::from("a@example.com"),
        to: Box::from("b@example.com"),
        subject: Box::from("s"),
        body: Vec::new(),
        header_li: Vec::new(),
      },
      anydb_spi_tenant::TriggerCtx::new(1),
    ))
    .is_err()
  );

  let mut engine = DummyEngine {
    cached: Vec::new(),
    calls: 0,
  };
  let path = FnPath::parse_single(tid, "ops/cert", Some("v1")).unwrap();
  let bundle = poll_once(DummyLoader.load_bundle(&path)).unwrap();
  engine.preload(&bundle).unwrap();
  assert_eq!(engine.stats().cached_bundle_cnt, 1);

  let res = poll_once(engine.call_fetch(
    &bundle,
    WorkerReq {
      method: WorkerMethod::Get,
      url: Box::from("https://example.com"),
      header_li: Vec::new(),
      body: Vec::new(),
    },
    &host,
  ))
  .unwrap();
  assert_eq!(res.status, 200);

  let trig = TriggerEvent {
    event_id: 1,
    source: EngineId::PG,
    source_path: Box::from("cert.cert"),
    event_kind: Box::from("INSERT"),
    ts: HlcTs::new(1, 0),
    attempt: 1,
    payload: Vec::new(),
    origin_tenant_id: tid,
    runner_tenant_id: tid,
    trace_id: 1,
    hop_depth: 0,
    truncated: false,
    locator: None,
  };
  assert_eq!(
    poll_once(engine.call_trigger_batch(&bundle, &[trig], &host)).unwrap(),
    vec![TriggerOutcome::Ack]
  );

  assert!(
    poll_once(engine.call_email(
      &bundle,
      &InboundEmailEvent {
        tenant_id: tid,
        message_id: 1,
        from: Box::from("a@example.com"),
        to: Box::from("b@example.com"),
        header_li: Vec::new(),
        raw_size_byte: 0,
        blob: EmailBlobRef {
          tenant_id: tid,
          account_id: 1,
          message_id: 1,
          object_key: Box::from("mail/x"),
          len: 0,
        },
        trace_id: 1,
        hop_depth: 0,
      },
      &host,
    ))
    .is_err()
  );

  let mut stream = anydb_mock_worker::NoopSocketStream;
  assert!(poll_once(stream.shutdown_write()).is_err());
  let mut tx = anydb_mock_worker::NoopSqlTx;
  assert!(poll_once(tx.exec(&SqlStmt::new("SELECT 1"))).is_err());
  assert!(matches!(
    poll_once(engine.call_scheduled(
      &bundle,
      &ScheduledEvent {
        cron: Box::from("* * * * *"),
        scheduled_time_ms: 0,
        payload: Vec::new(),
      },
      &host,
    )),
    Ok(())
  ));
  assert_eq!(engine.evict(tid, "ops/cert"), 1);
  assert_eq!(engine.stats().cached_bundle_cnt, 0);

  let _ = InboundEmailAction::Accept;
}
