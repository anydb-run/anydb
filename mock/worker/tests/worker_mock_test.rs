use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_worker::{
  NoopEmailBinding, NoopObjHost, NoopSocketStream, NoopSqlHost, NoopSqlTx, NoopWorkerHost,
  conformance,
};
use anydb_spi_obj::{Checksum, ChecksumAlg, ObjKey, ObjMeta, PutMatch};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, Epoch, TenantId};
use anydb_spi_worker::{
  BundleLoader, EmailBinding, EmailBlobRef, EngineStats, FetchHost, FnPath, InboundEmailAction,
  ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt, OutboundEmailReq,
  OutboundEmailRes, ScheduledEvent, SocketHost, SocketStream, SqlHost, SqlMeta, SqlRes, SqlRow,
  SqlStmt, SqlTx, SqlVal, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerEngine, WorkerHost,
  WorkerMethod, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use hlc_clock::HlcTs;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("worker mock future unexpectedly returned Pending"),
  }
}

struct OkFetchHost;

impl FetchHost for OkFetchHost {
  async fn fetch(
    &self,
    _req: WorkerReq,
    _timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let body = b"ok".to_vec();
    assert!(body.len() <= max_res_byte);
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body,
    })
  }
}

type ObjEntryMap = BTreeMap<String, (ObjMeta, Vec<u8>)>;

#[derive(Default)]
struct MemObjHost {
  map: RefCell<ObjEntryMap>,
}

impl ObjHost for MemObjHost {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    Ok(self.map.borrow().get(key).map(|(m, _)| m.clone()))
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let map = self.map.borrow();
    let Some((meta, data)) = map.get(key) else {
      return Ok(ObjGetRes::NotFound);
    };
    if let Some(only_if) = opt.only_if {
      if let Some(expected) = only_if.etag_matches
        && meta.etag != expected
      {
        return Ok(ObjGetRes::PreconditionFailed(meta.clone()));
      }
      if let Some(excluded) = only_if.etag_does_not_match
        && meta.etag == excluded
      {
        return Ok(ObjGetRes::PreconditionFailed(meta.clone()));
      }
    }
    let slice = match opt.range {
      Some(range) => {
        let (s, e) = range.resolve(data.len() as u64).unwrap();
        data[s as usize..e as usize].to_vec()
      }
      None => data.clone(),
    };
    Ok(ObjGetRes::Body(ObjBody {
      meta: meta.clone(),
      range: opt.range,
      data: slice,
    }))
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    let mut map = self.map.borrow_mut();
    if matches!(opt.cond.match_cond, PutMatch::IfAbsent) && map.contains_key(key) {
      return Ok(None);
    }
    let meta = ObjMeta::new(
      ObjKey::parse(key).unwrap(),
      data.len() as u64,
      42,
      Checksum::compute(ChecksumAlg::Crc32c, data),
      Epoch(1),
      1,
    )
    .with_codec(opt.cond.codec)
    .with_high_entropy_hint(opt.cond.high_entropy_hint)
    .with_stream_class(opt.cond.stream_class);
    map.insert(key.to_owned(), (meta.clone(), data.to_vec()));
    Ok(Some(meta))
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let mut map = self.map.borrow_mut();
    Ok(key_li.iter().filter(|k| map.remove(**k).is_some()).count())
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let prefix = opt.prefix.as_deref().unwrap_or("");
    let object_li: Vec<ObjMeta> = self
      .map
      .borrow()
      .iter()
      .filter(|(k, _)| k.starts_with(prefix))
      .take(opt.limit)
      .map(|(_, (m, _))| m.clone())
      .collect();
    Ok(ObjListRes {
      object_li,
      delimited_prefix_li: Vec::new(),
      truncated: false,
      cursor: None,
    })
  }
}

struct OkSqlTx;

impl SqlTx for OkSqlTx {
  async fn query_raw(&mut self, _stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    Ok(vec![vec![SqlVal::I64(1)]])
  }

  async fn query_all(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    Ok(SqlRes {
      col_li: vec![Box::from("?column?")],
      row_li: vec![vec![SqlVal::I64(1)]],
      meta: SqlMeta::default(),
    })
  }

  async fn exec(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(SqlMeta::default())
  }

  async fn commit(self) -> WorkerResult<()> {
    Ok(())
  }

  async fn rollback(self) -> WorkerResult<()> {
    Ok(())
  }
}

struct OkSqlHost;

impl SqlHost for OkSqlHost {
  type Tx = OkSqlTx;

  async fn query_raw(&self, _stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    Ok(vec![vec![SqlVal::I64(1)]])
  }

  async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    Ok(SqlRes {
      col_li: vec![Box::from("?column?")],
      row_li: vec![vec![SqlVal::I64(1)]],
      meta: SqlMeta::default(),
    })
  }

  async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(SqlMeta::default())
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    Ok(
      stmt_li
        .iter()
        .map(|_| SqlRes {
          col_li: vec![Box::from("?column?")],
          row_li: vec![vec![SqlVal::I64(1)]],
          meta: SqlMeta::default(),
        })
        .collect(),
    )
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    Ok(OkSqlTx)
  }
}

struct OkEmailBinding;

impl EmailBinding for OkEmailBinding {
  async fn send_email(
    &self,
    _binding: &str,
    _req: OutboundEmailReq,
    _ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    Ok(OutboundEmailRes {
      message_id: 1,
      outbox_id: 2,
      accepted: 1,
    })
  }

  async fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    _offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    Ok(vec![b'x'; len.min(5)])
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    Ok(7)
  }
}

#[test]
fn noop_worker_stubs_pass_reject_and_fail_allow_conformance() {
  block_on(async {
    let host = NoopWorkerHost;
    conformance::verify_fetch_host_reject(&host).await.unwrap();
    conformance::verify_obj_host_reject(&NoopObjHost)
      .await
      .unwrap();
    conformance::verify_sql_host_reject(&NoopSqlHost)
      .await
      .unwrap();
    conformance::verify_email_binding_reject(&NoopEmailBinding)
      .await
      .unwrap();
    conformance::verify_email_binding_reject(&host)
      .await
      .unwrap();

    // Always-deny stubs must NEVER pass allow-mode conformance suites.
    assert!(conformance::verify_fetch_host_allow(&host).await.is_err());
    assert!(
      conformance::verify_obj_host_allow(&NoopObjHost)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_sql_host_allow(&NoopSqlHost)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_email_binding_allow(&NoopEmailBinding)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_email_binding_allow(&host)
        .await
        .is_err()
    );
  });
}

#[test]
fn happy_path_worker_hosts_pass_allow_and_reject_empty_sql_conformance() {
  struct EmptySqlHost;
  impl SqlHost for EmptySqlHost {
    type Tx = OkSqlTx;
    async fn query_raw(&self, _stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
      Ok(Vec::new())
    }
    async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
      Ok(SqlRes::default())
    }
    async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
      Ok(SqlMeta::default())
    }
    async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
      Ok(vec![SqlRes::default(); stmt_li.len()])
    }
    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
      Ok(OkSqlTx)
    }
  }

  block_on(async {
    conformance::verify_fetch_host_allow(&OkFetchHost)
      .await
      .unwrap();
    let obj = MemObjHost::default();
    conformance::verify_obj_host_allow(&obj).await.unwrap();
    conformance::verify_sql_host_allow(&OkSqlHost)
      .await
      .unwrap();
    conformance::verify_email_binding_allow(&OkEmailBinding)
      .await
      .unwrap();

    // Happy-path hosts must fail reject-mode checks, and empty SELECT 1 fails allow-mode.
    assert!(
      conformance::verify_fetch_host_reject(&OkFetchHost)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_sql_host_reject(&OkSqlHost)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_sql_host_allow(&EmptySqlHost)
        .await
        .is_err()
    );
    assert!(
      conformance::verify_email_binding_reject(&OkEmailBinding)
        .await
        .is_err()
    );
  });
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
    let _ = host
      .sql_binding("OPS")?
      .query_all(&SqlStmt::new("SELECT 1"))
      .await;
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

#[test]
fn composed_worker_host_and_email_binding_contracts() {
  let tid = TenantId::new(7).unwrap();
  let host = NoopWorkerHost;

  assert!(block_on(host.connect_tcp("example.com", 80, Duration::from_secs(1))).is_err());
  let sql_binding = host.sql_binding("OPS").unwrap();
  assert!(
    block_on(sql_binding.query_all(&SqlStmt::new("SELECT 1").with_param_li(vec![SqlVal::I64(1)])))
      .is_err()
  );
  let obj_binding = host.obj_binding("CERTS").unwrap();
  assert!(block_on(obj_binding.head("k")).is_err());
  assert!(block_on(obj_binding.list(ObjListOpt::default())).is_err());
  assert!(
    block_on(host.send_email(
      "MAIL",
      OutboundEmailReq {
        from: Box::from("a@example.com"),
        to: Box::from("b@example.com"),
        subject: Box::from("s"),
        body: Vec::new(),
        header_li: Vec::new(),
      },
      TriggerCtx::new(1),
    ))
    .is_err()
  );

  let mut engine = DummyEngine {
    cached: Vec::new(),
    calls: 0,
  };
  let path = FnPath::parse_single(tid, "ops/cert", Some("v1")).unwrap();
  let bundle = block_on(DummyLoader.load_bundle(&path)).unwrap();
  engine.preload(&bundle).unwrap();
  assert_eq!(engine.stats().cached_bundle_cnt, 1);

  let res = block_on(engine.call_fetch(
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
    block_on(engine.call_trigger_batch(&bundle, &[trig], &host)).unwrap(),
    vec![TriggerOutcome::Ack]
  );

  let mut stream = NoopSocketStream;
  assert!(block_on(stream.shutdown_write()).is_err());
  let mut tx = NoopSqlTx;
  assert!(block_on(tx.exec(&SqlStmt::new("SELECT 1"))).is_err());
  assert!(matches!(
    block_on(engine.call_scheduled(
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
