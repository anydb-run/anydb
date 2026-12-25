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
use anydb_spi_type::{Epoch, TenantId};
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, FetchHost, ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt,
  ObjListRes, ObjPutOpt, OutboundEmailReq, OutboundEmailRes, SocketHost, SocketStream, SqlHost,
  SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx, SqlVal, WorkerErr, WorkerReq, WorkerRes, WorkerResult,
};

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

    // Always-deny stubs must fail allow-mode conformance with exact denial reasons.
    assert_eq!(
      conformance::verify_fetch_host_allow(&host)
        .await
        .unwrap_err()
        .as_ref(),
      "allow-mode fetch failed: egress denied: fetch disabled"
    );
    assert_eq!(
      conformance::verify_obj_host_allow(&NoopObjHost)
        .await
        .unwrap_err()
        .as_ref(),
      "allow-mode obj put failed: object store error: obj binding disabled"
    );
    assert_eq!(
      conformance::verify_sql_host_allow(&NoopSqlHost)
        .await
        .unwrap_err()
        .as_ref(),
      "allow-mode query_raw failed: database error: sql binding disabled"
    );
    assert_eq!(
      conformance::verify_email_binding_allow(&NoopEmailBinding)
        .await
        .unwrap_err()
        .as_ref(),
      "allow-mode send_email failed: email denied: send_email disabled"
    );
    assert_eq!(
      conformance::verify_email_binding_allow(&host)
        .await
        .unwrap_err()
        .as_ref(),
      "allow-mode send_email failed: email denied: send_email disabled"
    );

    // Direct socket/tx deny stubs must surface exact WorkerErr variants.
    assert_eq!(
      host
        .connect_tcp("example.com", 80, Duration::from_secs(1))
        .await
        .err(),
      Some(WorkerErr::EgressDenied(Box::from("connect disabled")))
    );
    let mut stream = NoopSocketStream;
    assert_eq!(
      stream.shutdown_write().await,
      Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
    );
    let mut tx = NoopSqlTx;
    assert_eq!(
      tx.exec(&SqlStmt::new("SELECT 1")).await,
      Err(WorkerErr::Db(Box::from("sql binding disabled")))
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
    assert_eq!(
      conformance::verify_fetch_host_reject(&OkFetchHost)
        .await
        .unwrap_err()
        .as_ref(),
      "reject-mode fetch unexpectedly succeeded"
    );
    assert_eq!(
      conformance::verify_sql_host_reject(&OkSqlHost)
        .await
        .unwrap_err()
        .as_ref(),
      "reject-mode SqlHost::query_raw must return WorkerErr::Db"
    );
    assert_eq!(
      conformance::verify_sql_host_allow(&EmptySqlHost)
        .await
        .unwrap_err()
        .as_ref(),
      "query_raw: SELECT 1 returned zero rows"
    );
    assert_eq!(
      conformance::verify_email_binding_reject(&OkEmailBinding)
        .await
        .unwrap_err()
        .as_ref(),
      "reject-mode send_email must return WorkerErr::EmailDenied"
    );
  });
}
