use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_worker::{
  NoopEmailBinding, NoopObjHost, NoopSqlHost, NoopWorkerHost, conformance,
};
use anydb_spi_obj::{Checksum, ChecksumAlg, Epoch, ObjKey, ObjMeta, PutMode};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, FetchHost, ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt,
  ObjListRes, ObjPutOpt, OutboundEmailReq, OutboundEmailRes, SqlHost, SqlMeta, SqlRes, SqlRow,
  SqlStmt, SqlTx, WorkerReq, WorkerRes, WorkerResult,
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

  async fn put(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutOpt,
  ) -> WorkerResult<Option<ObjMeta>> {
    let mut map = self.map.borrow_mut();
    if matches!(opt.mode, PutMode::IfAbsent) && map.contains_key(key) {
      return Ok(None);
    }
    let meta = ObjMeta {
      key: ObjKey::parse(key).unwrap(),
      size_byte: data.len() as u64,
      etag: 42,
      checksum: Checksum::compute(ChecksumAlg::Crc32c, data),
      epoch: Epoch(1),
      version: 1,
    };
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
    Ok(Vec::new())
  }

  async fn query_all(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    Ok(SqlRes::default())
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
fn noop_worker_stubs_pass_conformance() {
  block_on(async {
    let host = NoopWorkerHost;
    conformance::verify_fetch_host(&host).await.unwrap();
    conformance::verify_obj_host(&NoopObjHost).await.unwrap();
    conformance::verify_sql_host(&NoopSqlHost).await.unwrap();
    conformance::verify_email_binding(&NoopEmailBinding)
      .await
      .unwrap();
    conformance::verify_email_binding(&host).await.unwrap();
  });
}

#[test]
fn happy_path_worker_hosts_pass_conformance() {
  block_on(async {
    conformance::verify_fetch_host(&OkFetchHost).await.unwrap();
    let obj = MemObjHost::default();
    conformance::verify_obj_host(&obj).await.unwrap();
    conformance::verify_sql_host(&OkSqlHost).await.unwrap();
    conformance::verify_email_binding(&OkEmailBinding)
      .await
      .unwrap();
  });
}
