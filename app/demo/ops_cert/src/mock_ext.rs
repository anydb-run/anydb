//! Fault-injectable offline host bridge simulating ACME, Aliyun OSS/CDN, TCP server, and webhook.

use std::cell::{Cell, RefCell};

use anydb_spi_obj::ObjStore;
use anydb_spi_worker::{ObjHost, SqlRes, SqlStmt, WorkerErr, WorkerReq, WorkerRes, WorkerResult};
use anydb_worker_host::ObjHostAdapter;
use hio::Runtime;

use crate::state::OpsDbState;

/// Fault injection counters decremented on each matching outbound call.
#[derive(Debug, Default)]
pub struct MockFaultCfg {
  /// Number of upcoming ACME calls returning HTTP 503.
  pub fail_acme_cnt: Cell<u32>,
  /// Number of upcoming Aliyun OSS/CDN calls returning HTTP 502.
  pub fail_aliyun_cnt: Cell<u32>,
  /// Number of upcoming TCP server pushes failing with connection error.
  pub fail_tcp_cnt: Cell<u32>,
  /// Number of upcoming alert webhook posts returning HTTP 500.
  pub fail_webhook_cnt: Cell<u32>,
}

/// Recorded outbound calls for offline E2E assertions.
#[derive(Debug, Default, Clone)]
pub struct MockExtLog {
  /// ACME endpoint paths requested.
  pub acme_call_li: Vec<String>,
  /// Aliyun API `(path, key_id, has_sig)` calls requested.
  pub aliyun_call_li: Vec<(String, String, bool)>,
  /// Server TCP pushes `(host, port, tls, payload_len)`.
  pub tcp_push_li: Vec<(String, u16, bool, usize)>,
  /// Raw alert webhook JSON bodies delivered.
  pub webhook_li: Vec<String>,
}

/// Offline `!Send` host bridge routing `env.OPS` to `OpsDbState` and `env.CERTS` to `O`.
pub struct MockExtBridge<O> {
  io: Runtime,
  db: OpsDbState,
  obj: ObjHostAdapter<O>,
  fault: MockFaultCfg,
  log: RefCell<MockExtLog>,
}

impl<O: ObjStore + Clone + 'static> MockExtBridge<O> {
  /// Constructs a bridge sharing `db` and scoped object storage `obj`.
  pub fn new(io: Runtime, db: OpsDbState, obj: ObjHostAdapter<O>) -> Self {
    Self {
      io,
      db,
      obj,
      fault: MockFaultCfg::default(),
      log: RefCell::new(MockExtLog::default()),
    }
  }

  /// Exposes mutable fault-injection counters.
  pub fn fault(&self) -> &MockFaultCfg {
    &self.fault
  }

  /// Returns a cloned snapshot of recorded outbound calls.
  pub fn log_snapshot(&self) -> MockExtLog {
    self.log.borrow().clone()
  }

  /// Executes one D1-style SQL statement against the in-memory state machine.
  pub fn exec_sql(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    self.db.exec_sql(stmt)
  }

  /// Routes an offline outbound fetch request to the matching mock endpoint.
  pub fn fetch_sync(&self, req: WorkerReq) -> WorkerResult<WorkerRes> {
    if req.url.contains("/acme/") {
      return self.handle_acme(&req);
    }
    if req.url.contains("/aliyun/") {
      return self.handle_aliyun(&req);
    }
    if req.url.contains("/webhook/") {
      return self.handle_webhook(&req);
    }
    Err(WorkerErr::EgressDenied(
      format!("unmocked egress url: {}", req.url).into(),
    ))
  }

  /// Records one offline TCP/TLS push and returns the simulated ACK payload.
  pub fn connect_sync(
    &self,
    host: &str,
    port: u16,
    tls: bool,
    send_data: &[u8],
  ) -> WorkerResult<Vec<u8>> {
    self
      .log
      .borrow_mut()
      .tcp_push_li
      .push((host.to_owned(), port, tls, send_data.len()));
    if Self::take_fault(&self.fault.fail_tcp_cnt) {
      return Err(WorkerErr::EgressDenied(Box::from("tcp push refused")));
    }
    Ok(format!("ACK:{}", send_data.len()).into_bytes())
  }

  /// Reads object metadata from the scoped adapter.
  pub fn obj_head_sync(&self, key: &str) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    let adapter = self.obj.clone();
    let key = key.to_owned();
    self
      .io
      .block_on(Box::pin(async move { adapter.head(&key).await }))
  }

  /// Reads an object from the scoped adapter.
  pub fn obj_get_sync(
    &self,
    key: &str,
    opt: anydb_spi_worker::ObjGetOpt,
  ) -> WorkerResult<anydb_spi_worker::ObjGetRes> {
    let adapter = self.obj.clone();
    let key = key.to_owned();
    self
      .io
      .block_on(Box::pin(async move { adapter.get(&key, opt).await }))
  }

  /// Writes an object to the scoped adapter.
  pub fn obj_put_sync(
    &self,
    key: &str,
    data: &[u8],
    opt: anydb_spi_worker::ObjPutOpt,
  ) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    let adapter = self.obj.clone();
    let key = key.to_owned();
    let data = data.to_vec();
    self
      .io
      .block_on(Box::pin(async move { adapter.put(&key, &data, opt).await }))
  }

  /// Deletes a batch of keys from the scoped adapter.
  pub fn obj_delete_sync(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let adapter = self.obj.clone();
    let owned: Vec<String> = key_li.iter().map(|s| (*s).to_owned()).collect();
    self.io.block_on(Box::pin(async move {
      let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
      adapter.delete_batch(&refs).await
    }))
  }

  /// Lists objects from the scoped adapter.
  pub fn obj_list_sync(
    &self,
    opt: anydb_spi_worker::ObjListOpt,
  ) -> WorkerResult<anydb_spi_worker::ObjListRes> {
    let adapter = self.obj.clone();
    self
      .io
      .block_on(Box::pin(async move { adapter.list(opt).await }))
  }

  fn take_fault(cell: &Cell<u32>) -> bool {
    let cur = cell.get();
    if cur > 0 {
      cell.set(cur - 1);
      true
    } else {
      false
    }
  }

  fn handle_acme(&self, req: &WorkerReq) -> WorkerResult<WorkerRes> {
    let path = extract_path(&req.url);
    self.log.borrow_mut().acme_call_li.push(path.to_owned());
    if Self::take_fault(&self.fault.fail_acme_cnt) {
      return Ok(json_res(503, r#"{"error":"acme unavailable"}"#));
    }
    let body = match path {
      "/acme/order" => {
        r#"{"order_url":"https://acme.mock/orders/1","finalize_url":"https://acme.mock/orders/1/fin"}"#
      }
      "/acme/challenge" => r#"{"status":"valid"}"#,
      "/acme/finalize" => r#"{"cert_url":"https://acme.mock/certs/1"}"#,
      "/acme/cert" => {
        r#"{"crt_pem":"-----BEGIN CERTIFICATE-----\nMOCK-CERT-V1\n-----END CERTIFICATE-----\n","key_pem":"-----BEGIN PRIVATE KEY-----\nMOCK-KEY-V1\n-----END PRIVATE KEY-----\n","expire_ts":1710000000}"#
      }
      _ => return Ok(json_res(404, r#"{"error":"unknown acme path"}"#)),
    };
    Ok(json_res(200, body))
  }

  fn handle_aliyun(&self, req: &WorkerReq) -> WorkerResult<WorkerRes> {
    let path = extract_path(&req.url);
    let key_id = find_header(&req.header_li, "x-acs-key-id").unwrap_or("");
    let sig = find_header(&req.header_li, "x-acs-signature").unwrap_or("");
    self.log.borrow_mut().aliyun_call_li.push((
      path.to_owned(),
      key_id.to_owned(),
      sig.len() == 64,
    ));
    if Self::take_fault(&self.fault.fail_aliyun_cnt) {
      return Ok(json_res(502, r#"{"error":"aliyun gateway error"}"#));
    }
    Ok(json_res(200, r#"{"code":"OK"}"#))
  }

  fn handle_webhook(&self, req: &WorkerReq) -> WorkerResult<WorkerRes> {
    let text = String::from_utf8_lossy(&req.body).into_owned();
    if Self::take_fault(&self.fault.fail_webhook_cnt) {
      return Ok(json_res(500, r#"{"error":"webhook down"}"#));
    }
    self.log.borrow_mut().webhook_li.push(text);
    Ok(json_res(200, r#"{"ok":true}"#))
  }
}

fn extract_path(url: &str) -> &str {
  if let Some(pos) = url.find("://") {
    let rest = &url[pos + 3..];
    if let Some(slash) = rest.find('/') {
      return &rest[slash..];
    }
  }
  url
}

fn find_header<'a>(header_li: &'a [anydb_spi_worker::HeaderItem], name: &str) -> Option<&'a str> {
  header_li
    .iter()
    .find(|h| h.name.eq_ignore_ascii_case(name))
    .map(|h| h.val.as_ref())
}

fn json_res(status: u16, body: &str) -> WorkerRes {
  WorkerRes {
    status,
    header_li: Vec::new(),
    body: body.as_bytes().to_vec(),
  }
}
