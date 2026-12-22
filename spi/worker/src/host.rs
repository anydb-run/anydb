//! Per-core `!Send` static-dispatch host capability traits for workers.

use std::{future::Future, time::Duration};

use anydb_spi_kv::{KeyRange, KvPair, WriteItem};
use anydb_spi_obj::ObjMeta;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::TriggerCtx;

use crate::{
  email::{EmailBlobRef, OutboundEmailReq, OutboundEmailRes},
  error::{WorkerErr, WorkerResult},
  event::ErrorRecord,
  http::{WorkerReq, WorkerRes},
  obj::{ObjGetOpt, ObjGetRes, ObjListOpt, ObjListRes, ObjPutOpt},
  sql::{SqlMeta, SqlRes, SqlRow, SqlStmt},
};

/// Outbound HTTP capability equivalent to Web `fetch()`.
pub trait FetchHost {
  /// Executes an outbound HTTP request bounded by `timeout` and `max_res_byte`.
  fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> impl Future<Output = WorkerResult<WorkerRes>>;
}

/// Duplex TCP or TLS socket handle equivalent to `cloudflare:sockets`.
pub trait SocketStream {
  /// Reads up to `max_len` bytes, returning an empty vector on EOF.
  fn read(
    &mut self,
    max_len: usize,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Vec<u8>>>;

  /// Writes all bytes in `buf` to the peer.
  fn write_all(&mut self, buf: &[u8], timeout: Duration) -> impl Future<Output = WorkerResult<()>>;

  /// Sends TCP FIN on the write half while keeping the read half open.
  fn shutdown_write(&mut self) -> impl Future<Output = WorkerResult<()>>;

  /// Upgrades a plain TCP socket to TLS in place (STARTTLS).
  fn upgrade_tls(
    self,
    server_name: &str,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Self>>
  where
    Self: Sized;
}

/// Outbound socket dialer equivalent to `cloudflare:sockets::connect()`.
pub trait SocketHost {
  /// Concrete stream returned by this dialer.
  type Stream: SocketStream;

  /// Opens a plain TCP connection.
  fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Self::Stream>>;

  /// Opens a direct TLS-over-TCP connection.
  fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> impl Future<Output = WorkerResult<Self::Stream>>;
}

/// Cloudflare R2-compatible in-process object storage capability (zero HTTP).
pub trait ObjHost {
  /// Reads object metadata without fetching payload bytes (R2 `head`).
  fn head(&self, key: &str) -> impl Future<Output = WorkerResult<Option<ObjMeta>>>;

  /// Reads an object with optional exact byte-range and ETag preconditions (R2 `get`).
  fn get(&self, key: &str, opt: ObjGetOpt) -> impl Future<Output = WorkerResult<ObjGetRes>>;

  /// Writes object bytes honoring `PutMode` (R2 `put`).
  ///
  /// Returns `Ok(None)` when `IfAbsent` detects an existing object.
  fn put(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutOpt,
  ) -> impl Future<Output = WorkerResult<Option<ObjMeta>>>;

  /// Deletes a batch of keys, returning the number of objects actually removed (R2 `delete`).
  fn delete_batch(&self, key_li: &[&str]) -> impl Future<Output = WorkerResult<usize>>;

  /// Lists objects under an optional prefix with cursor pagination and delimiter grouping (R2 `list`).
  fn list(&self, opt: ObjListOpt) -> impl Future<Output = WorkerResult<ObjListRes>>;
}

/// Low-level KV database bridge exposed to trusted internal workers.
pub trait DbHost {
  /// Reads a single key at the latest snapshot.
  fn get(&self, key: &[u8]) -> impl Future<Output = WorkerResult<Option<Vec<u8>>>>;

  /// Scans a bounded key range.
  fn scan(&self, range: &KeyRange) -> impl Future<Output = WorkerResult<Vec<KvPair>>>;

  /// Applies an atomic batch of writes.
  fn write_batch(&self, item_li: &[WriteItem]) -> impl Future<Output = WorkerResult<()>>;
}

/// Interactive in-process SQL transaction handle for D1-style `begin(tx => ...)`.
pub trait SqlTx {
  /// Executes a statement and returns positional rows without column metadata.
  fn query_raw(&mut self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<Vec<SqlRow>>>;

  /// Executes a statement and returns columns, rows, and metadata.
  fn query_all(&mut self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlRes>>;

  /// Executes a DDL/DML statement and returns affected metadata.
  fn exec(&mut self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlMeta>>;

  /// Commits all statements in this transaction atomically.
  fn commit(self) -> impl Future<Output = WorkerResult<()>>;

  /// Rolls back all statements in this transaction.
  fn rollback(self) -> impl Future<Output = WorkerResult<()>>;
}

/// In-process D1-style SQL binding capability (zero TCP PG wire protocol).
pub trait SqlHost {
  /// Concrete interactive transaction handle.
  type Tx: SqlTx;

  /// Executes a statement and returns positional rows (D1 `.raw()`).
  fn query_raw(&self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<Vec<SqlRow>>>;

  /// Executes a statement and returns columns, rows, and metadata (D1 `.all()`).
  fn query_all(&self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlRes>>;

  /// Executes a statement and returns metadata only (D1 `.run()` / `.exec()`).
  fn exec(&self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlMeta>>;

  /// Executes a sequence of statements atomically as one batch (D1 `.batch()`).
  fn batch(&self, stmt_li: &[SqlStmt]) -> impl Future<Output = WorkerResult<Vec<SqlRes>>>;

  /// Begins an interactive transaction (extension for `ops/cf` `pgTx`).
  fn begin_tx(&self) -> impl Future<Output = WorkerResult<Self::Tx>>;
}

/// Standalone in-process email capability injected only into email-enabled workers.
pub trait EmailBinding {
  /// Sends one outbound email through an in-process email binding.
  fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> impl Future<Output = WorkerResult<OutboundEmailRes>>;

  /// Reads one bounded raw email chunk from `obj/`.
  fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> impl Future<Output = WorkerResult<Vec<u8>>>;

  /// Provisions a mailbox account owned by `tenant_id`.
  fn create_account(
    &self,
    _tenant_id: TenantId,
    _address: &str,
  ) -> impl Future<Output = WorkerResult<u64>> {
    async move { Err(WorkerErr::EmailDenied(Box::from("create_account disabled"))) }
  }
}

/// Sink persisting terminal worker/trigger failures into the summary error table.
pub trait ErrorSink {
  /// Records one terminal error entry.
  fn record_error(&self, rec: ErrorRecord) -> impl Future<Output = WorkerResult<()>>;
}
