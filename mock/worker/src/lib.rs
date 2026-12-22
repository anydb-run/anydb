//! Deny-all worker stubs: outbound sockets, SQL transactions and every host
//! capability are rejected, so an isolated test can wire the worker host
//! without IO.

use std::time::Duration;

use anydb_spi_worker::{
  ObjCall, ObjCallRes, SocketStream, SqlCallKind, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx,
  WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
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

/// Default host stub denying all external and storage capabilities for isolated tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWorkerHost;

impl WorkerHost for NoopWorkerHost {
  type Stream = NoopSocketStream;
  type Tx = NoopSqlTx;

  async fn fetch(
    &self,
    _req: WorkerReq,
    _timeout: Duration,
    _max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::EgressDenied(Box::from("fetch disabled")))
  }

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

  async fn sql(
    &self,
    _binding: &str,
    _kind: SqlCallKind,
    _stmt_li: &[SqlStmt],
  ) -> WorkerResult<Vec<SqlRes>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn sql_begin(&self, _binding: &str) -> WorkerResult<Self::Tx> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn obj(&self, _binding: &str, _call: ObjCall) -> WorkerResult<ObjCallRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }
}
