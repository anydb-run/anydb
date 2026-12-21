//! Per-core `!Send` host bridge stored in each `v8::Context` slot.

use std::rc::Rc;

use anydb_worker_spi::{
  ObjGetOpt, ObjGetRes, ObjInfo, ObjListOpt, ObjListRes, ObjPutOpt, SqlRes, SqlStmt, WorkerErr,
  WorkerReq, WorkerRes, WorkerResult,
};

/// SQL operation kind forwarded from D1-style `env.<BINDING>` calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlCallKind {
  /// Positional rows without column metadata (`.raw()`).
  Raw,
  /// Full rows, column names, and metadata (`.all()`).
  All,
  /// Metadata-only execution (`.run()`).
  Run,
  /// Raw SQL execution (`.exec()`).
  Exec,
  /// Atomic batch of statements (`.batch()`).
  Batch,
}

/// Object-storage operation forwarded from R2-style `env.<BUCKET>` calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjCall {
  /// Metadata lookup without body (`head`).
  Head {
    /// Relative key inside the bucket scope.
    key: Box<str>,
  },
  /// Object read with optional range and `onlyIf` (`get`).
  Get {
    /// Relative key inside the bucket scope.
    key: Box<str>,
    /// Range and ETag preconditions.
    opt: ObjGetOpt,
  },
  /// Object write with `Overwrite` or `IfAbsent` (`put`).
  Put {
    /// Relative key inside the bucket scope.
    key: Box<str>,
    /// Raw payload bytes.
    data: Vec<u8>,
    /// Put options.
    opt: ObjPutOpt,
  },
  /// Batch deletion returning removed count (`delete`).
  Delete {
    /// Relative keys to remove.
    key_li: Vec<Box<str>>,
  },
  /// Paginated prefix listing with delimiter folding (`list`).
  List {
    /// List options.
    opt: ObjListOpt,
  },
}

/// Result envelope returned by [`V8HostBridge::obj`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjCallRes {
  /// Response to `head`.
  Head(Option<ObjInfo>),
  /// Response to `get`.
  Get(ObjGetRes),
  /// Response to `put`.
  Put(Option<ObjInfo>),
  /// Response to `delete`.
  Deleted(usize),
  /// Response to `list`.
  List(ObjListRes),
}

/// Synchronous `!Send` bridge connecting V8 native callbacks to host capabilities.
pub trait V8HostBridge {
  /// Executes an outbound HTTP `fetch()` request.
  fn fetch(&self, req: WorkerReq) -> WorkerResult<WorkerRes>;

  /// Opens a TCP/TLS socket (`cloudflare:sockets::connect`) and performs a request/response exchange.
  fn connect(&self, host: &str, port: u16, tls: bool, send_data: &[u8]) -> WorkerResult<Vec<u8>>;

  /// Executes one or more D1-style in-process SQL statements against `binding`.
  fn sql(&self, binding: &str, kind: SqlCallKind, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>>;

  /// Executes one R2-style in-process object storage operation against `binding`.
  fn obj(&self, binding: &str, call: ObjCall) -> WorkerResult<ObjCallRes>;
}

/// Default bridge rejecting host capability calls for isolated pure JS/Wasm execution.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopHostBridge;

impl V8HostBridge for NoopHostBridge {
  fn fetch(&self, _req: WorkerReq) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::EgressDenied(Box::from("fetch disabled")))
  }

  fn connect(
    &self,
    _host: &str,
    _port: u16,
    _tls: bool,
    _send_data: &[u8],
  ) -> WorkerResult<Vec<u8>> {
    Err(WorkerErr::EgressDenied(Box::from("connect disabled")))
  }

  fn sql(
    &self,
    _binding: &str,
    _kind: SqlCallKind,
    _stmt_li: &[SqlStmt],
  ) -> WorkerResult<Vec<SqlRes>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  fn obj(&self, _binding: &str, _call: ObjCall) -> WorkerResult<ObjCallRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }
}

/// Wrapper stored inside `v8::Context::set_slot` so callbacks stay stateless.
pub struct HostSlot {
  /// Active host bridge for this context.
  pub bridge: Rc<dyn V8HostBridge>,
}
