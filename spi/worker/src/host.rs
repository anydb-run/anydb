//! Per-core `!Send` static-dispatch host capability traits for workers.

use std::{future::Future, slice, time::Duration};

use anydb_spi_obj::{ObjMeta, RangeSpec};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{Datum, OwnedDatum, SqlType, TenantId};

use crate::{
  email::{EmailBlobRef, OutboundEmailReq, OutboundEmailRes},
  error::{WorkerErr, WorkerResult},
  event::ErrorRecord,
  http::{WorkerReq, WorkerRes},
  obj::{
    ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjGetRes, ObjListExOpt, ObjListExRes, ObjListOpt,
    ObjListRes, ObjPutExOpt, ObjPutOpt, ObjRichMeta,
  },
  sql::{SqlColInfo, SqlFlatSink, SqlMeta, SqlRes, SqlRowSink, SqlStmt, SqlStmtRef},
  valkey::{ValkeyCmd, ValkeyValue},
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

  /// Writes object bytes honoring `PutCond` (R2 `put`).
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

  /// Reads extended metadata (`uploaded_ms`, `http_meta`, `custom_meta`) without payload bytes.
  fn head_ex(&self, key: &str) -> impl Future<Output = WorkerResult<Option<ObjRichMeta>>> {
    async move { Ok(self.head(key).await?.map(ObjRichMeta::from_meta)) }
  }

  /// Reads an object with extended R2 metadata (`Inline` or `Stream`).
  fn get_ex(&self, key: &str, opt: ObjGetOpt) -> impl Future<Output = WorkerResult<ObjGetExRes>> {
    async move {
      match self.get(key, opt).await? {
        ObjGetRes::NotFound => Ok(ObjGetExRes::NotFound),
        ObjGetRes::PreconditionFailed(meta) => Ok(ObjGetExRes::PreconditionFailed(
          ObjRichMeta::from_meta(meta),
        )),
        ObjGetRes::Body(body) => Ok(ObjGetExRes::Inline {
          meta: ObjRichMeta::from_meta(body.meta),
          range: body.range,
          data: body.data,
        }),
      }
    }
  }

  /// Reads an exact byte slice from `key` for chunked streaming responses.
  fn read_chunk(
    &self,
    key: &str,
    offset: u64,
    len: usize,
  ) -> impl Future<Output = WorkerResult<Vec<u8>>> {
    async move {
      let range_len = u32::try_from(len)
        .map_err(|_| WorkerErr::Obj(Box::from("read chunk length exceeds u32")))?;
      let range = RangeSpec {
        off: offset,
        len: range_len,
      };
      match self
        .get(
          key,
          ObjGetOpt {
            range: Some(range),
            only_if: None,
          },
        )
        .await?
      {
        ObjGetRes::Body(body) => Ok(body.data),
        ObjGetRes::NotFound => Err(WorkerErr::Obj(Box::from("object not found"))),
        ObjGetRes::PreconditionFailed(_) => Err(WorkerErr::Obj(Box::from("precondition failed"))),
      }
    }
  }

  /// Writes an object with extended R2 HTTP metadata and `onlyIf` preconditions.
  fn put_ex(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutExOpt,
  ) -> impl Future<Output = WorkerResult<Option<ObjRichMeta>>> {
    async move {
      let put_opt = ObjPutOpt {
        cond: opt.cond,
        content_type: opt.http_meta.content_type.clone(),
        custom_meta: opt.custom_meta.clone(),
      };
      Ok(self.put(key, data, put_opt).await?.map(|meta| ObjRichMeta {
        meta,
        uploaded_ms: 0,
        http_meta: opt.http_meta,
        custom_meta: opt.custom_meta,
      }))
    }
  }

  /// Streams an object upload from `src`, returning rich metadata once committed.
  fn put_stream<S: ObjChunkSource>(
    &self,
    key: &str,
    opt: ObjPutExOpt,
    src: &mut S,
  ) -> impl Future<Output = WorkerResult<Option<ObjRichMeta>>> {
    async move {
      let mut buf = Vec::new();
      loop {
        let chunk = src.next_chunk().await?;
        if chunk.is_empty() {
          break;
        }
        buf.extend_from_slice(&chunk);
      }
      self.put_ex(key, &buf, opt).await
    }
  }

  /// Lists objects with optional HTTP and custom metadata inclusion.
  fn list_ex(&self, opt: ObjListExOpt) -> impl Future<Output = WorkerResult<ObjListExRes>> {
    async move {
      let res = self.list(opt.base).await?;
      Ok(ObjListExRes {
        object_li: res
          .object_li
          .into_iter()
          .map(ObjRichMeta::from_meta)
          .collect(),
        delimited_prefix_li: res.delimited_prefix_li,
        truncated: res.truncated,
        cursor: res.cursor,
      })
    }
  }
}

/// Interactive in-process SQL transaction handle for D1-style `begin(tx => ...)`.
pub trait SqlTx {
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

  /// Executes a statement and returns columns, rows, and metadata (D1 `.all()`).
  fn query_all(&self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlRes>>;

  /// Executes a statement and returns metadata only (D1 `.run()` / `.exec()`).
  fn exec(&self, stmt: &SqlStmt) -> impl Future<Output = WorkerResult<SqlMeta>>;

  /// Executes a sequence of statements atomically as one batch (D1 `.batch()`).
  fn batch(&self, stmt_li: &[SqlStmt]) -> impl Future<Output = WorkerResult<Vec<SqlRes>>>;

  /// Begins an interactive transaction (extension for `ops/cf` `pgTx`).
  fn begin_tx(&self) -> impl Future<Output = WorkerResult<Self::Tx>>;

  /// Executes `stmt` and streams columns, rows, and metadata into `sink` with minimal allocation.
  fn query_into<S: SqlRowSink>(
    &self,
    stmt: &SqlStmt,
    sink: &mut S,
  ) -> impl Future<Output = WorkerResult<()>> {
    async move {
      let res = self.query_all(stmt).await?;
      let cols: Vec<SqlColInfo<'_>> = res
        .col_li
        .iter()
        .map(|name| SqlColInfo { name, type_oid: 0 })
        .collect();
      sink.on_columns(&cols)?;
      for row in &res.row_li {
        sink.on_row(row)?;
      }
      sink.on_meta(res.meta)?;
      Ok(())
    }
  }

  /// Executes `stmt_li` atomically as one batch and streams each statement into `sink`.
  fn batch_into<S: SqlRowSink>(
    &self,
    stmt_li: &[SqlStmt],
    sink: &mut S,
  ) -> impl Future<Output = WorkerResult<()>> {
    async move {
      let res_li = self.batch(stmt_li).await?;
      for res in &res_li {
        let cols: Vec<SqlColInfo<'_>> = res
          .col_li
          .iter()
          .map(|name| SqlColInfo { name, type_oid: 0 })
          .collect();
        sink.on_columns(&cols)?;
        for row in &res.row_li {
          sink.on_row(row)?;
        }
        sink.on_meta(res.meta)?;
      }
      Ok(())
    }
  }

  /// Executes one borrowed statement and writes results straight into a flat sink.
  fn query_flat_into<S: SqlFlatSink>(
    &self,
    stmt: &SqlStmtRef<'_>,
    keep_row: bool,
    sink: &mut S,
  ) -> impl Future<Output = WorkerResult<()>> {
    async move {
      let owned = SqlStmt {
        sql: Box::from(stmt.sql),
        param_li: stmt.param_li.iter().map(Datum::to_owned).collect(),
      };
      if !keep_row {
        let meta = self.exec(&owned).await?;
        sink.begin_stmt(&[])?;
        return sink.end_stmt(meta);
      }
      let res = self.query_all(&owned).await?;
      let first_row = res.row_li.first();
      let cols: Vec<(&str, SqlType)> = res
        .col_li
        .iter()
        .enumerate()
        .map(|(idx, name)| {
          let ty = first_row
            .and_then(|row| row.get(idx))
            .and_then(OwnedDatum::sql_type)
            .unwrap_or(SqlType::Unknown);
          (name.as_ref(), ty)
        })
        .collect();
      sink.begin_stmt(&cols)?;
      let mut datum_buf = Vec::with_capacity(cols.len());
      for row in &res.row_li {
        datum_buf.clear();
        for cell in row {
          datum_buf.push(cell.as_datum());
        }
        sink.push_datum_row(&datum_buf)?;
      }
      sink.end_stmt(res.meta)
    }
  }

  /// Executes a batch of borrowed statements and streams each statement into `sink`.
  fn batch_flat_into<S: SqlFlatSink>(
    &self,
    stmt_li: &[SqlStmtRef<'_>],
    sink: &mut S,
  ) -> impl Future<Output = WorkerResult<()>> {
    async move {
      let owned_li: Vec<SqlStmt> = stmt_li
        .iter()
        .map(|stmt| SqlStmt {
          sql: Box::from(stmt.sql),
          param_li: stmt.param_li.iter().map(Datum::to_owned).collect(),
        })
        .collect();
      let res_li = self.batch(&owned_li).await?;
      let mut datum_buf = Vec::new();
      for res in &res_li {
        let first_row = res.row_li.first();
        let cols: Vec<(&str, SqlType)> = res
          .col_li
          .iter()
          .enumerate()
          .map(|(idx, name)| {
            let ty = first_row
              .and_then(|row| row.get(idx))
              .and_then(OwnedDatum::sql_type)
              .unwrap_or(SqlType::Unknown);
            (name.as_ref(), ty)
          })
          .collect();
        sink.begin_stmt(&cols)?;
        for row in &res.row_li {
          datum_buf.clear();
          for cell in row {
            datum_buf.push(cell.as_datum());
          }
          sink.push_datum_row(&datum_buf)?;
        }
        sink.end_stmt(res.meta)?;
      }
      Ok(())
    }
  }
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
    tenant_id: TenantId,
    address: &str,
  ) -> impl Future<Output = WorkerResult<u64>>;
}

/// Sink persisting terminal worker/trigger failures into the summary error table.
pub trait ErrorSink {
  /// Records one terminal error entry.
  fn record_error(&self, rec: ErrorRecord) -> impl Future<Output = WorkerResult<()>>;
}

/// Standalone in-process Valkey capability injected into workers declaring `env.<VALKEY>`.
pub trait ValkeyHost {
  /// Executes one Valkey command under `binding` and returns its structured reply.
  fn valkey_exec(
    &self,
    binding: &str,
    cmd: &ValkeyCmd,
  ) -> impl Future<Output = WorkerResult<ValkeyValue>>;

  /// Executes a batch of Valkey commands in order under `binding`, returning one reply per command.
  fn valkey_pipeline(
    &self,
    binding: &str,
    cmd_li: &[ValkeyCmd],
  ) -> impl Future<Output = WorkerResult<Vec<ValkeyValue>>>;

  /// Executes a binary-framed Valkey request and streams `TAG_*` binary replies into `out`.
  fn valkey_exec_raw_into(
    &self,
    binding: &str,
    req_frame: &[u8],
    out: &mut Vec<u8>,
  ) -> impl Future<Output = WorkerResult<()>> {
    async move {
      let cmds = decode_valkey_raw_cmds(req_frame)?;
      if cmds.len() == 1 {
        let reply = self.valkey_exec(binding, &cmds[0]).await?;
        encode_valkey_raw_replies(out, slice::from_ref(&reply))
      } else {
        let replies = self.valkey_pipeline(binding, &cmds).await?;
        encode_valkey_raw_replies(out, &replies)
      }
    }
  }
}

const VALKEY_MAX_CMDS: usize = 4096;
const VALKEY_MAX_ARGS: usize = 4096;
const VALKEY_MAX_DEPTH: usize = 32;
const MAX_VALKEY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

const VALKEY_TAG_NULL: u8 = 0;
const VALKEY_TAG_BOOL_FALSE: u8 = 1;
const VALKEY_TAG_BOOL_TRUE: u8 = 2;
const VALKEY_TAG_INT: u8 = 3;
const VALKEY_TAG_DOUBLE: u8 = 4;
const VALKEY_TAG_SIMPLE: u8 = 5;
const VALKEY_TAG_BULK: u8 = 6;
const VALKEY_TAG_ERROR: u8 = 7;
const VALKEY_TAG_ARRAY: u8 = 8;
const VALKEY_TAG_MAP: u8 = 9;
const VALKEY_TAG_NULL_ARRAY: u8 = 10;

fn read_raw_u32_le(buf: &[u8], pos: &mut usize) -> WorkerResult<u32> {
  let end = pos
    .checked_add(4)
    .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
  let slice = buf
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Db(Box::from("truncated valkey request frame")))?;
  *pos = end;
  let arr: [u8; 4] = slice
    .try_into()
    .map_err(|_| WorkerErr::Db(Box::from("invalid u32 in valkey frame")))?;
  Ok(u32::from_le_bytes(arr))
}

fn read_raw_len_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> WorkerResult<&'a [u8]> {
  let len = usize::try_from(read_raw_u32_le(buf, pos)?)
    .map_err(|_| WorkerErr::Db(Box::from("valkey arg length exceeds usize")))?;
  let end = pos
    .checked_add(len)
    .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
  let slice = buf
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Db(Box::from("truncated valkey arg bytes")))?;
  *pos = end;
  Ok(slice)
}

fn decode_valkey_raw_cmds(buf: &[u8]) -> WorkerResult<Vec<ValkeyCmd>> {
  let mut pos = 0;
  let cmd_cnt = usize::try_from(read_raw_u32_le(buf, &mut pos)?)
    .map_err(|_| WorkerErr::Db(Box::from("valkey command batch count out of range")))?;
  if cmd_cnt == 0 || cmd_cnt > VALKEY_MAX_CMDS {
    return Err(WorkerErr::Db(Box::from(
      "valkey command batch count out of range",
    )));
  }
  let mut cmds = Vec::with_capacity(cmd_cnt);
  for _ in 0..cmd_cnt {
    let argc = usize::try_from(read_raw_u32_le(buf, &mut pos)?)
      .map_err(|_| WorkerErr::Db(Box::from("valkey argument count out of range")))?;
    if argc == 0 || argc > VALKEY_MAX_ARGS {
      return Err(WorkerErr::Db(Box::from(
        "valkey argument count out of range",
      )));
    }
    let mut arg_li = Vec::with_capacity(argc);
    for arg_idx in 0..argc {
      let bytes = read_raw_len_bytes(buf, &mut pos)?;
      if arg_idx == 0 && bytes.is_empty() {
        return Err(WorkerErr::Db(Box::from("empty valkey command name")));
      }
      arg_li.push(bytes.to_vec());
    }
    cmds.push(ValkeyCmd::new(arg_li));
  }
  if pos != buf.len() {
    return Err(WorkerErr::Db(Box::from(
      "trailing bytes in valkey request frame",
    )));
  }
  Ok(cmds)
}

fn ensure_valkey_out_cap(out: &[u8], add: usize) -> WorkerResult<()> {
  match out.len().checked_add(add) {
    Some(total) if total <= MAX_VALKEY_OUTPUT_BYTES => Ok(()),
    _ => Err(WorkerErr::BodyTooLarge {
      limit: MAX_VALKEY_OUTPUT_BYTES,
    }),
  }
}

fn write_raw_tagged_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) -> WorkerResult<()> {
  let len = u32::try_from(bytes.len())
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply length exceeds u32")))?;
  ensure_valkey_out_cap(out, 5_usize.saturating_add(bytes.len()))?;
  out.push(tag);
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

fn encode_valkey_raw_value(out: &mut Vec<u8>, val: &ValkeyValue, depth: usize) -> WorkerResult<()> {
  if depth > VALKEY_MAX_DEPTH {
    return Err(WorkerErr::Db(Box::from(
      "valkey reply exceeds max nesting depth",
    )));
  }
  match val {
    ValkeyValue::Null => {
      ensure_valkey_out_cap(out, 1)?;
      out.push(VALKEY_TAG_NULL);
    }
    ValkeyValue::NullArray => {
      ensure_valkey_out_cap(out, 1)?;
      out.push(VALKEY_TAG_NULL_ARRAY);
    }
    ValkeyValue::Bool(false) => {
      ensure_valkey_out_cap(out, 1)?;
      out.push(VALKEY_TAG_BOOL_FALSE);
    }
    ValkeyValue::Bool(true) => {
      ensure_valkey_out_cap(out, 1)?;
      out.push(VALKEY_TAG_BOOL_TRUE);
    }
    ValkeyValue::Integer(v) => {
      ensure_valkey_out_cap(out, 9)?;
      out.push(VALKEY_TAG_INT);
      out.extend_from_slice(&v.to_le_bytes());
    }
    ValkeyValue::Double(v) => {
      ensure_valkey_out_cap(out, 9)?;
      out.push(VALKEY_TAG_DOUBLE);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    ValkeyValue::Simple(bytes) => write_raw_tagged_bytes(out, VALKEY_TAG_SIMPLE, bytes)?,
    ValkeyValue::Bulk(bytes) => write_raw_tagged_bytes(out, VALKEY_TAG_BULK, bytes)?,
    ValkeyValue::Error(bytes) => write_raw_tagged_bytes(out, VALKEY_TAG_ERROR, bytes)?,
    ValkeyValue::Array(items) | ValkeyValue::Set(items) => {
      let count = u32::try_from(items.len())
        .map_err(|_| WorkerErr::Db(Box::from("valkey array exceeds u32")))?;
      ensure_valkey_out_cap(out, 5)?;
      out.push(VALKEY_TAG_ARRAY);
      out.extend_from_slice(&count.to_le_bytes());
      for item in items {
        encode_valkey_raw_value(out, item, depth + 1)?;
      }
    }
    ValkeyValue::Map(pairs) => {
      let count = u32::try_from(pairs.len())
        .map_err(|_| WorkerErr::Db(Box::from("valkey map exceeds u32")))?;
      ensure_valkey_out_cap(out, 5)?;
      out.push(VALKEY_TAG_MAP);
      out.extend_from_slice(&count.to_le_bytes());
      for (k, v) in pairs {
        encode_valkey_raw_value(out, k, depth + 1)?;
        encode_valkey_raw_value(out, v, depth + 1)?;
      }
    }
  }
  Ok(())
}

fn encode_valkey_raw_replies(out: &mut Vec<u8>, replies: &[ValkeyValue]) -> WorkerResult<()> {
  out.clear();
  let count = u32::try_from(replies.len())
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply count exceeds u32")))?;
  if let Err(err) = ensure_valkey_out_cap(out, 4) {
    out.clear();
    return Err(err);
  }
  out.extend_from_slice(&count.to_le_bytes());
  for reply in replies {
    if let Err(err) = encode_valkey_raw_value(out, reply, 0) {
      out.clear();
      return Err(err);
    }
  }
  Ok(())
}
