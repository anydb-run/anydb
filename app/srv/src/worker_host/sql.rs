//! Structured parameter binding, session pooling, and zero-copy `FlatRowSet` streaming.

use core::{any::Any, cell::RefCell, fmt::Display, mem::take, str::from_utf8};
use std::{
  io::Write as _,
  rc::{Rc, Weak},
  time::Instant,
};

use anydb_base::{Oid, OidMap, SqlDiag};
use anydb_pg_engine::{BindParam, EngineCtx, SessionHandle, decode_pg_bytea_text};
use anydb_pg_proto::{ExecOutput, FLAT_NULL_START, FieldDescription, TransactionStatus};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::{Datum, EngineId, OwnedDatum, SqlType};
use anydb_spi_worker::{
  BindingScope, SqlFlatSink, SqlHost, SqlMeta, SqlRes, SqlStmt, SqlStmtRef, SqlTx, WorkerErr,
  WorkerResult,
};
use anydb_tenant::TenantPlane;
use hio_exec::{JoinHandle, try_spawn_local};
use ihash::{HashMap, HashMapExt};

use super::gate::{CommitTicket, HostOpGate, HostOpGuard, ScopedBindingGate};

const STACK_BIND_CAP: usize = 16;
const MAX_CACHED_SESSIONS: usize = 8;

type CachedSession<B, P> = (Rc<EngineCtx<B, P>>, bool, SessionHandle<B, P>);
type SessionPool<B, P> = Vec<CachedSession<B, P>>;

thread_local! {
  static SESSION_POOLS: RefCell<HashMap<usize, Box<dyn Any>>> = RefCell::new(HashMap::new());
  static SCOPED_GATES: RefCell<HashMap<usize, Box<dyn Any>>> = RefCell::new(HashMap::new());
}

/// Drops all cached SQL sessions associated with `gate_key`.
pub(super) fn clear_session_pool(gate_key: usize) {
  let _ = SESSION_POOLS.try_with(|p| p.try_borrow_mut().ok().map(|mut m| m.remove(&gate_key)));
}

fn drop_pool(gate: &Rc<HostOpGate>) {
  if Rc::strong_count(gate) == 1 {
    clear_session_pool(Rc::as_ptr(gate) as usize);
  }
}

/// Binds a per-core [`ScopedBindingGate`] to its [`HostOpGate`] key for policy and metering.
pub(super) fn register_scoped_gate<B: KvStore + Clone + 'static>(gate: &Rc<ScopedBindingGate<B>>) {
  let (k, w) = (Rc::as_ptr(gate.op_gate()) as usize, Rc::downgrade(gate));
  let _ = SCOPED_GATES.try_with(|g| {
    g.try_borrow_mut()
      .ok()
      .map(|mut m| m.insert(k, Box::new(w)))
  });
}

fn take_scoped_gate<B: KvStore + Clone + 'static>(
  gate: &Rc<HostOpGate>,
) -> Option<Rc<ScopedBindingGate<B>>> {
  let k = Rc::as_ptr(gate) as usize;
  SCOPED_GATES
    .try_with(|g| {
      g.try_borrow_mut()
        .ok()?
        .get(&k)?
        .downcast_ref::<Weak<ScopedBindingGate<B>>>()?
        .upgrade()
    })
    .ok()
    .flatten()
}

fn id_key(id: &SessionIdentity) -> (u64, u64, u64) {
  (id.tenant_id.get(), id.db_id.get(), id.principal_id.get())
}

fn take_pooled_session<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  gate: &Rc<HostOpGate>,
  engine: &Rc<EngineCtx<B, P>>,
  id: &SessionIdentity,
  ro: bool,
) -> Option<SessionHandle<B, P>> {
  let (gk, k) = (Rc::as_ptr(gate) as usize, id_key(id));
  SESSION_POOLS
    .try_with(|p| {
      let mut m = p.try_borrow_mut().ok()?;
      let pool = m.get_mut(&gk)?.downcast_mut::<SessionPool<B, P>>()?;
      let pos = pool
        .iter()
        .position(|e| Rc::ptr_eq(&e.0, engine) && e.1 == ro && id_key(e.2.auth()) == k)?;
      Some(pool.swap_remove(pos).2)
    })
    .ok()
    .flatten()
}

fn return_pooled_session<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  gate: &Rc<HostOpGate>,
  engine: &Rc<EngineCtx<B, P>>,
  ro: bool,
  mut session: SessionHandle<B, P>,
) {
  if Rc::strong_count(gate) <= 1 || session.txn_status() != TransactionStatus::Idle {
    return;
  }
  session.set_host_batch(false);
  session.set_trigger_ctx(TriggerCtx::new(0));
  let gk = Rc::as_ptr(gate) as usize;
  let _ = SESSION_POOLS.try_with(|p| {
    let Ok(mut m) = p.try_borrow_mut() else {
      return;
    };
    let entry = m
      .entry(gk)
      .or_insert_with(|| Box::new(SessionPool::<B, P>::new()));
    if let Some(pool) = entry.downcast_mut::<SessionPool<B, P>>() {
      if pool.len() >= MAX_CACHED_SESSIONS {
        pool.remove(0);
      }
      pool.push((Rc::clone(engine), ro, session));
    }
  });
}

enum ScopeLease<B: KvStore + Clone + 'static> {
  Ticket(Rc<ScopedBindingGate<B>>, CommitTicket),
  Guard { _guard: HostOpGuard },
}

impl<B: KvStore + Clone + 'static> ScopeLease<B> {
  fn meter(&self, count: u64, bytes: u64) {
    if let Self::Ticket(gate, ticket) = self {
      ticket.meter(gate, count, bytes);
    }
  }
}

// Armed while COMMIT is in flight: cancelling records unknown commit outcome.
struct CancelTicket<'a>(&'a HostOpGate, bool);

impl Drop for CancelTicket<'_> {
  fn drop(&mut self) {
    if self.1 {
      self.0.mark_commit_unknown();
    }
  }
}

#[inline]
fn db_err(msg: &str) -> WorkerErr {
  WorkerErr::Db(Box::from(msg))
}

enum PSlice<'a> {
  Null,
  Ref(&'a [u8]),
  Buf(usize, usize),
}

struct EncodedParams<'a> {
  buf: Vec<u8>,
  spec_li: Vec<(Oid, bool, PSlice<'a>)>,
}

fn push_float(buf: &mut Vec<u8>, val: f64, ty: SqlType) -> SqlType {
  match (val.is_nan(), val == f64::INFINITY, val == f64::NEG_INFINITY) {
    (true, ..) => buf.extend_from_slice(b"NaN"),
    (_, true, _) => buf.extend_from_slice(b"Infinity"),
    (_, _, true) => buf.extend_from_slice(b"-Infinity"),
    _ => drop(write!(buf, "{val}")),
  }
  ty
}

fn push_disp(buf: &mut Vec<u8>, ty: SqlType, val: impl Display) -> SqlType {
  drop(write!(buf, "{val}"));
  ty
}

fn encode_datum_iter<'a>(
  cap: usize,
  iter: impl Iterator<Item = Datum<'a>>,
) -> WorkerResult<EncodedParams<'a>> {
  let mut buf = Vec::new();
  let mut spec_li = Vec::with_capacity(cap);
  for value in iter {
    let item = match value {
      Datum::Null => (Oid::new(0), false, PSlice::Null),
      Datum::Bool(v) => (
        OidMap::oid(SqlType::Bool),
        false,
        PSlice::Ref(if v { b"t" } else { b"f" }),
      ),
      Datum::Text(v) if !v.contains('\0') => {
        (OidMap::oid(SqlType::Text), false, PSlice::Ref(v.as_bytes()))
      }
      Datum::Text(_) => return Err(db_err("NUL byte in SQL string parameter")),
      Datum::Bytea(b) => (OidMap::oid(SqlType::Bytea), true, PSlice::Ref(b)),
      other => {
        let start = buf.len();
        let ty = match other {
          Datum::Int1(v) => push_disp(&mut buf, SqlType::Int2, v),
          Datum::Int2(v) => push_disp(&mut buf, SqlType::Int2, v),
          Datum::Int4(v) => push_disp(&mut buf, SqlType::Int4, v),
          Datum::Int8(v) => push_disp(&mut buf, SqlType::Int8, v),
          Datum::Uint1(v) => push_disp(&mut buf, SqlType::Int2, v),
          Datum::Uint2(v) => push_disp(&mut buf, SqlType::Int4, v),
          Datum::Uint4(v) => push_disp(&mut buf, SqlType::Int8, v),
          Datum::Uint8(v) if i64::try_from(v).is_ok() => push_disp(&mut buf, SqlType::Int8, v),
          Datum::Uint8(v) => push_disp(&mut buf, SqlType::Numeric, v),
          Datum::Int128(v) => push_disp(&mut buf, SqlType::Numeric, v.get()),
          Datum::Uint128(v) => push_disp(&mut buf, SqlType::Numeric, v.get()),
          Datum::Oid(v) => push_disp(&mut buf, SqlType::Oid, v),
          Datum::Float4(v) => push_float(&mut buf, f64::from(v), SqlType::Float4),
          Datum::Float8(v) => push_float(&mut buf, v, SqlType::Float8),
          _ => return Err(db_err("unsupported Datum variant for worker SQL binding")),
        };
        (OidMap::oid(ty), false, PSlice::Buf(start, buf.len()))
      }
    };
    spec_li.push(item);
  }
  Ok(EncodedParams { buf, spec_li })
}

fn encode_stmt(stmt: &SqlStmt) -> WorkerResult<EncodedParams<'_>> {
  encode_datum_iter(
    stmt.param_li.len(),
    stmt.param_li.iter().map(OwnedDatum::as_datum),
  )
}

#[inline]
fn sql_diag_err(diag: Box<SqlDiag>) -> WorkerErr {
  WorkerErr::Db(format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn decode_cell(ty: SqlType, cell: Option<&[u8]>) -> WorkerResult<OwnedDatum> {
  let Some(bytes) = cell else {
    return Ok(OwnedDatum::Null);
  };
  if ty == SqlType::Bytea {
    return Ok(OwnedDatum::Bytea(
      decode_pg_bytea_text(bytes)
        .map_err(sql_diag_err)?
        .into_boxed_slice(),
    ));
  }
  let text = from_utf8(bytes).map_err(|_| db_err("invalid UTF-8 in SQL column"))?;
  match ty {
    SqlType::Bool => match text {
      "t" | "true" | "1" => Ok(OwnedDatum::Bool(true)),
      "f" | "false" | "0" => Ok(OwnedDatum::Bool(false)),
      _ => Err(WorkerErr::Db(
        format!("invalid boolean cell `{text}`").into(),
      )),
    },
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Oid => text
      .parse()
      .map(OwnedDatum::Int8)
      .map_err(|e| WorkerErr::Db(format!("invalid int `{text}`: {e}").into())),
    SqlType::Float4 | SqlType::Float8 => text
      .parse()
      .map(OwnedDatum::Float8)
      .map_err(|e| WorkerErr::Db(format!("invalid float `{text}`: {e}").into())),
    _ => Ok(OwnedDatum::Text(Box::from(text))),
  }
}

/// Decodes typed SQL result rows using exact per-column `Oid` metadata.
pub fn decode_rows(
  col_oid_li: &[Oid],
  row_li: &[Vec<Option<Vec<u8>>>],
) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
  row_li
    .iter()
    .map(|row| {
      if row.len() != col_oid_li.len() {
        return Err(col_count_err(col_oid_li.len(), row.len()));
      }
      col_oid_li
        .iter()
        .zip(row)
        .map(|(&oid, c)| {
          decode_cell(
            OidMap::from_oid(oid).unwrap_or(SqlType::Unknown),
            c.as_deref(),
          )
        })
        .collect()
    })
    .collect()
}

#[inline]
fn changes_from_tag(tag: &str) -> u64 {
  tag
    .rsplit(' ')
    .next()
    .and_then(|v| v.parse().ok())
    .unwrap_or(0)
}

fn col_count_err(expected: usize, got: usize) -> WorkerErr {
  WorkerErr::Db(
    format!("SQL row column count mismatch: expected {expected} cols, got {got} cells").into(),
  )
}

#[derive(Default)]
struct SqlFlatResSink {
  out: Vec<SqlRes>,
  cur: SqlRes,
  batch: bool,
}

impl SqlFlatSink for SqlFlatResSink {
  fn begin_stmt(&mut self, col_li: &[(&str, SqlType)]) -> WorkerResult<()> {
    if self.batch {
      self.cur = SqlRes::default();
    }
    self
      .cur
      .col_li
      .extend(col_li.iter().map(|&(n, _)| Box::from(n)));
    Ok(())
  }

  fn push_flat_row(
    &mut self,
    buf: &[u8],
    spans: &[(u32, u32)],
    tys: &[SqlType],
  ) -> WorkerResult<()> {
    if spans.len() != tys.len() {
      return Err(col_count_err(tys.len(), spans.len()));
    }
    let mut row = Vec::with_capacity(spans.len());
    for (&(p, l), &ty) in spans.iter().zip(tys) {
      let s = p as usize;
      let err = || db_err("flat row span out of bounds");
      let cell = if p == FLAT_NULL_START {
        None
      } else {
        Some(buf.get(s..s.saturating_add(l as usize)).ok_or_else(err)?)
      };
      row.push(decode_cell(ty, cell)?);
    }
    self.cur.row_li.push(row);
    Ok(())
  }

  fn push_slice_row(&mut self, cells: &[Option<&[u8]>], tys: &[SqlType]) -> WorkerResult<()> {
    if cells.len() != tys.len() {
      return Err(col_count_err(tys.len(), cells.len()));
    }
    let row = cells
      .iter()
      .zip(tys)
      .map(|(&c, &t)| decode_cell(t, c))
      .collect::<WorkerResult<Vec<_>>>()?;
    self.cur.row_li.push(row);
    Ok(())
  }

  fn push_datum_row(&mut self, row: &[Datum<'_>]) -> WorkerResult<()> {
    self
      .cur
      .row_li
      .push(row.iter().map(Datum::to_owned).collect());
    Ok(())
  }

  fn end_stmt(&mut self, meta: SqlMeta) -> WorkerResult<()> {
    self.cur.meta = meta;
    if self.batch {
      self.out.push(take(&mut self.cur));
    }
    Ok(())
  }
}

fn ensure_cols<S: SqlFlatSink>(
  sink: &mut S,
  tys: &mut Vec<SqlType>,
  sent: &mut bool,
  cols: &[FieldDescription<'_>],
  fb: &[(String, Oid)],
) -> WorkerResult<()> {
  if *sent {
    return Ok(());
  }
  *sent = true;
  tys.clear();
  let mut dst = Vec::with_capacity(if cols.is_empty() {
    fb.len()
  } else {
    cols.len()
  });
  let mut push = |n, oid| {
    let ty = OidMap::from_oid(oid).unwrap_or(SqlType::Unknown);
    tys.push(ty);
    dst.push((n, ty));
  };
  if cols.is_empty() {
    fb.iter().for_each(|(n, o)| push(n.as_str(), *o));
  } else {
    cols.iter().for_each(|c| push(c.name, c.type_oid));
  }
  sink.begin_stmt(&dst)
}

async fn stream_flat_stmt_on_session<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: SqlFlatSink,
>(
  session: &mut SessionHandle<B, P>,
  sql: &str,
  encoded: EncodedParams<'_>,
  keep_row: bool,
  sink: &mut S,
) -> WorkerResult<(SqlMeta, u64)> {
  let empty = BindParam {
    oid: Oid::new(0),
    binary: false,
    val: None,
  };
  let (mut stack, mut heap) = ([empty; STACK_BIND_CAP], Vec::new());
  let n = encoded.spec_li.len();
  let bind_li = if n <= STACK_BIND_CAP {
    &mut stack[..n]
  } else {
    heap.resize(n, empty);
    &mut heap[..]
  };
  for (dst, &(oid, binary, ref slice)) in bind_li.iter_mut().zip(&encoded.spec_li) {
    let val = match *slice {
      PSlice::Null => None,
      PSlice::Ref(b) => Some(b),
      PSlice::Buf(s, e) => Some(&encoded.buf[s..e]),
    };
    *dst = BindParam { oid, binary, val };
  }
  let started = Instant::now();
  let (mut tys, mut sent, mut changes, mut res_bytes) = (Vec::new(), false, 0_u64, 0_u64);
  session
    .execute_params_flat_with(sql, bind_li, keep_row, |out, fb| {
      match out {
        ExecOutput::FlatRowSet(b) => {
          if keep_row {
            ensure_cols(sink, &mut tys, &mut sent, &b.col_li, fb)?;
            res_bytes = res_bytes.saturating_add(b.flat_buf.len() as u64);
            for r in 0..b.row_cnt {
              let sp = b
                .row_spans(r)
                .ok_or_else(|| db_err("flat row span out of bounds"))?;
              sink.push_flat_row(b.flat_buf, sp, &tys)?;
            }
          }
          changes = changes_from_tag(&b.cmd_tag);
        }
        ExecOutput::RowSet(b) => {
          if keep_row {
            ensure_cols(sink, &mut tys, &mut sent, &b.col_li, fb)?;
            for row in &b.row_li {
              res_bytes =
                res_bytes.saturating_add(row.iter().flatten().map(|c| c.len() as u64).sum());
              sink.push_slice_row(row, &tys)?;
            }
          }
          changes = changes_from_tag(&b.cmd_tag);
        }
        ExecOutput::Command { cmd_tag } => {
          if keep_row {
            ensure_cols(sink, &mut tys, &mut sent, &[], fb)?;
          }
          changes = changes_from_tag(&cmd_tag);
        }
        ExecOutput::CopyIn { .. } | ExecOutput::CopyOut(_) => {}
      }
      Ok::<(), WorkerErr>(())
    })
    .await
    .map_err(sql_diag_err)??;
  if !sent {
    sink.begin_stmt(&[])?;
  }
  let dur = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
  let meta = SqlMeta {
    duration_us: dur,
    changes,
    last_row_id: None,
  };
  sink.end_stmt(meta)?;
  Ok((
    meta,
    res_bytes.saturating_add((sql.len() + encoded.buf.len()) as u64),
  ))
}

/// Transaction handle over one pinned embedded SQL session.
pub struct ServerSqlTx<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static = TenantPlane<B>> {
  engine: Rc<EngineCtx<B, P>>,
  read_only: bool,
  session: Option<SessionHandle<B, P>>,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Drop for ServerSqlTx<B, P> {
  fn drop(&mut self) {
    drop_pool(&self.op_gate);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ServerSqlTx<B, P> {
  fn session_mut(&mut self) -> WorkerResult<&mut SessionHandle<B, P>> {
    self
      .session
      .as_mut()
      .ok_or_else(|| WorkerErr::InvalidState(Box::from("SQL tx closed")))
  }

  async fn commit_session(mut self) -> WorkerResult<()> {
    let mut session = self
      .session
      .take()
      .ok_or_else(|| WorkerErr::InvalidState(Box::from("SQL tx closed")))?;
    session.set_host_batch(false);
    let mut ticket = CancelTicket(&self.op_gate, true);
    let out = session.execute("COMMIT").await;
    ticket.1 = false;
    // PostgreSQL reports a failed transaction's COMMIT as a successful ROLLBACK.
    if out.map_err(sql_diag_err)?.tag != "COMMIT" {
      return Err(db_err("transaction was not committed"));
    }
    return_pooled_session(&self.op_gate, &self.engine, self.read_only, session);
    Ok(())
  }

  async fn rollback_session(&mut self) -> WorkerResult<()> {
    let s = self.session_mut()?;
    s.set_host_batch(false);
    s.execute("ROLLBACK")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }

  async fn exec_stmt(&mut self, stmt: &SqlStmt, keep_row: bool) -> WorkerResult<SqlRes> {
    let _g = HostOpGuard::enter(&self.op_gate);
    let mut sink = SqlFlatResSink::default();
    let enc = encode_stmt(stmt)?;
    stream_flat_stmt_on_session(self.session_mut()?, &stmt.sql, enc, keep_row, &mut sink).await?;
    Ok(sink.cur)
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SqlTx for ServerSqlTx<B, P> {
  async fn query_all(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    self.exec_stmt(stmt, true).await
  }
  async fn exec(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(self.exec_stmt(stmt, false).await?.meta)
  }
  async fn commit(self) -> WorkerResult<()> {
    let _g = HostOpGuard::enter(&self.op_gate);
    self.commit_session().await
  }
  async fn rollback(mut self) -> WorkerResult<()> {
    let _g = HostOpGuard::enter(&self.op_gate);
    self.rollback_session().await
  }
}

// A cancelled batch cannot await ROLLBACK in its caller; keep the drain gate held.
struct BatchGuard<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  Option<ServerSqlTx<B, P>>,
);

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> BatchGuard<B, P> {
  fn start_rollback(&mut self) -> Option<JoinHandle<()>> {
    let mut tx = self.0.take()?;
    let guard = HostOpGuard::enter(&tx.op_gate);
    try_spawn_local(async move {
      let _guard = guard;
      if let Err(err) = tx.rollback_session().await {
        log::warn!("worker SQL rollback failed: {err}");
      }
    })
    .ok()
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Drop for BatchGuard<B, P> {
  fn drop(&mut self) {
    if let Some(h) = self.start_rollback() {
      h.detach();
    }
  }
}

/// Per-binding SQL handle returned by `ServerWorkerHost::sql_binding`.
pub struct ServerSqlBinding<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static = TenantPlane<B>,
> {
  /// Backing PostgreSQL engine context.
  pub engine: Rc<EngineCtx<B, P>>,
  /// Authenticated tenant/database identity bound to this handle.
  pub identity: SessionIdentity,
  /// Whether mutations are rejected at the host and SQL session layer.
  pub read_only: bool,
  /// Shared per-core drain and commit-unknown gate.
  pub op_gate: Rc<HostOpGate>,
  /// Causal trigger context propagated to nested SQL triggers.
  pub trigger_ctx: TriggerCtx,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Drop for ServerSqlBinding<B, P> {
  fn drop(&mut self) {
    drop_pool(&self.op_gate);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ServerSqlBinding<B, P> {
  async fn open_session(&self) -> WorkerResult<(ScopeLease<B>, SessionHandle<B, P>)> {
    let id = &self.identity;
    let (lease, ctx) = match take_scoped_gate::<B>(&self.op_gate) {
      Some(gate) => {
        let scope = BindingScope::new(id.db_name.clone(), id.tenant_id, self.read_only);
        let ticket = gate.enter_scope(&scope, EngineId::PG, false).await?;
        let tc = ticket.trigger_ctx();
        let c = if tc.trace_id != 0 {
          tc
        } else {
          self.trigger_ctx
        };
        (ScopeLease::Ticket(gate, ticket), c)
      }
      None => (
        ScopeLease::Guard {
          _guard: HostOpGuard::enter(&self.op_gate),
        },
        self.trigger_ctx,
      ),
    };
    let mut s = take_pooled_session(&self.op_gate, &self.engine, id, self.read_only)
      .unwrap_or_else(|| {
        SessionHandle::for_worker(Rc::clone(&self.engine), id.clone(), self.read_only)
      });
    s.set_trigger_ctx(ctx);
    Ok((lease, s))
  }

  async fn begin_session(&self) -> WorkerResult<(ScopeLease<B>, ServerSqlTx<B, P>)> {
    let (lease, mut s) = self.open_session().await?;
    let cmd = if self.read_only {
      "BEGIN READ ONLY"
    } else {
      "BEGIN"
    };
    s.execute(cmd).await.map_err(sql_diag_err)?;
    let tx = ServerSqlTx {
      engine: Rc::clone(&self.engine),
      read_only: self.read_only,
      session: Some(s),
      op_gate: Rc::clone(&self.op_gate),
    };
    Ok((lease, tx))
  }

  async fn run_autocommit<S: SqlFlatSink>(
    &self,
    sql: &str,
    encoded: EncodedParams<'_>,
    keep_row: bool,
    sink: &mut S,
  ) -> WorkerResult<SqlMeta> {
    let (lease, mut session) = self.open_session().await?;
    let mut ticket = (!self.read_only).then(|| CancelTicket(&self.op_gate, true));
    let res = stream_flat_stmt_on_session(&mut session, sql, encoded, keep_row, sink).await;
    if let Some(t) = ticket.as_mut() {
      t.1 = false;
    }
    let (meta, bytes) = res?;
    return_pooled_session(&self.op_gate, &self.engine, self.read_only, session);
    lease.meter(1, bytes);
    Ok(meta)
  }

  async fn run_batch_iter<'a, S: SqlFlatSink>(
    &self,
    count: usize,
    items: impl IntoIterator<Item = (&'a str, WorkerResult<EncodedParams<'a>>)>,
    sink: &mut S,
  ) -> WorkerResult<()> {
    if count == 0 {
      return Ok(());
    }
    let (lease, mut tx) = self.begin_session().await?;
    tx.session_mut()?.set_host_batch(true);
    let mut batch = BatchGuard(None);
    let tx = batch.0.insert(tx);
    let mut bytes = 0_u64;
    for (sql, enc) in items {
      let res = match enc {
        Ok(e) => stream_flat_stmt_on_session(tx.session_mut()?, sql, e, true, sink).await,
        Err(err) => Err(err),
      };
      match res {
        Ok((_, b)) => bytes = bytes.saturating_add(b),
        Err(err) => {
          if let Some(h) = batch.start_rollback() {
            let _ = h.await;
          }
          return Err(err);
        }
      }
    }
    if let Some(done) = batch.0.take() {
      done.commit_session().await?;
    }
    lease.meter(count as u64, bytes);
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SqlHost for ServerSqlBinding<B, P> {
  type Tx = ServerSqlTx<B, P>;

  async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let mut sink = SqlFlatResSink::default();
    self
      .run_autocommit(&stmt.sql, encode_stmt(stmt)?, true, &mut sink)
      .await?;
    Ok(sink.cur)
  }

  async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let mut sink = SqlFlatResSink::default();
    self
      .run_autocommit(&stmt.sql, encode_stmt(stmt)?, false, &mut sink)
      .await
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    let mut sink = SqlFlatResSink {
      out: Vec::with_capacity(stmt_li.len()),
      cur: SqlRes::default(),
      batch: true,
    };
    let it = stmt_li.iter().map(|s| (&*s.sql, encode_stmt(s)));
    self.run_batch_iter(stmt_li.len(), it, &mut sink).await?;
    Ok(sink.out)
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    Ok(self.begin_session().await?.1)
  }

  async fn query_flat_into<S: SqlFlatSink>(
    &self,
    stmt: &SqlStmtRef<'_>,
    keep_row: bool,
    sink: &mut S,
  ) -> WorkerResult<()> {
    let enc = encode_datum_iter(stmt.param_li.len(), stmt.param_li.iter().copied())?;
    self.run_autocommit(stmt.sql, enc, keep_row, sink).await?;
    Ok(())
  }

  async fn batch_flat_into<S: SqlFlatSink>(
    &self,
    stmt_li: &[SqlStmtRef<'_>],
    sink: &mut S,
  ) -> WorkerResult<()> {
    let it = stmt_li.iter().map(|s| {
      (
        s.sql,
        encode_datum_iter(s.param_li.len(), s.param_li.iter().copied()),
      )
    });
    self.run_batch_iter(stmt_li.len(), it, sink).await
  }
}
