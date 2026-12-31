//! Structured parameter binding, host read-only enforcement, and OID-based row decoding.

use core::str::from_utf8;
use std::{borrow::Cow, rc::Rc, time::Instant};

use anydb_base::{Oid, OidMap, SqlDiag};
use anydb_pg_engine::{
  BindParam, EngineCtx, SessionHandle, TypedQueryOutcome, decode_pg_bytea_text,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::{OwnedDatum, SqlType};
use anydb_spi_worker::{SqlHost, SqlMeta, SqlRes, SqlStmt, SqlTx, WorkerErr, WorkerResult};
use anydb_tenant::TenantPlane;
use hio_exec::{JoinHandle, try_spawn_local};

use super::{HostOpGate, HostOpGuard};

// Armed while COMMIT is in flight: cancelling the owning future records that
// the commit outcome is unknown instead of letting the caller replay it.
struct CommitTicket<'a> {
  gate: &'a HostOpGate,
  armed: bool,
}

impl<'a> CommitTicket<'a> {
  fn arm(gate: &'a HostOpGate) -> Self {
    Self { gate, armed: true }
  }

  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for CommitTicket<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.gate.mark_commit_unknown();
    }
  }
}

struct EncodedParam<'a> {
  oid: Oid,
  binary: bool,
  bytes: Option<Cow<'a, [u8]>>,
}

impl<'a> EncodedParam<'a> {
  fn text(ty: SqlType, bytes: impl Into<Cow<'a, [u8]>>) -> Self {
    Self {
      oid: OidMap::oid(ty),
      binary: false,
      bytes: Some(bytes.into()),
    }
  }
}

fn fmt_pg_f64(val: f64) -> Cow<'static, [u8]> {
  if val.is_nan() {
    Cow::Borrowed(b"NaN")
  } else if val == f64::INFINITY {
    Cow::Borrowed(b"Infinity")
  } else if val == f64::NEG_INFINITY {
    Cow::Borrowed(b"-Infinity")
  } else {
    Cow::Owned(val.to_string().into_bytes())
  }
}

fn encode_bind_params(param_li: &[OwnedDatum]) -> WorkerResult<Vec<EncodedParam<'_>>> {
  let mut out = Vec::with_capacity(param_li.len());
  for value in param_li {
    let encoded = match value {
      OwnedDatum::Null => EncodedParam {
        oid: Oid::new(0),
        binary: false,
        bytes: None,
      },
      OwnedDatum::Bool(val) => {
        let raw: &[u8] = if *val { b"t" } else { b"f" };
        EncodedParam::text(SqlType::Bool, raw)
      }
      OwnedDatum::Int1(val) => EncodedParam::text(SqlType::Int2, val.to_string().into_bytes()),
      OwnedDatum::Int2(val) => EncodedParam::text(SqlType::Int2, val.to_string().into_bytes()),
      OwnedDatum::Int4(val) => EncodedParam::text(SqlType::Int4, val.to_string().into_bytes()),
      OwnedDatum::Int8(val) => EncodedParam::text(SqlType::Int8, val.to_string().into_bytes()),
      OwnedDatum::Uint1(val) => EncodedParam::text(SqlType::Int2, val.to_string().into_bytes()),
      OwnedDatum::Uint2(val) => EncodedParam::text(SqlType::Int4, val.to_string().into_bytes()),
      OwnedDatum::Uint4(val) => EncodedParam::text(SqlType::Int8, val.to_string().into_bytes()),
      OwnedDatum::Uint8(val) => {
        let ty = if i64::try_from(*val).is_ok() {
          SqlType::Int8
        } else {
          SqlType::Numeric
        };
        EncodedParam::text(ty, val.to_string().into_bytes())
      }
      OwnedDatum::Int128(val) => {
        EncodedParam::text(SqlType::Numeric, val.get().to_string().into_bytes())
      }
      OwnedDatum::Uint128(val) => {
        EncodedParam::text(SqlType::Numeric, val.get().to_string().into_bytes())
      }
      OwnedDatum::Oid(val) => EncodedParam::text(SqlType::Oid, val.to_string().into_bytes()),
      OwnedDatum::Float4(val) => EncodedParam::text(SqlType::Float4, fmt_pg_f64(f64::from(*val))),
      OwnedDatum::Float8(val) => EncodedParam::text(SqlType::Float8, fmt_pg_f64(*val)),
      OwnedDatum::Text(val) => {
        if val.contains('\0') {
          return Err(WorkerErr::Db(Box::from("NUL byte in SQL string parameter")));
        }
        EncodedParam::text(SqlType::Text, val.as_bytes())
      }
      OwnedDatum::Bytea(bytes) => EncodedParam {
        oid: OidMap::oid(SqlType::Bytea),
        binary: true,
        bytes: Some(Cow::Borrowed(bytes)),
      },
      _ => {
        return Err(WorkerErr::Db(Box::from(
          "unsupported OwnedDatum variant for worker SQL binding",
        )));
      }
    };
    out.push(encoded);
  }
  Ok(out)
}

#[inline]
fn sql_diag_err(diag: Box<SqlDiag>) -> WorkerErr {
  WorkerErr::Db(format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn decode_cell(col_oid: Oid, cell: Option<&[u8]>) -> WorkerResult<OwnedDatum> {
  let Some(bytes) = cell else {
    return Ok(OwnedDatum::Null);
  };
  match col_oid.get() {
    OidMap::BOOL => {
      let text = from_utf8(bytes)
        .map_err(|_| WorkerErr::Db(Box::from("invalid UTF-8 in boolean result")))?;
      match text {
        "t" | "true" | "1" => Ok(OwnedDatum::Bool(true)),
        "f" | "false" | "0" => Ok(OwnedDatum::Bool(false)),
        _ => Err(WorkerErr::Db(
          format!("invalid boolean cell `{text}`").into(),
        )),
      }
    }
    OidMap::INT2 | OidMap::INT4 | OidMap::INT8 | OidMap::OID => {
      let text = from_utf8(bytes)
        .map_err(|_| WorkerErr::Db(Box::from("invalid UTF-8 in integer result")))?;
      let val = text
        .parse::<i64>()
        .map_err(|err| WorkerErr::Db(format!("invalid integer cell `{text}`: {err}").into()))?;
      Ok(OwnedDatum::Int8(val))
    }
    OidMap::FLOAT4 | OidMap::FLOAT8 => {
      let text =
        from_utf8(bytes).map_err(|_| WorkerErr::Db(Box::from("invalid UTF-8 in float result")))?;
      let val = match text {
        "NaN" | "nan" => f64::NAN,
        "Infinity" | "infinity" | "inf" => f64::INFINITY,
        "-Infinity" | "-infinity" | "-inf" => f64::NEG_INFINITY,
        _ => text
          .parse::<f64>()
          .map_err(|err| WorkerErr::Db(format!("invalid float cell `{text}`: {err}").into()))?,
      };
      Ok(OwnedDatum::Float8(val))
    }
    OidMap::BYTEA => Ok(OwnedDatum::Bytea(
      decode_pg_bytea_text(bytes)
        .map_err(sql_diag_err)?
        .into_boxed_slice(),
    )),
    _ => {
      let text = from_utf8(bytes).map_err(|_| {
        WorkerErr::Db(format!("invalid UTF-8 in SQL column OID {}", col_oid.get()).into())
      })?;
      Ok(OwnedDatum::Text(Box::from(text)))
    }
  }
}

fn decode_row(col_oid_li: &[Oid], row: &[Option<Vec<u8>>]) -> WorkerResult<Vec<OwnedDatum>> {
  if row.len() != col_oid_li.len() {
    return Err(WorkerErr::Db(
      format!(
        "SQL row column count mismatch: expected {} OIDs, got {} cells",
        col_oid_li.len(),
        row.len()
      )
      .into(),
    ));
  }
  col_oid_li
    .iter()
    .zip(row.iter())
    .map(|(&col_oid, cell)| decode_cell(col_oid, cell.as_deref()))
    .collect()
}

/// Decodes typed SQL result rows using exact per-column `Oid` metadata.
///
/// # Errors
///
/// Returns [`WorkerErr::Db`] when any row's column count differs from `col_oid_li`
/// or when a non-`BYTEA` cell contains invalid UTF-8 or malformed typed text.
pub fn decode_rows(
  col_oid_li: &[Oid],
  row_li: &[Vec<Option<Vec<u8>>>],
) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
  row_li
    .iter()
    .map(|row| decode_row(col_oid_li, row))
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

struct StmtOutput {
  out: TypedQueryOutcome,
  meta: SqlMeta,
}

impl StmtOutput {
  fn into_result(self) -> WorkerResult<SqlRes> {
    let row_li = decode_rows(&self.out.col_oid_li, &self.out.row_li)?;
    Ok(SqlRes {
      col_li: self.out.col_li.into_iter().map(Into::into).collect(),
      row_li,
      meta: self.meta,
    })
  }
}

async fn exec_stmt_on_session<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut SessionHandle<B, P>,
  stmt: &SqlStmt,
  keep_row: bool,
) -> WorkerResult<StmtOutput> {
  let encoded = encode_bind_params(&stmt.param_li)?;
  let bind_li: Vec<BindParam<'_>> = encoded
    .iter()
    .map(|item| BindParam {
      oid: item.oid,
      binary: item.binary,
      val: item.bytes.as_deref(),
    })
    .collect();
  let started = Instant::now();
  let out = session
    .execute_params_with_rows(&stmt.sql, &bind_li, keep_row)
    .await
    .map_err(sql_diag_err)?;
  let meta = SqlMeta {
    duration_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
    changes: changes_from_tag(&out.tag),
    last_row_id: None,
  };
  Ok(StmtOutput { out, meta })
}

/// Transaction handle over one pinned embedded SQL session.
pub struct ServerSqlTx<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static = TenantPlane<B>> {
  session: SessionHandle<B, P>,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ServerSqlTx<B, P> {
  async fn commit_session(mut self) -> WorkerResult<()> {
    self.session.set_host_batch(false);
    let mut ticket = CommitTicket::arm(&self.op_gate);
    let out = self.session.execute("COMMIT").await;
    ticket.disarm();
    let out = out.map_err(sql_diag_err)?;
    // PostgreSQL reports a failed transaction's COMMIT as a successful ROLLBACK.
    if out.tag != "COMMIT" {
      return Err(WorkerErr::Db(Box::from("transaction was not committed")));
    }
    Ok(())
  }

  async fn rollback_session(&mut self) -> WorkerResult<()> {
    self.session.set_host_batch(false);
    self
      .session
      .execute("ROLLBACK")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SqlTx for ServerSqlTx<B, P> {
  async fn query_all(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    exec_stmt_on_session(&mut self.session, stmt, true)
      .await?
      .into_result()
  }

  async fn exec(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    Ok(
      exec_stmt_on_session(&mut self.session, stmt, false)
        .await?
        .meta,
    )
  }

  async fn commit(self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.commit_session().await
  }

  async fn rollback(mut self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.rollback_session().await
  }
}

// A cancelled batch cannot await ROLLBACK in its caller. Keep the drain gate
// held until the owner reactor has finished unwinding the transaction.
struct BatchGuard<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  Option<ServerSqlTx<B, P>>,
);

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> BatchGuard<B, P> {
  fn start_rollback(&mut self) -> Option<JoinHandle<()>> {
    let mut tx = self.0.take()?;
    let guard = HostOpGuard::enter(&tx.op_gate);
    // If the waiter goes away, only its join handle drops. The rollback keeps
    // the original session and drain guard until storage finishes the abort.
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
    if let Some(handle) = self.start_rollback() {
      handle.detach();
    }
  }
}

/// Per-binding SQL handle returned by [`super::ServerWorkerHost::sql_binding`].
pub struct ServerSqlBinding<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static = TenantPlane<B>,
> {
  pub(super) engine: Rc<EngineCtx<B, P>>,
  pub(super) identity: SessionIdentity,
  pub(super) read_only: bool,
  pub(super) op_gate: Rc<HostOpGate>,
  pub(super) trigger_ctx: TriggerCtx,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ServerSqlBinding<B, P> {
  fn session(&self) -> SessionHandle<B, P> {
    let mut session = SessionHandle::for_worker(
      Rc::clone(&self.engine),
      self.identity.clone(),
      self.read_only,
    );
    session.set_trigger_ctx(self.trigger_ctx);
    session
  }

  async fn begin_session(&self) -> WorkerResult<ServerSqlTx<B, P>> {
    let mut session = self.session();
    let begin_sql = if self.read_only {
      "BEGIN READ ONLY"
    } else {
      "BEGIN"
    };
    session.execute(begin_sql).await.map_err(sql_diag_err)?;
    Ok(ServerSqlTx {
      session,
      op_gate: Rc::clone(&self.op_gate),
    })
  }

  async fn autocommit(&self, stmt: &SqlStmt, keep_row: bool) -> WorkerResult<StmtOutput> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut session = self.session();
    // Dropping a writable statement mid-flight leaves its commit outcome unknown.
    let mut ticket = (!self.read_only).then(|| CommitTicket::arm(&self.op_gate));
    let result = exec_stmt_on_session(&mut session, stmt, keep_row).await;
    if let Some(ticket) = ticket.as_mut() {
      ticket.disarm();
    }
    result
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SqlHost for ServerSqlBinding<B, P> {
  type Tx = ServerSqlTx<B, P>;

  async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    self.autocommit(stmt, true).await?.into_result()
  }

  async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    Ok(self.autocommit(stmt, false).await?.meta)
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    if stmt_li.is_empty() {
      return Ok(Vec::new());
    }
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut tx = self.begin_session().await?;
    tx.session.set_host_batch(true);
    let mut batch = BatchGuard(None);
    let tx = batch.0.insert(tx);
    let mut out = Vec::with_capacity(stmt_li.len());
    for stmt in stmt_li {
      match exec_stmt_on_session(&mut tx.session, stmt, true)
        .await
        .and_then(StmtOutput::into_result)
      {
        Ok(res) => out.push(res),
        Err(err) => {
          if let Some(handle) = batch.start_rollback() {
            let _ = handle.await;
          }
          return Err(err);
        }
      }
    }
    // Ownership passes to COMMIT exactly once. Its outcome may be unknown on cancellation.
    let tx = batch
      .0
      .take()
      .ok_or_else(|| WorkerErr::InvalidState(Box::from("batch transaction missing")))?;
    tx.commit_session().await?;
    Ok(out)
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.begin_session().await
  }
}
