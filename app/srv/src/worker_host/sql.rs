//! Structured parameter binding, host read-only enforcement, and OID-based row decoding.

use core::str::from_utf8;
use std::{rc::Rc, time::Instant};

use anydb_base::{Oid, OidMap, SqlDiag, SqlType};
use anydb_pg_engine::{
  BindParam, EngineCtx, SessionHandle, TypedQueryOutcome, decode_pg_bytea_text,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::{SqlHost, SqlMeta, SqlRes, SqlStmt, SqlTx, WorkerErr, WorkerResult};

use super::{HostOpGate, HostOpGuard};

struct EncodedParam {
  oid: Oid,
  binary: bool,
  bytes: Option<Vec<u8>>,
}

fn fmt_pg_f64(val: f64) -> Vec<u8> {
  if val.is_nan() {
    b"NaN".to_vec()
  } else if val == f64::INFINITY {
    b"Infinity".to_vec()
  } else if val == f64::NEG_INFINITY {
    b"-Infinity".to_vec()
  } else {
    val.to_string().into_bytes()
  }
}

fn encode_bind_params(param_li: &[OwnedDatum]) -> WorkerResult<Vec<EncodedParam>> {
  let mut out = Vec::with_capacity(param_li.len());
  for value in param_li {
    let encoded = match value {
      OwnedDatum::Null => EncodedParam {
        oid: Oid::new(0),
        binary: false,
        bytes: None,
      },
      OwnedDatum::Bool(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Bool),
        binary: false,
        bytes: Some(if *val { b"t".to_vec() } else { b"f".to_vec() }),
      },
      OwnedDatum::Int1(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int2),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Int2(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int2),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Int4(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int4),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Int8(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int8),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Uint1(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int2),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Uint2(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int4),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Uint4(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Int8),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Uint8(val) => EncodedParam {
        oid: if i64::try_from(*val).is_ok() {
          OidMap::oid(SqlType::Int8)
        } else {
          OidMap::oid(SqlType::Numeric)
        },
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Int128(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Numeric),
        binary: false,
        bytes: Some(val.get().to_string().into_bytes()),
      },
      OwnedDatum::Uint128(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Numeric),
        binary: false,
        bytes: Some(val.get().to_string().into_bytes()),
      },
      OwnedDatum::Oid(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Oid),
        binary: false,
        bytes: Some(val.to_string().into_bytes()),
      },
      OwnedDatum::Float4(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Float4),
        binary: false,
        bytes: Some(fmt_pg_f64(f64::from(*val))),
      },
      OwnedDatum::Float8(val) => EncodedParam {
        oid: OidMap::oid(SqlType::Float8),
        binary: false,
        bytes: Some(fmt_pg_f64(*val)),
      },
      OwnedDatum::Text(val) => {
        if val.contains('\0') {
          return Err(WorkerErr::Db(Box::from("NUL byte in SQL string parameter")));
        }
        EncodedParam {
          oid: OidMap::oid(SqlType::Text),
          binary: false,
          bytes: Some(val.as_bytes().to_vec()),
        }
      }
      OwnedDatum::Bytea(bytes) => EncodedParam {
        oid: OidMap::oid(SqlType::Bytea),
        binary: true,
        bytes: Some(bytes.to_vec()),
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

async fn exec_stmt_on_session<B: KvStore + Clone + 'static>(
  session: &mut SessionHandle<B>,
  stmt: &SqlStmt,
) -> WorkerResult<(TypedQueryOutcome, u64)> {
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
    .execute_params(&stmt.sql, &bind_li)
    .await
    .map_err(sql_diag_err)?;
  Ok((
    out,
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
  ))
}

fn outcome_to_sql_res(out: TypedQueryOutcome, duration_us: u64) -> WorkerResult<SqlRes> {
  let row_li = decode_rows(&out.col_oid_li, &out.row_li)?;
  Ok(SqlRes {
    col_li: out.col_li.into_iter().map(Into::into).collect(),
    row_li,
    meta: SqlMeta {
      changes: changes_from_tag(&out.tag),
      last_row_id: None,
      duration_us,
    },
  })
}

async fn exec_sql_stmt<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  identity: &SessionIdentity,
  read_only: bool,
  stmt: &SqlStmt,
) -> WorkerResult<SqlRes> {
  let mut session =
    SessionHandle::new(Rc::clone(engine), identity.clone(), false).with_force_read_only(read_only);
  let (out, duration_us) = exec_stmt_on_session(&mut session, stmt).await?;
  outcome_to_sql_res(out, duration_us)
}

/// Transaction handle over one pinned embedded SQL session.
pub struct ServerSqlTx<B: KvStore + Clone + 'static> {
  session: SessionHandle<B>,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static> SqlTx for ServerSqlTx<B> {
  async fn query_raw(&mut self, stmt: &SqlStmt) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let (out, _) = exec_stmt_on_session(&mut self.session, stmt).await?;
    decode_rows(&out.col_oid_li, &out.row_li)
  }

  async fn query_all(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let (out, duration_us) = exec_stmt_on_session(&mut self.session, stmt).await?;
    outcome_to_sql_res(out, duration_us)
  }

  async fn exec(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let (out, duration_us) = exec_stmt_on_session(&mut self.session, stmt).await?;
    Ok(SqlMeta {
      changes: changes_from_tag(&out.tag),
      last_row_id: None,
      duration_us,
    })
  }

  async fn commit(mut self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self
      .session
      .execute("COMMIT")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }

  async fn rollback(mut self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self
      .session
      .execute("ROLLBACK")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }
}

/// Per-binding SQL handle returned by [`super::ServerWorkerHost::sql_binding`].
pub struct ServerSqlBinding<B: KvStore + Clone + 'static> {
  pub(super) engine: Rc<EngineCtx<B>>,
  pub(super) identity: SessionIdentity,
  pub(super) read_only: bool,
  pub(super) op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static> SqlHost for ServerSqlBinding<B> {
  type Tx = ServerSqlTx<B>;

  async fn query_raw(&self, stmt: &SqlStmt) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    Ok(
      exec_sql_stmt(&self.engine, &self.identity, self.read_only, stmt)
        .await?
        .row_li,
    )
  }

  async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    exec_sql_stmt(&self.engine, &self.identity, self.read_only, stmt).await
  }

  async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    Ok(
      exec_sql_stmt(&self.engine, &self.identity, self.read_only, stmt)
        .await?
        .meta,
    )
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut out = Vec::with_capacity(stmt_li.len());
    for stmt in stmt_li {
      out.push(exec_sql_stmt(&self.engine, &self.identity, self.read_only, stmt).await?);
    }
    Ok(out)
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut session = SessionHandle::new(Rc::clone(&self.engine), self.identity.clone(), false)
      .with_force_read_only(self.read_only);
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
}
