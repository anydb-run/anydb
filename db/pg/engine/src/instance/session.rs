//! Embedded SQL session handle owned by one worker reactor.

use core::{marker::PhantomData, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{Datum, EffectiveTimeout, Oid, OidMap, now_instant};
use anydb_pg_proto::{
  BindReq, CopyOutStep, DecodeBuf, ExecOutput, FLAT_NULL_START, FormatCode, PgResult,
  SqlSessionSpi, TransactionStatus, pg_error,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use hio_sync::AbortSource;

use crate::{
  auth::SessionAdmission,
  engine::EngineCtx,
  sql::{EmbedSqlSession, QueryOutcome, SessionStmtTriggerReq},
};

/// Structured parameter passed to [`SessionHandle::execute_params`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindParam<'a> {
  /// PostgreSQL parameter type OID (`Oid::new(0)` lets the planner infer it).
  pub oid: Oid,
  /// Wire format of `val` (`true` for binary, `false` for text).
  pub binary: bool,
  /// Raw parameter bytes, or `None` for SQL `NULL`.
  pub val: Option<&'a [u8]>,
}

/// Owned result of one embedded statement carrying column type OIDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypedQueryOutcome {
  /// Column names in result order.
  pub col_li: Vec<String>,
  /// Column PostgreSQL type OIDs in result order.
  pub col_oid_li: Vec<Oid>,
  /// Rows in record order; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Completion tag.
  pub tag: String,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// Decodes one PostgreSQL text-formatted `bytea` cell (`\x...` or escape syntax).
///
/// # Errors
///
/// Returns `22P02` when `raw` is not valid PostgreSQL `bytea` text.
pub fn decode_pg_bytea_text(raw: &[u8]) -> PgResult<Vec<u8>> {
  let mut buf = DecodeBuf::new();
  match buf
    .decode_text(SqlType::Bytea, raw)
    .map_err(|err| pg_error("22P02", err.to_string()))?
  {
    Datum::Bytea(bytes) => Ok(bytes.to_vec()),
    _ => Err(pg_error(
      "22P02",
      "unexpected non-bytea datum while decoding bytea",
    )),
  }
}

fn typed_output(out: ExecOutput<'_>, keep_row: bool) -> TypedQueryOutcome {
  let mut result = TypedQueryOutcome::default();
  result.tag = match out {
    ExecOutput::Command { cmd_tag } => cmd_tag.into_owned(),
    ExecOutput::RowSet(batch) => {
      if keep_row {
        (result.col_li, result.col_oid_li) = batch
          .col_li
          .iter()
          .map(|col| (col.name.to_owned(), col.type_oid))
          .unzip();
        result.row_li = batch
          .row_li
          .iter()
          .map(|row| row.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
          .collect();
      }
      result.suspended = batch.suspended;
      batch.cmd_tag.into_owned()
    }
    ExecOutput::FlatRowSet(batch) => {
      if keep_row {
        (result.col_li, result.col_oid_li) = batch
          .col_li
          .iter()
          .map(|col| (col.name.to_owned(), col.type_oid))
          .unzip();
        result.row_li = (0..batch.row_cnt)
          .filter_map(|idx| batch.row_spans(idx))
          .map(|spans| {
            spans
              .iter()
              .map(|&(pos, len)| {
                (pos != FLAT_NULL_START)
                  .then(|| {
                    let start = pos as usize;
                    batch
                      .flat_buf
                      .get(start..start.saturating_add(len as usize))
                      .map(<[u8]>::to_vec)
                  })
                  .flatten()
              })
              .collect()
          })
          .collect();
      }
      result.suspended = batch.suspended;
      batch.cmd_tag.into_owned()
    }
    ExecOutput::CopyIn { .. } | ExecOutput::CopyOut(_) => {
      if keep_row {
        let binary = matches!(out, ExecOutput::CopyOut(start) if start.binary);
        result.col_li.push(String::from("COPY"));
        result.col_oid_li.push(OidMap::oid(if binary {
          SqlType::Bytea
        } else {
          SqlType::Text
        }));
      }
      String::from("COPY 0")
    }
  };
  result
}

/// Builds one owned query outcome from a borrowed executor output.
pub fn own_output(out: ExecOutput<'_>) -> QueryOutcome {
  match out {
    ExecOutput::Command { cmd_tag } => QueryOutcome {
      col_li: Vec::new(),
      row_li: Vec::new(),
      tag: cmd_tag.into_owned(),
      suspended: false,
    },
    ExecOutput::RowSet(batch) => QueryOutcome {
      col_li: batch.col_li.iter().map(|col| col.name.to_owned()).collect(),
      row_li: batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
        .collect(),
      tag: batch.cmd_tag.into_owned(),
      suspended: batch.suspended,
    },
    ExecOutput::FlatRowSet(batch) => QueryOutcome {
      col_li: batch.col_li.iter().map(|col| col.name.to_owned()).collect(),
      row_li: (0..batch.row_cnt)
        .filter_map(|idx| batch.row_spans(idx))
        .map(|spans| {
          spans
            .iter()
            .map(|&(pos, len)| {
              (pos != FLAT_NULL_START)
                .then(|| {
                  let start = pos as usize;
                  batch
                    .flat_buf
                    .get(start..start.saturating_add(len as usize))
                    .map(<[u8]>::to_vec)
                })
                .flatten()
            })
            .collect()
        })
        .collect(),
      tag: batch.cmd_tag.into_owned(),
      suspended: batch.suspended,
    },
    ExecOutput::CopyIn { .. } => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
    ExecOutput::CopyOut(_) => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
  }
}

/// Embedded SQL handle pinned to one worker reactor.
///
/// The handle is `!Send`: a session buffer is borrowed by the executor and must
/// never move to another core.
pub struct SessionHandle<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  session: EmbedSqlSession<B, P>,
  _not_send: PhantomData<Rc<()>>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SessionHandle<B, P> {
  /// Wraps one authenticated session.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B, P>>, auth: SessionIdentity, bypass_rls: bool) -> Self {
    Self {
      session: EmbedSqlSession::new(engine, auth).with_bypass_rls(bypass_rls),
      _not_send: PhantomData,
    }
  }

  /// Worker bindings share the PG connection default without a startup packet.
  #[must_use]
  pub fn for_worker(engine: Rc<EngineCtx<B, P>>, auth: SessionIdentity, read_only: bool) -> Self {
    let mut handle = Self::new(engine, auth, false).with_force_read_only(read_only);
    handle
      .session
      .set_foreign_key_checks(PgDialect::WIRE_FOREIGN_KEY_CHECKS);
    handle
  }

  pub(super) fn admitted(
    engine: Rc<EngineCtx<B, P>>,
    auth: SessionIdentity,
    bypass_rls: bool,
    admitted: SessionAdmission,
  ) -> Self {
    Self {
      session: EmbedSqlSession::admitted(engine, auth, admitted).with_bypass_rls(bypass_rls),
      _not_send: PhantomData,
    }
  }

  /// Locks this session into permanent read-only mode that SQL cannot disable.
  #[must_use]
  pub fn with_force_read_only(mut self, force_read_only: bool) -> Self {
    self.session.set_force_read_only(force_read_only);
    self
  }

  /// Updates the permanent host-enforced read-only lock on this session.
  #[inline]
  pub fn set_force_read_only(&mut self, force_read_only: bool) {
    self.session.set_force_read_only(force_read_only);
  }

  /// Updates the causal trigger context propagated by `anydb.invoke` triggers in this session.
  #[inline]
  pub fn set_trigger_ctx(&mut self, ctx: TriggerCtx) {
    self.session.set_trigger_ctx(ctx);
  }

  /// Restricts statements to queries and DML in a host-owned transaction.
  /// Enable after BEGIN and disable before the host commits or rolls back.
  pub fn set_host_batch(&mut self, enabled: bool) {
    self.session.set_host_batch(enabled);
  }

  /// Whether this session is permanently locked read-only by its host.
  #[inline]
  #[must_use]
  pub const fn force_read_only(&self) -> bool {
    self.session.force_read_only()
  }

  /// Authentication facts of the bound session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    self.session.auth()
  }

  /// Current transaction status.
  #[inline]
  pub fn txn_status(&self) -> TransactionStatus {
    self.session.txn_status()
  }

  /// Effective timeouts after the four policy layers.
  #[inline]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    self.session.effective_timeout()
  }

  /// Notifications delivered to this session by `NOTIFY`.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self.session.take_notification_li()
  }

  /// Routes one key through the hash partition directory of `table`.
  ///
  /// Returns `None` when the table is not declaratively partitioned.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<CoreResult<i64, String>> {
    self.session.partition_for(table, key)
  }

  /// Fires statement triggers of `event` and `timing` against this session.
  ///
  /// # Errors
  ///
  /// Returns the trigger-engine or routine failure.
  pub async fn fire_statement(
    &mut self,
    table_id: u64,
    meta: &anydb_catalog::TableMeta,
    event: anydb_trigger::Event,
    timing: anydb_trigger::Timing,
  ) -> CoreResult<u64, String> {
    let budget = self.session.budget_at(now_instant());
    let abort = AbortSource::new();
    let token = abort.token();
    self
      .session
      .fire_statement(SessionStmtTriggerReq {
        table_id,
        meta,
        event,
        timing,
        budget,
        abort: &token,
      })
      .await
  }

  /// Executes one statement and owns its result.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of the statement.
  pub async fn execute(&mut self, sql: &str) -> PgResult<QueryOutcome> {
    Box::pin(async move {
      let budget = self.session.budget_at(now_instant());
      let abort = AbortSource::new();
      let token = abort.token();
      let out = self.session.execute_simple(sql, budget, &token).await?;
      match out.into_iter().next() {
        Some(ExecOutput::CopyOut(start)) => {
          let binary = start.binary;
          let mut row_li = Vec::new();
          let tag = loop {
            match self.session.next_copy_out(budget, &token).await? {
              CopyOutStep::Chunk(mut chunk) => {
                if !binary && chunk.last() == Some(&b'\n') {
                  chunk.pop();
                }
                row_li.push(vec![Some(chunk)]);
              }
              CopyOutStep::Done(tag) => break tag,
            }
          };
          Ok(QueryOutcome {
            col_li: vec![String::from("COPY")],
            row_li,
            tag,
            suspended: false,
          })
        }
        other => Ok(other.map_or_else(QueryOutcome::default, own_output)),
      }
    })
    .await
  }

  /// Executes one statement with structured parameter bindings and returns column OIDs.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of preparing, binding, or executing the statement.
  pub async fn execute_params(
    &mut self,
    sql: &str,
    param_li: &[BindParam<'_>],
  ) -> PgResult<TypedQueryOutcome> {
    self.execute_params_with_rows(sql, param_li, true).await
  }

  /// Executes the same statement, optionally discarding rows before copying
  /// them into host memory. COPY output is always drained to completion.
  ///
  /// # Errors
  ///
  /// Returns the same PostgreSQL diagnostic as [`Self::execute_params`].
  pub async fn execute_params_with_rows(
    &mut self,
    sql: &str,
    param_li: &[BindParam<'_>],
    keep_row: bool,
  ) -> PgResult<TypedQueryOutcome> {
    Box::pin(async move {
      let budget = self.session.budget_at(now_instant());
      let abort = AbortSource::new();
      let token = abort.token();
      let mut fallback = None;
      let result = if param_li.is_empty() {
        self
          .session
          .execute_simple(sql, budget, &token)
          .await
          .map(|mut out| out.pop())
      } else {
        let param_oid_li: Vec<Oid> = param_li.iter().map(|p| p.oid).collect();
        self
          .session
          .parse("", sql, &param_oid_li, budget, &token)
          .await?;
        let desc = match self.session.describe_stmt("").await {
          Ok(desc) => desc,
          Err(err) => {
            let _ = self.session.close_stmt("").await;
            return Err(err);
          }
        };
        let required_cnt = desc.param_oid_li.len();
        if param_li.len() != required_cnt {
          let _ = self.session.close_stmt("").await;
          return Err(pg_error(
            "08P01",
            format!(
              "bind message supplies {} parameters, but prepared statement requires {required_cnt}",
              param_li.len()
            ),
          ));
        }
        if keep_row && !desc.field_li.is_empty() {
          fallback = Some(
            desc
              .field_li
              .iter()
              .map(|col| (col.name.to_owned(), col.type_oid))
              .unzip(),
          );
        }
        let (param_format_li, param_val_li): (Vec<_>, Vec<_>) = param_li
          .iter()
          .map(|p| {
            (
              if p.binary {
                FormatCode::Binary
              } else {
                FormatCode::Text
              },
              p.val,
            )
          })
          .unzip();
        if let Err(err) = self
          .session
          .bind(BindReq {
            portal: "",
            stmt: "",
            param_format_li: &param_format_li,
            param_val_li: &param_val_li,
            result_format_li: &[],
          })
          .await
        {
          let _ = self.session.close_stmt("").await;
          return Err(err);
        }
        self
          .session
          .execute_portal("", 0, budget, &token)
          .await
          .map(Some)
      };
      let mut copy_binary = None;
      let mut output = result.map(|out| match out {
        Some(out) => {
          if let ExecOutput::CopyOut(start) = &out {
            copy_binary = Some(start.binary);
          }
          let mut output = typed_output(out, keep_row);
          if output.col_li.is_empty()
            && let Some(columns) = fallback
          {
            (output.col_li, output.col_oid_li) = columns;
          }
          output
        }
        None => TypedQueryOutcome::default(),
      });
      // Release the borrowed output before advancing COPY. A stream error
      // must still close both objects on the extended execution path.
      if let (Some(binary), Ok(out)) = (copy_binary, &mut output) {
        loop {
          match self.session.next_copy_out(budget, &token).await {
            Ok(CopyOutStep::Chunk(mut chunk)) => {
              if keep_row {
                if !binary && chunk.last() == Some(&b'\n') {
                  chunk.pop();
                }
                out.row_li.push(vec![Some(chunk)]);
              }
            }
            Ok(CopyOutStep::Done(tag)) => {
              out.tag = tag;
              break;
            }
            Err(err) => {
              output = Err(err);
              break;
            }
          }
        }
      }
      if !param_li.is_empty() {
        let _ = self.session.close_portal("").await;
        let _ = self.session.close_stmt("").await;
      }
      output
    })
    .await
  }
}
