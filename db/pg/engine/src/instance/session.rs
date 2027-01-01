//! Embedded SQL session handle owned by one worker reactor.

use core::{marker::PhantomData, result::Result as CoreResult, str::from_utf8};
use std::{borrow::Cow, collections::VecDeque, rc::Rc};

use anydb_base::{Datum, EffectiveTimeout, Oid, OidMap, TimeoutBudget, now_instant};
use anydb_pg_proto::{
  BindReq, CopyOutStep, DecodeBuf, ExecOutput, FLAT_NULL_START, FieldDescription, FormatCode,
  PgResult, RowBatch, SimpleStreamChunk, SimpleStreamStart, SqlSessionSpi, TransactionStatus,
  pg_error,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;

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
  let typed = typed_output(out, true);
  QueryOutcome {
    col_li: typed.col_li,
    row_li: typed.row_li,
    tag: typed.tag,
    suspended: typed.suspended,
  }
}

const MAX_CACHED_STMT: usize = 128;
const STACK_PARAM_CAP: usize = 16;

type StmtCacheKey = (Box<str>, Box<[Oid]>);
type RawParamSlice<'a> = (&'a [FormatCode], &'a [Option<&'a [u8]>]);

struct StmtCacheEntry {
  id: u64,
  oids: Box<[Oid]>,
  required_cnt: usize,
  col_li: Vec<(String, Oid)>,
}

fn format_stmt_name(id: u64, buf: &mut [u8; 28]) -> &str {
  buf[..4].copy_from_slice(b"_wk_");
  let mut ibuf = ItoaBuffer::new();
  let digits = ibuf.format(id).as_bytes();
  let end = 4 + digits.len();
  buf[4..end].copy_from_slice(digits);
  from_utf8(&buf[..end]).unwrap_or("_wk_0")
}

fn extract_cmd_tag(out: ExecOutput<'_>) -> String {
  match out {
    ExecOutput::Command { cmd_tag } => cmd_tag.into_owned(),
    ExecOutput::RowSet(batch) => batch.cmd_tag.into_owned(),
    ExecOutput::FlatRowSet(batch) => batch.cmd_tag.into_owned(),
    ExecOutput::CopyIn { .. } | ExecOutput::CopyOut(_) => String::from("COPY 0"),
  }
}

/// Embedded SQL handle pinned to one worker reactor.
///
/// The handle is `!Send`: a session buffer is borrowed by the executor and must
/// never move to another core.
pub struct SessionHandle<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  session: EmbedSqlSession<B, P>,
  stmt_map: HashMap<Box<str>, Vec<StmtCacheEntry>>,
  stmt_order: VecDeque<StmtCacheKey>,
  stmt_cnt: usize,
  next_stmt_id: u64,
  _not_send: PhantomData<Rc<()>>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SessionHandle<B, P> {
  /// Wraps one authenticated session.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B, P>>, auth: SessionIdentity, bypass_rls: bool) -> Self {
    Self {
      session: EmbedSqlSession::new(engine, auth).with_bypass_rls(bypass_rls),
      stmt_map: HashMap::new(),
      stmt_order: VecDeque::new(),
      stmt_cnt: 0,
      next_stmt_id: 0,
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
      stmt_map: HashMap::new(),
      stmt_order: VecDeque::new(),
      stmt_cnt: 0,
      next_stmt_id: 0,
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

  async fn ensure_prepared_stmt(
    &mut self,
    sql: &str,
    param_oid_li: &[Oid],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<(u64, usize)> {
    if let Some((stmt_id, required_cnt)) = self
      .stmt_map
      .get(sql)
      .and_then(|li| li.iter().find(|entry| entry.oids.as_ref() == param_oid_li))
      .map(|entry| (entry.id, entry.required_cnt))
    {
      let mut name_buf = [0_u8; 28];
      let stmt_name = format_stmt_name(stmt_id, &mut name_buf);
      self
        .session
        .parse(stmt_name, sql, param_oid_li, budget, abort)
        .await?;
      return Ok((stmt_id, required_cnt));
    }

    if self.stmt_cnt >= MAX_CACHED_STMT
      && let Some((old_sql, old_oids)) = self.stmt_order.pop_front()
    {
      let mut old_id = None;
      if let Some(li) = self.stmt_map.get_mut(old_sql.as_ref()) {
        if let Some(pos) = li.iter().position(|e| e.oids == old_oids) {
          old_id = Some(li.swap_remove(pos).id);
          self.stmt_cnt = self.stmt_cnt.saturating_sub(1);
        }
        if li.is_empty() {
          self.stmt_map.remove(old_sql.as_ref());
        }
      }
      if let Some(id) = old_id {
        let mut name_buf = [0_u8; 28];
        let old_name = format_stmt_name(id, &mut name_buf);
        let _ = self.session.close_stmt(old_name).await;
      }
    }

    self.next_stmt_id = self.next_stmt_id.wrapping_add(1).max(1);
    let stmt_id = self.next_stmt_id;
    let mut name_buf = [0_u8; 28];
    let stmt_name = format_stmt_name(stmt_id, &mut name_buf);
    self
      .session
      .parse(stmt_name, sql, param_oid_li, budget, abort)
      .await?;
    let desc = match self.session.describe_stmt(stmt_name).await {
      Ok(desc) => desc,
      Err(err) => {
        let _ = self.session.close_stmt(stmt_name).await;
        return Err(err);
      }
    };
    let required_cnt = desc.param_oid_li.len();
    let col_li: Vec<(String, Oid)> = desc
      .field_li
      .iter()
      .map(|col| (col.name.to_owned(), col.type_oid))
      .collect();
    let key_sql: Box<str> = Box::from(sql);
    let key_oids: Box<[Oid]> = Box::from(param_oid_li);
    self
      .stmt_order
      .push_back((key_sql.clone(), key_oids.clone()));
    self
      .stmt_map
      .entry(key_sql)
      .or_default()
      .push(StmtCacheEntry {
        id: stmt_id,
        oids: key_oids,
        required_cnt,
        col_li,
      });
    self.stmt_cnt += 1;
    Ok((stmt_id, required_cnt))
  }

  async fn drain_copy_out_with<E>(
    &mut self,
    binary: bool,
    keep_row: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
    visit: &mut impl FnMut(ExecOutput<'_>, &[(String, Oid)]) -> CoreResult<(), E>,
  ) -> PgResult<CoreResult<(), E>> {
    let col_ty = if binary {
      SqlType::Bytea
    } else {
      SqlType::Text
    };
    let copy_col = [FieldDescription::new("COPY", col_ty, FormatCode::Text)];
    let mut sent_col = false;
    loop {
      match self.session.next_copy_out(budget, abort).await {
        Ok(CopyOutStep::Chunk(mut chunk)) => {
          if keep_row {
            if !binary && chunk.last() == Some(&b'\n') {
              chunk.pop();
            }
            let col_li = if sent_col {
              Vec::new()
            } else {
              sent_col = true;
              copy_col.to_vec()
            };
            let batch = RowBatch {
              col_li,
              row_li: vec![Cow::Owned(vec![Some(chunk.as_slice())])],
              cmd_tag: Cow::Borrowed(""),
              suspended: true,
            };
            if let Err(err) = visit(ExecOutput::RowSet(batch), &[]) {
              return Ok(Err(err));
            }
          }
        }
        Ok(CopyOutStep::Done(tag)) => {
          let fallback = if keep_row && !sent_col {
            vec![(String::from("COPY"), OidMap::oid(col_ty))]
          } else {
            Vec::new()
          };
          return Ok(visit(
            ExecOutput::Command {
              cmd_tag: Cow::Owned(tag),
            },
            &fallback,
          ));
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn exec_simple_flat_with<E>(
    &mut self,
    sql: &str,
    keep_row: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
    visit: &mut impl FnMut(ExecOutput<'_>, &[(String, Oid)]) -> CoreResult<(), E>,
  ) -> PgResult<CoreResult<(), E>> {
    match self
      .session
      .execute_simple_stream_flat(sql, budget, abort)
      .await?
    {
      SimpleStreamStart::Buffered(mut out_li) => {
        let Some(last) = out_li.pop() else {
          return Ok(visit(
            ExecOutput::Command {
              cmd_tag: Cow::Borrowed(""),
            },
            &[],
          ));
        };
        if let ExecOutput::CopyOut(copy_start) = &last {
          let binary = copy_start.binary;
          drop(out_li);
          return self
            .drain_copy_out_with(binary, keep_row, budget, abort, visit)
            .await;
        }
        if !keep_row {
          let cmd_tag = extract_cmd_tag(last);
          drop(out_li);
          return Ok(visit(
            ExecOutput::Command {
              cmd_tag: Cow::Owned(cmd_tag),
            },
            &[],
          ));
        }
        Ok(visit(last, &[]))
      }
      SimpleStreamStart::Streaming {
        col_li,
        first_row_li,
      } => {
        if keep_row {
          let first = RowBatch {
            col_li,
            row_li: first_row_li,
            cmd_tag: Cow::Borrowed(""),
            suspended: true,
          };
          if let Err(err) = visit(ExecOutput::RowSet(first), &[]) {
            self.session.abort_simple_stream().await;
            return Ok(Err(err));
          }
        }
        loop {
          match self.session.next_simple_chunk(budget, abort).await? {
            SimpleStreamChunk::Rows(row_li) if keep_row => {
              let chunk = RowBatch {
                col_li: Vec::new(),
                row_li,
                cmd_tag: Cow::Borrowed(""),
                suspended: true,
              };
              if let Err(err) = visit(ExecOutput::RowSet(chunk), &[]) {
                self.session.abort_simple_stream().await;
                return Ok(Err(err));
              }
            }
            SimpleStreamChunk::Rows(_) => {}
            SimpleStreamChunk::End { row_li, cmd_tag } => {
              let out = if keep_row {
                ExecOutput::RowSet(RowBatch {
                  col_li: Vec::new(),
                  row_li,
                  cmd_tag,
                  suspended: false,
                })
              } else {
                ExecOutput::Command { cmd_tag }
              };
              return Ok(visit(out, &[]));
            }
          }
        }
      }
    }
  }

  /// Executes one statement and streams zero-copy [`ExecOutput`] batches to
  /// `visit`, preferring [`ExecOutput::FlatRowSet`] and retaining prepared
  /// statements on this session across calls.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of preparing, binding, or executing the
  /// statement, or surfaces any sink error returned by `visit`.
  pub async fn execute_params_flat_with<E>(
    &mut self,
    sql: &str,
    param_li: &[BindParam<'_>],
    keep_row: bool,
    mut visit: impl FnMut(ExecOutput<'_>, &[(String, Oid)]) -> CoreResult<(), E>,
  ) -> PgResult<CoreResult<(), E>> {
    let budget = self.session.budget_at(now_instant());
    let abort = AbortSource::new();
    let token = abort.token();
    if param_li.is_empty() {
      return self
        .exec_simple_flat_with(sql, keep_row, budget, &token, &mut visit)
        .await;
    }

    let mut oid_stack = [Oid::new(0); STACK_PARAM_CAP];
    let mut oid_heap = Vec::new();
    let param_oid_li: &[Oid] = if param_li.len() <= STACK_PARAM_CAP {
      for (dst, src) in oid_stack.iter_mut().zip(param_li) {
        *dst = src.oid;
      }
      &oid_stack[..param_li.len()]
    } else {
      oid_heap.extend(param_li.iter().map(|p| p.oid));
      &oid_heap
    };

    let (stmt_id, required_cnt) = self
      .ensure_prepared_stmt(sql, param_oid_li, budget, &token)
      .await?;
    if param_li.len() != required_cnt {
      return Err(pg_error(
        "08P01",
        format!(
          "bind message supplies {} parameters, but prepared statement requires {required_cnt}",
          param_li.len()
        ),
      ));
    }

    let fmt_of = |b| {
      if b {
        FormatCode::Binary
      } else {
        FormatCode::Text
      }
    };
    let mut fmt_stack = [FormatCode::Text; STACK_PARAM_CAP];
    let mut val_stack: [Option<&[u8]>; STACK_PARAM_CAP] = [None; STACK_PARAM_CAP];
    let mut fmt_heap = Vec::new();
    let mut val_heap = Vec::new();
    let (param_format_li, param_val_li): RawParamSlice<'_> = if param_li.len() <= STACK_PARAM_CAP {
      for (idx, p) in param_li.iter().enumerate() {
        fmt_stack[idx] = fmt_of(p.binary);
        val_stack[idx] = p.val;
      }
      (&fmt_stack[..param_li.len()], &val_stack[..param_li.len()])
    } else {
      for p in param_li {
        fmt_heap.push(fmt_of(p.binary));
        val_heap.push(p.val);
      }
      (&fmt_heap, &val_heap)
    };

    let mut name_buf = [0_u8; 28];
    let stmt_name = format_stmt_name(stmt_id, &mut name_buf);
    self
      .session
      .bind(BindReq {
        portal: "",
        stmt: stmt_name,
        param_format_li,
        param_val_li,
        result_format_li: &[],
      })
      .await?;

    let out = match self
      .session
      .execute_portal_flat("", 0, budget, &token)
      .await
    {
      Ok(out) => out,
      Err(err) => {
        let _ = self.session.close_portal("").await;
        return Err(err);
      }
    };
    if let ExecOutput::CopyOut(copy_start) = &out {
      let binary = copy_start.binary;
      drop(out);
      let res = self
        .drain_copy_out_with(binary, keep_row, budget, &token, &mut visit)
        .await;
      let _ = self.session.close_portal("").await;
      return res;
    }
    let res = if !keep_row {
      let cmd_tag = extract_cmd_tag(out);
      visit(
        ExecOutput::Command {
          cmd_tag: Cow::Owned(cmd_tag),
        },
        &[],
      )
    } else {
      let fallback = self
        .stmt_map
        .get(sql)
        .and_then(|li| li.iter().find(|entry| entry.oids.as_ref() == param_oid_li))
        .map_or(&[][..], |entry| entry.col_li.as_slice());
      visit(out, fallback)
    };
    let _ = self.session.close_portal("").await;
    Ok(res)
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
    let mut out = TypedQueryOutcome::default();
    let _ = self
      .execute_params_flat_with(sql, param_li, keep_row, |exec_out, fallback| {
        let mut chunk = typed_output(exec_out, keep_row);
        if out.col_li.is_empty() {
          if chunk.col_li.is_empty() && keep_row && !fallback.is_empty() {
            (out.col_li, out.col_oid_li) = fallback.iter().cloned().unzip();
          } else {
            out.col_li = chunk.col_li;
            out.col_oid_li = chunk.col_oid_li;
          }
        }
        out.row_li.append(&mut chunk.row_li);
        if !chunk.tag.is_empty() {
          out.tag = chunk.tag;
        }
        out.suspended = chunk.suspended;
        Ok::<(), ()>(())
      })
      .await?;
    Ok(out)
  }
}
