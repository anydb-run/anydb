//! Chunk-streaming execution path for simple-query `SELECT` statements.
//!
//! Small result sets that finish within [`SIMPLE_STREAM_INIT_BYTES`] are
//! finalized before returning any `DataRow` so pre-row error semantics (such as
//! `pg_notify`, `pg_sleep`, GUC writes, deferred triggers and commit failures)
//! remain unchanged. Larger result sets switch to streaming with bounded
//! `O(chunk)` resident memory across `out_flat_buf` and `out_flat_span_li`.

use anydb_exec::Error as ExecError;
use anydb_pg_parser::AstArena;
use anydb_pg_proto::{DataRowFieldList, SimpleStreamChunk, SimpleStreamStart};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::super::{
  exec_bridge::{exec_diag, is_schema_fence_err, pull_portal_fut},
  lock_table::select_has_into,
  output::{OUTPUT_HIGH_WATER_BYTES, shrink_flat_buf, shrink_flat_span_li},
  prelude::*,
  *,
};

/// Internal portal key holding an active simple-query stream.
///
/// A leading NUL byte cannot appear in a PG v3 C-string portal name, so this
/// slot can never collide with any client-visible portal while automatically
/// participating in `can_dehydrate` and `abort_and_rollback` cleanup.
pub(super) const SIMPLE_STREAM_PORTAL: &str = "\0__anydb_simple_stream";

/// Initial buffering threshold before switching a simple query to streaming.
const SIMPLE_STREAM_INIT_BYTES: usize = OUTPUT_HIGH_WATER_BYTES;

/// Target flat-encoded byte budget per streamed simple-query chunk.
const SIMPLE_STREAM_CHUNK_BYTES: usize = OUTPUT_HIGH_WATER_BYTES;

/// Builds borrowed wire rows directly from flat-encoded output buffers.
fn build_flat_row_li<'a>(
  buf: &'a [u8],
  span_li: &[(u32, u32)],
  row_cnt: usize,
  col_cnt: usize,
) -> Vec<DataRowFieldList<'a>> {
  let mut out = Vec::with_capacity(row_cnt);
  for row_idx in 0..row_cnt {
    let base = row_idx.saturating_mul(col_cnt);
    let end = base.saturating_add(col_cnt);
    let Some(row_spans) = span_li.get(base..end) else {
      break;
    };
    let field_li: Vec<Option<&'a [u8]>> = row_spans
      .iter()
      .map(|&(pos, len)| {
        if pos == FLAT_NULL_START {
          None
        } else {
          let start = pos as usize;
          buf.get(start..start.saturating_add(len as usize))
        }
      })
      .collect();
    out.push(Cow::Owned(field_li));
  }
  out
}

type ReboundPlan = (
  Rc<EmbedCatalog>,
  Rc<CachedPlanEntry>,
  Option<Vec<OwnedDatum>>,
);

/// Prebound single-statement execution inputs for non-streaming simple queries.
struct PreboundSimpleReq<'a> {
  text: &'a str,
  parsed: &'a Parsed<'a>,
  stmt_id: StmtId,
  catalog: Rc<EmbedCatalog>,
  entry: Rc<CachedPlanEntry>,
  param_li: Vec<OwnedDatum>,
  literal_li_bound: bool,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

fn dml_target_could_be_view(catalog: &EmbedCatalog, arena: &AstArena<'_>, stmt_id: StmtId) -> bool {
  let relation = match arena.stmt(stmt_id) {
    Stmt::Insert(insert) => insert.relation,
    Stmt::Update(update) => update.relation,
    Stmt::Delete(delete) => delete.relation,
    _ => return false,
  };
  let Some(last) = arena.list_slice(relation).last().copied() else {
    return false;
  };
  let Node::Ident(ident) = arena.node(last) else {
    return true;
  };
  let name = ident.as_str();
  catalog
    .view_li
    .iter()
    .any(|view| view.name.as_str().eq_ignore_ascii_case(name))
}

/// Builds wire column descriptions from session output metadata.
fn build_col_li<'a>(
  name_li: &'a [String],
  ty_li: &[SqlType],
  tymod_li: &[i32],
  fmt_li: &[FormatCode],
) -> Vec<FieldDescription<'a>> {
  name_li
    .iter()
    .zip(ty_li.iter())
    .enumerate()
    .map(|(i, (name, ty))| {
      let fmt = fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
      FieldDescription::new(name, *ty, fmt).with_type_mod(tymod_li.get(i).copied().unwrap_or(-1))
    })
    .collect()
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Releases any previously parked simple-query stream without leaking its txn.
  pub(super) async fn reap_simple_stream(&mut self) -> PgResult<()> {
    let Some(mut removed) = self.plan.portal.remove(SIMPLE_STREAM_PORTAL) else {
      return Ok(());
    };
    let mut reset_res = Ok(());
    if let Some(stream) = removed.stream.take() {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit {
        reset_res = self.discard_idle_txn(budget).await;
      } else if explicit {
        self.txn.state = TransactionStatus::FailedTransaction;
      }
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      Self::finish_execution(&engine, session_pid, budget).await;
    }
    self.reset_output();
    reset_res
  }

  /// Checks whether a cached single-statement plan may stream over the simple wire path.
  fn is_simple_stream_candidate(&self, entry: &CachedPlanEntry) -> bool {
    let plan = &entry.plan;
    if !entry.can_fast_exec
      || entry.col_ty_li.is_empty()
      || !portal_stream::is_readonly_select_plan(plan)
    {
      return false;
    }
    if self.txn.after_trigger.borrow().has_pending_deferred() {
      return false;
    }
    // Keep the zero-transaction PK point-select fast path on `execute_simple`.
    let zero_txn_pk = !self.txn.explicit
      && self.txn.shared.is_none()
      && self.default_isolation_level().is_read_committed()
      && matches!(
        entry.plan.node(entry.plan.root()),
        Some(PlanNode::Project { .. } | PlanNode::Sort { .. } | PlanNode::Limit { .. })
      )
      && entry
        .point_fast
        .as_ref()
        .is_some_and(|fast| fast.lock.is_none());
    !zero_txn_pk
  }

  async fn acquire_prebound_table_locks(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    entry: &CachedPlanEntry,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let mut skip_finish_locks = false;
    let lock_res = match self.try_acquire_cached_weak_locks(
      &entry.table_locks,
      entry.point_update.is_some(),
      budget,
    ) {
      Some(res) => {
        skip_finish_locks = res.is_ok()
          && !entry.table_locks.is_write
          && entry.point_fast.as_ref().is_some_and(|f| f.lock.is_none());
        res
      }
      None => match pinned(|| self.acquire_statement_table_locks(parsed, stmt_id, budget)).await {
        Ok(()) => {
          if self.txn.state == TransactionStatus::Idle {
            pinned(|| self.guard_statement_table_locks_retry(budget, abort)).await
          } else {
            Ok(())
          }
        }
        Err(diag) => Err(diag),
      },
    };
    if let Err(diag) = lock_res {
      if self.txn.state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      return self
        .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
        .await
        .map(|()| false);
    }
    Ok(skip_finish_locks)
  }

  /// Executes a prebound non-streaming single statement with cached weak-lock bypass.
  async fn exec_prebound_simple(&mut self, req: PreboundSimpleReq<'_>) -> PgResult<()> {
    Box::pin(async move {
      let PreboundSimpleReq {
        text,
        parsed,
        stmt_id,
        catalog,
        entry,
        param_li,
        literal_li_bound,
        budget,
        abort,
      } = req;
      let skip_finish_locks = self
        .acquire_prebound_table_locks(parsed, stmt_id, &entry, budget, abort)
        .await?;
      let run_req = Self::entry_plan_run_req(
        &entry,
        catalog,
        DispatchReq {
          sql: text,
          budget,
          abort,
          max_row: None,
          param_li,
          result_fmt_li: &[],
        },
      );
      let outcome = self.run_prebound_planned(run_req, literal_li_bound).await;
      if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      if !skip_finish_locks || outcome.is_err() || self.has_session_table_locks() {
        return self.finish_statement_locks(budget, outcome).await;
      }
      outcome
    })
    .await
  }

  /// Pulls chunks until `byte_limit` or EOF, then flat-encodes them into `self.output`.
  async fn fill_simple_flat_chunk(
    &mut self,
    stream: &mut PortalStream<B, P>,
    byte_limit: usize,
  ) -> PgResult<bool> {
    shrink_flat_buf(&mut self.output.out_flat_buf);
    shrink_flat_span_li(&mut self.output.out_flat_span_li);
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = stream.col_ty_li.len();
    let cancel_tok = self.cancel_token();
    let mut eof = false;
    let mut chunk_li: Vec<DataChunk> = Vec::new();
    let mut est_byte = 0usize;
    let mut pull_err: Option<Box<PgDiag>> = None;
    loop {
      let chunk_res = match &cancel_tok {
        Some(token) => {
          match select(
            pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx),
            token.aborted(),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(()) => {
              pull_err = Some(self.remote_cancel_diag());
              break;
            }
          }
        }
        None => pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await,
      };
      match chunk_res {
        Ok(Some(chunk)) => {
          if let Err(err) = diag::check_deadline(stream.budget) {
            pull_err = Some(err);
            break;
          }
          let chunk_rows = chunk.row_len();
          if chunk_rows == 0 {
            continue;
          }
          est_byte = est_byte.saturating_add(chunk.byte_len());
          stream.row_cnt = stream.row_cnt.saturating_add(chunk_rows);
          chunk_li.push(chunk);
          if est_byte >= byte_limit {
            break;
          }
        }
        Ok(None) => {
          eof = true;
          break;
        }
        Err(err) => {
          if let ExecError::Store(ref store_err) = err
            && is_schema_fence_err(store_err)
          {
            self.txn.stale_schema_hit = true;
          }
          pull_err = Some(exec_diag(err));
          break;
        }
      }
    }
    if let Some(diag) = pull_err {
      return Err(diag);
    }
    self.encode_flat_chunk_li(
      &mut chunk_li,
      Rc::clone(&stream.col_name_li),
      Rc::clone(&stream.col_ty_li),
      Rc::clone(&stream.col_tymod_li),
      &[],
    )?;
    Ok(eof)
  }

  /// Executes a buffered simple query, reusing single-parse fast paths when possible.
  pub(super) async fn execute_simple_buffered_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    match self
      .execute_simple_stream_mode(sql, timeout, abort, false, false)
      .await?
    {
      SimpleStreamStart::Buffered(out) => Ok(out),
      SimpleStreamStart::Streaming { .. } => {
        Err(internal("unexpected streaming result for simple query"))
      }
    }
  }

  /// Executes a simple query, streaming large read-only `SELECT`s chunk by chunk.
  pub(super) async fn execute_simple_stream_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    flat: bool,
  ) -> PgResult<SimpleStreamStart<'s>> {
    self
      .execute_simple_stream_mode(sql, timeout, abort, flat, true)
      .await
  }

  fn current_flat_row_li(&self) -> Vec<DataRowFieldList<'_>> {
    build_flat_row_li(
      &self.output.out_flat_buf,
      &self.output.out_flat_span_li,
      self.output.out_flat_row_cnt,
      self.output.out_flat_col_cnt,
    )
  }

  fn current_col_li(&self) -> Vec<FieldDescription<'_>> {
    build_col_li(
      self
        .output
        .col_name_li
        .as_deref()
        .map_or(&[][..], Vec::as_slice),
      self
        .output
        .col_ty_li
        .as_deref()
        .map_or(&[][..], Vec::as_slice),
      self
        .output
        .col_tymod_li
        .as_deref()
        .map_or(&[][..], Vec::as_slice),
      &self.output.col_fmt_li,
    )
  }

  async fn finish_simple_stream_err(&mut self, diag: Box<PgDiag>) -> Box<PgDiag> {
    let res = self.abort_if_in_txn(Err(diag)).await;
    match self
      .finish_statement_locks(TimeoutBudget::empty(), res)
      .await
    {
      Err(err) => err,
      Ok(()) => internal("finish_statement_locks dropped error"),
    }
  }

  async fn rebind_simple_stream_stale(
    &mut self,
    text: &str,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<ReboundPlan> {
    let res: PgResult<ReboundPlan> = async {
      let catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
      let (entry, literal_li) =
        self.bind_planned_parsed(&catalog, text, &[], Some((parsed, stmt_id)))?;
      self.check_read_only_plan(&entry.plan)?;
      Ok((catalog, entry, literal_li))
    }
    .await;
    match res {
      Ok(rebound) => Ok(rebound),
      Err(diag) => Err(self.finish_simple_stream_err(diag).await),
    }
  }

  async fn execute_simple_single_body(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
    allow_stream: bool,
  ) -> PgResult<bool> {
    self.reset_output();
    pinned(|| self.flush_table_lock_releases(budget)).await?;
    if self.txn.state == TransactionStatus::Idle && self.has_session_table_locks() {
      pinned(|| self.release_table_locks_durable(budget)).await?;
    }
    self.sync_plugin_scope();
    if text.is_empty() {
      return Ok(false);
    }
    let parsed = match parse(text) {
      Ok(parsed) => parsed,
      Err(err) => {
        if self.txn.host_batch {
          self.check_host_batch_stmt(None)?;
        }
        return self
          .abort_if_in_txn(Err(Box::new(
            PgDiag::new(err.sqlstate(), err.message.clone()).with_position(err.char_pos),
          )))
          .await;
      }
    };
    if self.txn.host_batch {
      self.check_host_batch_stmt(Some(&parsed))?;
    }
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(false);
    };
    macro_rules! run_cancellable_dispatch {
      ($fut:expr) => {{
        let cancel = self.cancel_token();
        let dispatch = Box::pin($fut);
        match cancel {
          Some(token) => match select(dispatch, token.aborted()).await {
            Either::Left(outcome) => outcome.map(|()| false),
            Either::Right(()) => {
              let _ = pinned(|| self.abort_statement()).await;
              Err(self.remote_cancel_diag())
            }
          },
          None => dispatch.await.map(|()| false),
        }
      }};
    }
    let cacheable_dml_or_select = parsed.stmt_li.len() == 1
      && matches!(
        parsed.stmt(stmt_id),
        Stmt::Select(_) | Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_) | Stmt::Merge(_)
      )
      && !is_tier2_stmt(&parsed, stmt_id, text)
      && !select_has_into(&parsed, stmt_id)
      && !(matches!(parsed.stmt(stmt_id), Stmt::Select(_))
        && repl_pub::is_repl_pub_candidate(text));
    if !cacheable_dml_or_select {
      return run_cancellable_dispatch!(self.dispatch_parsed_single(
        &parsed,
        stmt_id,
        DispatchReq {
          sql: text,
          budget,
          abort,
          max_row: None,
          param_li: Vec::new(),
          result_fmt_li: &[],
        },
      ));
    }
    self
      .abort_if_in_txn(self.check_read_only_ast(&parsed, stmt_id))
      .await?;
    let cat_res = pinned(|| self.catalog_snapshot(budget)).await;
    let mut catalog = self.abort_if_in_txn(cat_res).await?;
    if dml_target_could_be_view(&catalog, &parsed.arena, stmt_id) {
      return run_cancellable_dispatch!(self.dispatch_parsed_locked(
        &parsed,
        stmt_id,
        DispatchReq {
          sql: text,
          budget,
          abort,
          max_row: None,
          param_li: Vec::new(),
          result_fmt_li: &[],
        },
      ));
    }
    let bound = match self.bind_planned_parsed(&catalog, text, &[], Some((&parsed, stmt_id))) {
      Ok(bound) => Ok(bound),
      Err(diag) if self.stale_bind_retry(&diag) => {
        match pinned(|| self.refresh_stale_catalog(budget)).await {
          Ok(refreshed) => {
            catalog = refreshed;
            self.bind_planned_parsed(&catalog, text, &[], Some((&parsed, stmt_id)))
          }
          Err(err) => Err(err),
        }
      }
      Err(diag) => Err(diag),
    };
    let (mut entry, mut literal_li) = self.abort_if_in_txn(bound).await?;
    self
      .abort_if_in_txn(self.check_read_only_plan(&entry.plan))
      .await?;
    let mut literal_li_bound = literal_li.is_some();
    let mut retried_stale = false;
    loop {
      if !allow_stream || !self.is_simple_stream_candidate(&entry) {
        self
          .exec_prebound_simple(PreboundSimpleReq {
            text,
            parsed: &parsed,
            stmt_id,
            catalog,
            entry,
            param_li: literal_li.unwrap_or_default(),
            literal_li_bound,
            budget,
            abort,
          })
          .await?;
        return Ok(false);
      }
      let _ = self
        .acquire_prebound_table_locks(&parsed, stmt_id, &entry, budget, abort)
        .await?;
      let mut stream = match self
        .open_portal_stream(Self::entry_plan_run_req(
          &entry,
          catalog,
          DispatchReq {
            sql: text,
            budget,
            abort,
            max_row: None,
            param_li: literal_li.unwrap_or_default(),
            result_fmt_li: &[],
          },
        ))
        .await
      {
        Ok(stream) => stream,
        Err(diag) => {
          if !retried_stale && self.take_stale_schema_retry() {
            retried_stale = true;
            (catalog, entry, literal_li) = self
              .rebind_simple_stream_stale(text, &parsed, stmt_id, budget)
              .await?;
            literal_li_bound = literal_li.is_some();
            continue;
          }
          return Err(self.finish_simple_stream_err(diag).await);
        }
      };
      let eof = match self
        .fill_simple_flat_chunk(&mut stream, SIMPLE_STREAM_INIT_BYTES)
        .await
      {
        Ok(eof) => eof,
        Err(diag) => {
          let explicit = stream.explicit;
          let stale = !retried_stale && self.take_stale_schema_retry();
          drop(stream);
          let diag = if explicit {
            self.txn.state = TransactionStatus::FailedTransaction;
            diag
          } else {
            self.discard_idle_txn_with_primary(budget, diag).await
          };
          self.reset_output();
          if stale {
            retried_stale = true;
            (catalog, entry, literal_li) = self
              .rebind_simple_stream_stale(text, &parsed, stmt_id, budget)
              .await?;
            literal_li_bound = literal_li.is_some();
            continue;
          }
          return Err(self.finish_simple_stream_err(diag).await);
        }
      };
      if eof {
        let tag = match self.finish_portal_stream(stream).await {
          Ok(tag) => tag,
          Err(diag) => return Err(self.finish_simple_stream_err(diag).await),
        };
        if self.txn.state == TransactionStatus::Idle && self.has_session_table_locks() {
          let _ = self.finish_statement_locks(budget, Ok(())).await;
        }
        self.output.out_tag = tag;
        return Ok(false);
      }
      // Large result set: park the stream and emit the initial buffered chunk.
      self.plan.portal.insert(
        SIMPLE_STREAM_PORTAL.to_owned(),
        Portal {
          active: true,
          stream: Some(stream),
          ..Default::default()
        },
      );
      return Ok(true);
    }
  }

  async fn execute_simple_stream_mode<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    flat: bool,
    allow_stream: bool,
  ) -> PgResult<SimpleStreamStart<'s>> {
    Box::pin(async move {
      self.reap_simple_stream().await?;
      let stmt_li = split_statement(sql);
      let first_stmt = match stmt_li.as_slice() {
        [first_stmt]
          if self.txn.state != TransactionStatus::FailedTransaction
            && self.output.copy_out_stream.is_none()
            && self.output.copy_in_state.is_none() =>
        {
          first_stmt
        }
        _ => {
          return self
            .execute_simple_mode_inner(sql, timeout, abort, flat)
            .await
            .map(SimpleStreamStart::Buffered);
        }
      };
      let stripped = strip_comment(first_stmt);
      let text = stripped.trim().trim_end_matches(';').trim();
      self.env.stmt_now_micro = now_us();
      let metric = Rc::clone(&self.env.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let budget = self.statement_budget(timeout);
      self.reap_copy_out(timeout).await;
      let prep = self
        .begin_execution(session_pid, text, Self::needs_cluster_view(text), timeout)
        .await;
      if let Err(diag) = prep {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() || self.cancel_token().is_some_and(|token| token.is_aborted()) {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(self.remote_cancel_diag());
      }
      let outcome =
        Box::pin(self.execute_simple_single_body(text, budget, abort, allow_stream)).await;
      match outcome {
        Ok(false) => {
          Self::finish_execution(&engine, session_pid, timeout).await;
          self.note_statement_done();
          Ok(SimpleStreamStart::Buffered(
            self.render_single_simple_output(flat),
          ))
        }
        Ok(true) => Ok(SimpleStreamStart::Streaming {
          col_li: self.current_col_li(),
          first_row_li: self.current_flat_row_li(),
        }),
        Err(diag) => {
          Self::finish_execution(&engine, session_pid, timeout).await;
          self.reset_output();
          Err(diag)
        }
      }
    })
    .await
  }

  /// Pulls the next bounded chunk from an active simple-query stream.
  pub(super) async fn next_simple_chunk_inner<'s>(
    &'s mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamChunk<'s>> {
    Box::pin(async move {
      let Some(mut portal) = self.plan.portal.remove(SIMPLE_STREAM_PORTAL) else {
        return Ok(SimpleStreamChunk::End {
          row_li: Vec::new(),
          cmd_tag: Cow::Borrowed(""),
        });
      };
      let Some(mut stream) = portal.stream.take() else {
        return Ok(SimpleStreamChunk::End {
          row_li: Vec::new(),
          cmd_tag: Cow::Borrowed(""),
        });
      };
      let budget = self.statement_budget(timeout);
      stream.budget = budget;
      stream.abort = abort.clone();
      stream.exec_ctx.budget = budget;
      stream.exec_ctx.abort = Some(abort.clone());
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let eof = match self
        .fill_simple_flat_chunk(&mut stream, SIMPLE_STREAM_CHUNK_BYTES)
        .await
      {
        Ok(eof) => eof,
        Err(diag) => {
          let explicit = stream.explicit;
          drop(stream);
          let diag = if explicit {
            self.txn.state = TransactionStatus::FailedTransaction;
            diag
          } else {
            self.discard_idle_txn_with_primary(budget, diag).await
          };
          Self::finish_execution(&engine, session_pid, budget).await;
          self.reset_output();
          return Err(diag);
        }
      };
      if eof {
        let tag = match self.finish_portal_stream(stream).await {
          Ok(tag) => tag,
          Err(diag) => {
            let _ = self
              .finish_statement_locks(TimeoutBudget::empty(), Ok(()))
              .await;
            Self::finish_execution(&engine, session_pid, budget).await;
            self.reset_output();
            return Err(diag);
          }
        };
        if self.txn.state == TransactionStatus::Idle && self.has_session_table_locks() {
          let _ = self.finish_statement_locks(budget, Ok(())).await;
        }
        Self::finish_execution(&engine, session_pid, budget).await;
        self.note_statement_done();
        return Ok(SimpleStreamChunk::End {
          row_li: self.current_flat_row_li(),
          cmd_tag: Cow::Owned(tag),
        });
      }
      portal.stream = Some(stream);
      self
        .plan
        .portal
        .insert(SIMPLE_STREAM_PORTAL.to_owned(), portal);
      Ok(SimpleStreamChunk::Rows(self.current_flat_row_li()))
    })
    .await
  }
}
