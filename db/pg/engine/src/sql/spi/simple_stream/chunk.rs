//! Chunk-pulling and stream reaping helpers for simple-query streaming.

use anydb_exec::Error as ExecError;
use anydb_pg_proto::{DataRowFieldList, SimpleStreamChunk};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{SIMPLE_STREAM_CHUNK_BYTES, SIMPLE_STREAM_PORTAL};
use crate::sql::{
  exec_bridge::{exec_diag, is_schema_fence_err, pull_portal_fut},
  output::{shrink_flat_buf, shrink_flat_span_li},
  prelude::*,
  *,
};

/// Builds borrowed wire rows directly from flat-encoded output buffers.
pub(super) fn build_flat_row_li<'a>(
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

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Releases any previously parked simple-query stream without leaking its txn or locks.
  pub(in crate::sql) async fn reap_simple_stream(&mut self) -> PgResult<()> {
    let Some(mut removed) = self.plan.portal.remove(SIMPLE_STREAM_PORTAL) else {
      return Ok(());
    };
    let skip_finish_locks = removed.skip_finish_locks;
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
      reset_res = self
        .finish_stream_locks(budget, skip_finish_locks, reset_res)
        .await;
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      Self::finish_execution(&engine, session_pid, budget).await;
    }
    self.reset_output();
    reset_res
  }

  pub(super) async fn finish_stream_locks(
    &mut self,
    budget: TimeoutBudget,
    skip_finish_locks: bool,
    outcome: PgResult<()>,
  ) -> PgResult<()> {
    if (!skip_finish_locks || outcome.is_err() || self.has_session_table_locks())
      && self.txn.state == TransactionStatus::Idle
    {
      return self.finish_statement_locks(budget, outcome).await;
    }
    outcome
  }

  async fn finish_stream_chunk_err(
    &mut self,
    engine: &Rc<EngineCtx<B, P>>,
    session_pid: u32,
    budget: TimeoutBudget,
    diag: Box<PgDiag>,
  ) -> Box<PgDiag> {
    let diag = match self
      .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
      .await
    {
      Err(err) => err,
      Ok(()) => internal("finish_statement_locks dropped error"),
    };
    Self::finish_execution(engine, session_pid, budget).await;
    self.reset_output();
    diag
  }

  /// Pulls chunks until `byte_limit` or EOF, then flat-encodes them into `self.output`.
  pub(super) async fn fill_simple_flat_chunk(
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

  /// Pulls the next bounded chunk from an active simple-query stream.
  pub(in crate::sql) async fn next_simple_chunk_inner<'s>(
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
      let skip_finish_locks = portal.skip_finish_locks;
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
          return Err(
            self
              .finish_stream_chunk_err(&engine, session_pid, budget, diag)
              .await,
          );
        }
      };
      if eof {
        let tag = match self.finish_portal_stream(stream).await {
          Ok(tag) => tag,
          Err(diag) => {
            return Err(
              self
                .finish_stream_chunk_err(&engine, session_pid, budget, diag)
                .await,
            );
          }
        };
        let lock_res = self
          .finish_stream_locks(budget, skip_finish_locks, Ok(()))
          .await;
        Self::finish_execution(&engine, session_pid, budget).await;
        lock_res?;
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
