//! Simple-query statement batch execution.

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{prelude::*, *};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Moves the current statement's output buffers into one `MultiOut`.
  pub(super) fn take_current_multi_out(&mut self) -> MultiOut {
    MultiOut {
      col_name_li: take(&mut self.output.col_name_li),
      col_ty_li: take(&mut self.output.col_ty_li),
      col_tymod_li: take(&mut self.output.col_tymod_li),
      col_fmt_li: take(&mut self.output.col_fmt_li),
      flat_buf: take(&mut self.output.out_flat_buf),
      flat_span_li: take(&mut self.output.out_flat_span_li),
      flat_row_cnt: take(&mut self.output.out_flat_row_cnt),
      flat_col_cnt: take(&mut self.output.out_flat_col_cnt),
      tag: take(&mut self.output.out_tag),
      copy_out: take(&mut self.output.out_copy),
      copy_in: take(&mut self.output.out_copy_in),
    }
  }

  /// Stores the current statement output as a single-element `multi_out` and renders it.
  pub(super) fn render_single_simple_output(&mut self, flat: bool) -> Vec<ExecOutput<'_>> {
    let out = self.take_current_multi_out();
    self.output.multi_out.clear();
    if self.output.multi_out.capacity() > 16 {
      self.output.multi_out.shrink_to(16);
    }
    self.output.multi_out.push(out);
    self
      .output
      .multi_out
      .iter()
      .map(|item| {
        if flat {
          item.to_flat_output(0, item.row_cnt(), false)
        } else {
          item.to_output(0, item.row_cnt(), false)
        }
      })
      .collect()
  }

  /// Runs the statement batch after [`Self::begin_execution`] marked it active.
  pub(super) async fn execute_simple_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    flat: bool,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      let stmt_li = split_statement(sql);
      self.output.multi_out.clear();
      if self.output.multi_out.capacity() > 16 {
        self.output.multi_out.shrink_to(16);
      }
      self.output.multi_out.reserve(stmt_li.len().max(1));
      for text in stmt_li {
        self.reset_output();
        if abort.is_aborted() || self.cancel_token().is_some_and(|token| token.is_aborted()) {
          let _ = pinned(|| self.abort_statement()).await;
          return Err(self.remote_cancel_diag());
        }
        let budget = self.statement_budget(timeout);
        let cancel = self.cancel_token();
        let dispatch = Box::pin(self.dispatch(DispatchReq {
          sql: text,
          budget,
          abort,
          max_row: None,
          param_li: Vec::new(),
          result_fmt_li: &[],
        }));
        let result = if let Some(token) = cancel {
          match select(dispatch, token.aborted()).await {
            Either::Left(outcome) => outcome,
            Either::Right(()) => {
              let _ = pinned(|| self.abort_statement()).await;
              Err(self.remote_cancel_diag())
            }
          }
        } else {
          dispatch.await
        };
        result?;
        self.note_statement_done();
        let out = self.take_current_multi_out();
        self.output.multi_out.push(out);
      }
      Ok(
        self
          .output
          .multi_out
          .iter()
          .map(|out| {
            if flat {
              out.to_flat_output(0, out.row_cnt(), false)
            } else {
              out.to_output(0, out.row_cnt(), false)
            }
          })
          .collect(),
      )
    })
    .await
  }
}
