//! Simple-query statement batch execution.

use super::{prelude::*, *};

impl EmbedSqlSession {
  /// Runs the statement batch after [`Self::begin_execution`] marked it active.
  pub(super) async fn execute_simple_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      let stmt_li = split_statement(sql);
      self.multi_out.clear();
      self.multi_out.reserve(stmt_li.len().max(1));
      for text in stmt_li {
        self.reset_output();
        if abort.is_aborted() || self.cancel_token().is_some_and(|token| token.is_aborted()) {
          let _ = pinned(|| self.abort_statement()).await;
          return Err(self.remote_cancel_diag());
        }
        let started = Instant::now();
        let budget = stricter(timeout, self.budget_at(started));
        let result = match self.cancel_token() {
          Some(token) => {
            match select(
              Box::pin(self.dispatch(DispatchReq {
                sql: text,
                budget,
                abort,
                max_row: None,
                param_li: Vec::new(),
                result_fmt_li: &[],
              })),
              token.aborted(),
            )
            .await
            {
              Either::Left(result) => result,
              Either::Right(()) => {
                let _ = pinned(|| self.abort_statement()).await;
                return Err(self.remote_cancel_diag());
              }
            }
          }
          None => {
            Box::pin(self.dispatch(DispatchReq {
              sql: text,
              budget,
              abort,
              max_row: None,
              param_li: Vec::new(),
              result_fmt_li: &[],
            }))
            .await
          }
        };
        result?;
        let out = MultiOut {
          col_name_li: take(&mut self.col_name_li),
          col_ty_li: take(&mut self.col_ty_li),
          col_tymod_li: take(&mut self.col_tymod_li),
          col_fmt_li: take(&mut self.col_fmt_li),
          row_li: take(&mut self.out_row_li),
          flat_buf: take(&mut self.out_flat_buf),
          flat_span_li: take(&mut self.out_flat_span_li),
          flat_row_cnt: take(&mut self.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.out_flat_col_cnt),
          tag: take(&mut self.out_tag),
          copy_out: take(&mut self.out_copy),
          copy_in: take(&mut self.out_copy_in),
        };
        self.multi_out.push(out);
      }
      self.flush_usage();
      // Move COPY TO chunks into the streaming cursor before rendering the
      // borrowed output headers.
      self.active_copy_out.clear();
      self.copy_out_off = 0;
      for entry in &mut self.multi_out {
        if let Some(copy) = entry.copy_out.as_mut() {
          self.active_copy_out = take(&mut copy.chunk_li);
          break;
        }
      }
      Ok(
        self
          .multi_out
          .iter()
          .map(|out| out.to_output(0, out.row_cnt(), false))
          .collect(),
      )
    })
    .await
  }
}
