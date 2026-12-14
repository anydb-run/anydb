//! query portion of the active session state machine.

use super::{wire_mode::WireMode, *};

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Executes one `SimpleQuery` message.
  pub(super) async fn simple_query(&mut self, sql: &str) -> Result<Control> {
    self.mode = WireMode::Idle;
    let frag_li = match query::split_simple(sql) {
      Ok(frag_li) => frag_li,
      Err(diag) => {
        if self.txn != TransactionStatus::Idle {
          self.mark_failed().await;
        }
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        encode::send_ready(&mut self.conn, self.txn)?;
        return Ok(Control::StopBatch);
      }
    };
    if self.repl.is_some() && frag_li.len() == 1 && R::is_repl_cmd(frag_li[0].text) {
      let control = self.repl_query(frag_li[0].text).await?;
      if matches!(control, Control::Close) {
        return Ok(Control::Close);
      }
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      return Ok(Control::StopBatch);
    }
    // A multi-statement simple query runs in one implicit transaction, so a
    // later failure rolls back the earlier writes instead of auto-committing
    // them independently.
    if frag_li.len() > 1
      && self.txn == TransactionStatus::Idle
      && frag_li.iter().all(|frag| {
        sql_is_batchable(frag.text)
          && !(self.repl.is_some() && R::is_repl_cmd(frag.text))
          && guc::detect_guc_cmd(frag.text).is_none()
      })
    {
      let budget = self.timeout.statement_budget_now();
      let abort = self.cancel.token.clone();
      match timeout::race(
        self.session.begin_simple_batch(budget, &abort),
        budget,
        &abort,
      )
      .await
      {
        timeout::Race::Done(Ok(())) => {}
        timeout::Race::Done(Err(diag)) => {
          encode::send_error(&mut self.conn, &diag)?;
          self.sync_txn();
          encode::send_ready(&mut self.conn, self.txn)?;
          return Ok(Control::StopBatch);
        }
        timeout::Race::Abort => {
          if self.shutdown_terminate().await? {
            return Ok(Control::Close);
          }
          self.rearm_cancel();
          encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
          self.sync_txn();
          encode::send_ready(&mut self.conn, self.txn)?;
          return Ok(Control::StopBatch);
        }
        timeout::Race::Timeout(kind) => {
          self.registry.abort(self.pid);
          if kind.is_fatal() {
            // A fatal deadline (idle-in-transaction/session) ends the
            // connection; continuing the batch would keep a doomed session
            // alive after the executor already aborted it.
            self.rollback().await;
            encode::send_diag(
              &mut self.conn,
              &timeout::timeout_diag(kind),
              timeout::timeout_severity(kind),
            )?;
            return Ok(Control::Close);
          }
          self.mark_failed().await;
          encode::send_diag(
            &mut self.conn,
            &timeout::timeout_diag(kind),
            timeout::timeout_severity(kind),
          )?;
          self.rearm_cancel();
          self.sync_txn();
          encode::send_ready(&mut self.conn, self.txn)?;
          return Ok(Control::StopBatch);
        }
      }
      let mut commit = true;
      for frag in frag_li {
        match self.run_fragment(frag.text, frag.char_base).await? {
          Control::Continue => {}
          Control::StopBatch => {
            commit = false;
            break;
          }
          Control::Close => {
            let _ = self.session.end_simple_batch(false).await;
            return Ok(Control::Close);
          }
        }
      }
      if self.mode.copy_in_extended().is_some() {
        return Ok(Control::StopBatch);
      }
      if let Err(diag) = self.session.end_simple_batch(commit).await {
        encode::send_error(&mut self.conn, &diag)?;
      }
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      return Ok(Control::StopBatch);
    }
    if frag_li.is_empty() {
      encode::send_be(&mut self.conn, &BeMessage::EmptyQueryResponse)?;
    } else {
      for frag in frag_li {
        match self.run_fragment(frag.text, frag.char_base).await? {
          Control::Continue => {}
          Control::StopBatch => break,
          Control::Close => return Ok(Control::Close),
        }
      }
    }
    if self.mode.copy_in_extended().is_some() {
      return Ok(Control::StopBatch);
    }
    self.sync_txn();
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Runs one fragment of a simple query.
  pub(super) async fn run_fragment(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    // A failed transaction must reach the executor so it answers `25P02`
    // instead of the front end silently applying a server-owned GUC.
    if self.txn != TransactionStatus::FailedTransaction
      && let Some(cmd) = guc::detect_guc_cmd(sql)
    {
      return self.apply_guc(cmd).await;
    }
    if let Some(_snapshot) = query::set_transaction_snapshot(sql)
      && self.txn == TransactionStatus::Idle
    {
      let diag = PgDiag::new(
        SQLSTATE_ACTIVE_SQL_TXN,
        "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
      )
      .with_hint("Start a transaction block with BEGIN first.");
      encode::send_error(&mut self.conn, &diag)?;
      self.sync_txn();
      return Ok(Control::StopBatch);
    }
    if self.repl.is_some() && R::is_repl_cmd(sql) {
      return self.repl_query(sql).await;
    }
    // PostgreSQL warns when `SET LOCAL` runs outside a transaction block. The
    // executor still treats it as a no-op.
    if is_set_local(sql) && self.session.txn_status() == TransactionStatus::Idle {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new("25P01", "SET LOCAL can only be used in transaction blocks"),
        Severity::Warning,
      )?;
    }
    self.run_statement(sql, char_base).await
  }

  /// Runs one SQL statement through the executor.
  pub(super) async fn run_statement(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      self.session.execute_simple(sql, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(out_li)) => {
        let mut copy_out = false;
        let mut syncs_guc = false;
        for out in &out_li {
          syncs_guc |= output_syncs_guc(out);
          encode::send_output(&mut self.conn, out).await?;
          match out {
            ExecOutput::CopyIn { .. } => {
              self.mode.enter_copy_in(false);
              self.copy_budget = Some(budget);
              self.refresh_timeout();
              self.sync_txn();
              return Ok(Control::StopBatch);
            }
            ExecOutput::CopyOut(_) => copy_out = true,
            ExecOutput::RowSet(_) | ExecOutput::Command { .. } => {}
          }
        }
        drop(out_li);
        if syncs_guc {
          self.sync_guc_from_session()?;
        }
        if copy_out {
          let control = self.stream_copy_out(budget, &abort, false).await?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        self.refresh_timeout();
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => {
        // During shutdown the executor's cooperative cancellation is reported
        // as the administrator FATAL, not as an ordinary query error.
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        // The executor may surface a cancel as an ordinary error instead of
        // the raced abort; disarm the token so the next read is not mistaken
        // for a terminate and the connection stays open.
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &query::offset_diag(*diag, char_base))?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        if kind.is_fatal() {
          self.rollback().await;
        } else {
          self.mark_failed().await;
        }
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        if kind.is_fatal() {
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        self.sync_txn();
        Ok(Control::StopBatch)
      }
    }
  }

  /// Applies a server-owned GUC command.
  pub(super) async fn apply_guc(&mut self, cmd: GucCmd) -> Result<Control> {
    match cmd {
      GucCmd::Show => self.send_show_guc()?,
      GucCmd::Set(value) => {
        let text = if value { GUC_ON } else { GUC_OFF };
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, text).await {
          if self.txn != TransactionStatus::Idle {
            self.mark_failed().await;
            self.sync_txn();
          }
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        guc::set_defer_autoid(&mut self.guc, value);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
      GucCmd::Reset => {
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, GUC_ON).await {
          if self.txn != TransactionStatus::Idle {
            self.mark_failed().await;
            self.sync_txn();
          }
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        guc::reset_defer_autoid(&mut self.guc);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
    }
    Ok(Control::Continue)
  }

  /// Replies to `SHOW anydb.on_conflict_defer_autoid`.
  pub(super) fn send_show_guc(&mut self) -> Result<()> {
    let field = FieldDescription::new(ON_CONFLICT_DEFER_AUTOID, SqlType::Text, FormatCode::Text);
    encode::send_row_description(&mut self.conn, slice::from_ref(&field))?;
    let value = guc::defer_autoid_text(&self.guc);
    let field_li = [Some(value.as_bytes())];
    let row: DataRowFieldList<'_> = Cow::Borrowed(&field_li);
    encode::send_row_list(&mut self.conn, slice::from_ref(&row))?;
    encode::send_command(&mut self.conn, GucCmd::Show.tag())
  }
}
