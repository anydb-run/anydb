//! extended portion of the active session state machine.

use super::*;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Handles `Parse`.
  pub(super) async fn do_parse(
    &mut self,
    stmt: &str,
    sql: &str,
    param_oid_li: &[Oid],
  ) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    if !self.prep.contains_key(stmt) && self.prep.len() >= PREP_CAP {
      encode::send_error(
        &mut self.conn,
        &PgDiag::new("54000", "too many prepared statements in this session"),
      )?;
      self.skip_until_sync = true;
      return Ok(Control::Continue);
    }
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      self.session.parse(stmt, sql, param_oid_li, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(())) => {
        prep_upsert(&mut self.prep, stmt, sql, param_oid_li);
        encode::send_be(&mut self.conn, &BeMessage::ParseComplete)?;
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => {
        // An administrator terminate ends the connection with the
        // administrator FATAL instead of an ordinary extended-query error.
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        // The executor may report a cancel as a plain parse error instead of
        // the raced abort; disarm the token so the next read stays open.
        self.rearm_cancel();
        self.pipeline_error(diag)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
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
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
      }
    }
  }

  /// Handles `Bind`.
  pub(super) async fn do_bind(
    &mut self,
    portal: &str,
    stmt: &str,
    param_format_li: &[FormatCode],
    param_li: &[Option<&[u8]>],
    result_format_li: &[FormatCode],
  ) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let req = BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li: param_li,
      result_format_li,
    };
    match self.session.bind(req).await {
      Ok(()) => {
        match self.portal_stmt.get_mut(portal) {
          Some(bound) => *bound = LocalHipStr::from(stmt),
          None => {
            if self.portal_stmt.len() >= PORTAL_LIMIT {
              self.portal_stmt.clear();
            }
            self
              .portal_stmt
              .insert(LocalHipStr::from(portal), LocalHipStr::from(stmt));
          }
        }
        encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag),
    }
  }

  /// Handles `Describe`.
  pub(super) async fn do_describe(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    match target {
      StatementOrPortal::Statement => match self.session.describe_stmt(name).await {
        Ok(desc) => {
          let field_li = desc.field_li;
          let show_key = if field_li.is_empty() {
            self.show_key_for(name, false)
          } else {
            None
          };
          encode::send_be(
            &mut self.conn,
            &BeMessage::ParameterDescription(Cow::Borrowed(&desc.param_oid_li)),
          )?;
          if let Some(key) = show_key {
            send_show_description(&mut self.conn, &key)
          } else {
            send_field_list(&mut self.conn, &field_li)
          }
        }
        Err(diag) => self.pipeline_error(diag),
      },
      StatementOrPortal::Portal => match self.session.describe_portal(name).await {
        Ok(field_li) => {
          let show_key = if field_li.is_empty() {
            self.show_key_for(name, true)
          } else {
            None
          };
          if let Some(key) = show_key {
            send_show_description(&mut self.conn, &key)
          } else {
            send_field_list(&mut self.conn, &field_li)
          }
        }
        Err(diag) => self.pipeline_error(diag),
      },
    }
  }

  /// Returns the setting name when `name` refers to a `SHOW` statement.
  ///
  /// Utility statements are not planned by the executor, so the embedded
  /// session cannot describe them at `Parse` time. The wire front end supplies
  /// the single text column PostgreSQL promises for `SHOW`, keeping the
  /// extended-query flow valid for drivers that bind before describing.
  pub(super) fn show_key_for(&self, name: &str, portal: bool) -> Option<String> {
    let stmt = if portal {
      self.portal_stmt.get(name)?.as_str()
    } else {
      name
    };
    let entry = self.prep.get(stmt)?;
    show_setting_key(&entry.sql)
  }

  /// Handles `Execute`.
  pub(super) async fn do_execute(&mut self, portal: &str, max_row: u32) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    let maybe_guc = self
      .portal_stmt
      .get(portal)
      .and_then(|stmt| self.prep.get(stmt.as_str()))
      .is_some_and(|entry| sql_syncs_guc(&entry.sql));
    let set_local = self
      .portal_stmt
      .get(portal)
      .and_then(|stmt| self.prep.get(stmt.as_str()))
      .is_some_and(|entry| is_set_local(&entry.sql));
    if set_local && self.session.txn_status() == TransactionStatus::Idle {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new("25P01", "SET LOCAL can only be used in transaction blocks"),
        Severity::Warning,
      )?;
    }
    let raced = timeout::race(
      self.session.execute_portal(portal, max_row, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(out)) => {
        encode::send_extended_output(&mut self.conn, &out)?;
        let copy_tag = match &out {
          ExecOutput::CopyIn { .. } => {
            self.copy_in = Some(true);
            None
          }
          ExecOutput::CopyOut(start) => Some(start.cmd_tag.to_string()),
          ExecOutput::RowSet(_) | ExecOutput::Command { .. } => None,
        };
        let syncs_guc = maybe_guc || output_syncs_guc(&out);
        drop(out);
        if let Some(tag) = copy_tag {
          let control = match self.stream_copy_out(&tag, budget, &abort).await {
            Ok(control) => control,
            Err(err) => {
              // An extended-protocol COPY failure must discard every later
              // frame until the client sends `Sync`.
              self.skip_until_sync = true;
              return Err(err);
            }
          };
          self.sync_guc_from_session()?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        // An extended-protocol `SET`/`RESET`/`DISCARD`/`ROLLBACK` bypasses
        // `apply_guc`, so mirror the executor value into the front-end state
        // used by `SHOW`.
        if syncs_guc {
          self.sync_guc_from_session()?;
        }
        self.refresh_timeout();
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => {
        // An administrator terminate ends the connection with the
        // administrator FATAL instead of an ordinary extended-query error.
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        // Disarm a cancel the executor reported as a plain execution error so
        // the session does not look terminated on the next read.
        self.rearm_cancel();
        self.pipeline_error(diag)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(Control::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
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
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
      }
    }
  }

  /// Handles `Close`.
  pub(super) async fn do_close(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let result = match target {
      StatementOrPortal::Statement => {
        self.prep.remove(name);
        self.portal_stmt.retain(|_, stmt| stmt.as_str() != name);
        self.session.close_stmt(name).await
      }
      StatementOrPortal::Portal => {
        self.portal_stmt.remove(name);
        self.session.close_portal(name).await
      }
    };
    match result {
      Ok(()) => {
        encode::send_be(&mut self.conn, &BeMessage::CloseComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag),
    }
  }

  /// Handles `Sync`.
  pub(super) async fn do_sync(&mut self) -> Result<Control> {
    self.skip_until_sync = false;
    self.in_pipeline = false;
    self.sync_txn();
    if self.txn == TransactionStatus::Idle {
      // Named portals end with their transaction, so the binding hints go too.
      self.portal_stmt.clear();
    }
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Reports an extended-protocol failure and skips until `Sync`.
  pub(super) fn pipeline_error(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    self.skip_until_sync = true;
    self.sync_txn();
    Ok(Control::Continue)
  }
}
