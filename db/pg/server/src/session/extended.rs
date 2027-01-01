//! extended portion of the active session state machine.

use anydb_base::{SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};

use super::{text::PREP_BYTE_CAP, wire_mode::WireMode, *};

/// Result of lazily re-parsing one restored prepared statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParseOutcome {
  /// The statement is parsed and may run.
  Ready,
  /// The error is already reported; skip until the next `Sync`.
  ErrorSkip,
  /// A fatal shutdown or timeout ends the connection.
  Close,
}

/// Evicts the coldest prepared statements from `prep` before `session.parse`
/// whenever adding or growing `stmt` would exceed `PREP_CAP` or `PREP_BYTE_CAP`.
pub(super) async fn evict_prep_for_parse<S: SqlSessionSpi>(
  session: &mut S,
  prep: &mut PrepTable,
  pending_parse: &mut HashSet<LocalHipStr<'static>>,
  portals: &mut PortalTable,
  stmt: &str,
  incoming_bytes: usize,
) -> PgResult<()> {
  if incoming_bytes > PREP_BYTE_CAP {
    return Err(Box::new(PgDiag::new(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "too many prepared statements in this session",
    )));
  }
  if prep.contains_key(stmt) {
    prep.touch(stmt);
    let old_bytes = prep.slot_bytes(stmt).unwrap_or(0);
    if incoming_bytes > old_bytes {
      let delta = incoming_bytes - old_bytes;
      while prep.len() > 1 && prep.total_bytes().saturating_add(delta) > PREP_BYTE_CAP {
        let Some((evicted, _)) = prep.pop_lru() else {
          break;
        };
        pending_parse.remove(evicted.as_str());
        portals.remove_stmt(evicted.as_str());
        session.close_stmt(evicted.as_str()).await?;
      }
    }
    return Ok(());
  }
  while !prep.is_empty()
    && (prep.len() >= PREP_CAP || prep.total_bytes().saturating_add(incoming_bytes) > PREP_BYTE_CAP)
  {
    let Some((evicted, _)) = prep.pop_lru() else {
      break;
    };
    pending_parse.remove(evicted.as_str());
    portals.remove_stmt(evicted.as_str());
    session.close_stmt(evicted.as_str()).await?;
  }
  Ok(())
}

/// Streams remaining rows after a mid-batch flush threshold crossing.
#[cold]
async fn send_row_tail(
  conn: &mut Conn,
  rest_li: &[DataRowFieldList<'_>],
  suspended: bool,
  cmd_tag: &str,
) -> Result<()> {
  let threshold = conn.stream.cfg().flush_threshold;
  conn.flush().await?;
  for row in rest_li {
    encode::send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
    if conn.stream.pending_out() >= threshold {
      conn.flush().await?;
    }
  }
  if suspended {
    encode::send_be(conn, &BeMessage::PortalSuspended)?;
  } else {
    encode::send_command(conn, cmd_tag)?;
  }
  Ok(())
}

/// Streams remaining flat-encoded rows after a mid-batch flush threshold crossing.
#[cold]
async fn send_flat_row_tail(
  conn: &mut Conn,
  batch: &FlatRowBatch<'_>,
  start_row: usize,
) -> Result<()> {
  conn.flush().await?;
  encode::send_flat_row_stream(conn, batch, start_row).await?;
  if batch.suspended {
    encode::send_be(conn, &BeMessage::PortalSuspended)?;
  } else {
    encode::send_command(conn, &batch.cmd_tag)?;
  }
  Ok(())
}

/// Sends the single-column `RowDescription` when `name` names a `SHOW`
/// statement without heap-allocating on non-`SHOW` commands.
///
/// Split out from `ActiveSession` so `do_describe` can borrow `conn`,
/// `portals`, and `prep` independently of `session` while `field_li` is live.
fn try_send_show_description(
  conn: &mut Conn,
  portals: &PortalTable,
  prep: &PrepTable,
  name: &str,
  portal: bool,
) -> Option<Result<Control>> {
  let stmt = if portal {
    portals.stmt_name(name)?
  } else {
    name
  };
  let entry = prep.get(stmt)?;
  show_setting_key_with(&entry.sql, |key| send_show_description(conn, key))
}

/// Tracks portal-to-statement bindings, keeping the unnamed portal out of the map.
#[derive(Default)]
pub(super) struct PortalTable {
  named: HashMap<LocalHipStr<'static>, LocalHipStr<'static>>,
  unnamed: Option<LocalHipStr<'static>>,
}

impl PortalTable {
  #[inline]
  pub(super) fn stmt_name(&self, portal: &str) -> Option<&str> {
    if portal.is_empty() {
      self.unnamed.as_deref()
    } else {
      self.named.get(portal).map(LocalHipStr::as_str)
    }
  }

  #[inline]
  pub(super) fn set(&mut self, portal: &str, stmt: &str) {
    if portal.is_empty() {
      self.unnamed = Some(LocalHipStr::from(stmt));
      return;
    }
    match self.named.get_mut(portal) {
      Some(bound) => *bound = LocalHipStr::from(stmt),
      None => {
        self
          .named
          .insert(LocalHipStr::from(portal), LocalHipStr::from(stmt));
      }
    }
  }

  #[inline]
  pub(super) fn check_capacity(&self, portal: &str) -> PgResult<()> {
    let has_slot = if portal.is_empty() {
      self.unnamed.is_some()
    } else {
      self.named.contains_key(portal)
    };
    let active_cnt = self.named.len() + usize::from(self.unnamed.is_some());
    if active_cnt >= PORTAL_LIMIT && !has_slot {
      return Err(Box::new(PgDiag::new(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "too many portals in this session",
      )));
    }
    Ok(())
  }

  #[inline]
  fn remove(&mut self, portal: &str) {
    if portal.is_empty() {
      self.unnamed = None;
    } else {
      self.named.remove(portal);
    }
  }

  #[inline]
  fn remove_stmt(&mut self, stmt: &str) {
    if self.unnamed.as_deref() == Some(stmt) {
      self.unnamed = None;
    }
    if !self.named.is_empty() {
      self.named.retain(|_, bound| bound.as_str() != stmt);
    }
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.unnamed.is_none() && self.named.is_empty()
  }

  #[inline]
  fn clear(&mut self) {
    self.unnamed = None;
    if !self.named.is_empty() {
      self.named.clear();
    }
  }
}

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Enters an extended-query pipeline without eagerly opening an implicit
  /// transaction; `do_execute` opens the batch when multi-statement or GUC
  /// semantics require one.
  pub(super) async fn begin_pipeline(&mut self) -> Result<Control> {
    if self.txn != TransactionStatus::Idle
      || self.mode.skip_until_sync()
      || self.mode.batch_open()
      || matches!(self.mode, WireMode::CopyIn(_))
    {
      return Ok(Control::Continue);
    }
    self.mode.enter_pipeline();
    Ok(Control::Continue)
  }

  /// Opens the implicit transaction of an extended-query pipeline.
  async fn open_pipeline_batch(&mut self) -> Result<Control> {
    if self.txn != TransactionStatus::Idle
      || self.mode.skip_until_sync()
      || self.mode.batch_open()
      || matches!(self.mode, WireMode::CopyIn(_))
    {
      return Ok(Control::Continue);
    }
    self.mode.enter_pipeline();
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    match timeout::race(
      self.session.begin_simple_batch(budget, &abort),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(())) => self.mode.begin_batch(),
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        self.mode.arm_skip();
        self.sync_txn();
      }
      timeout::Race::Abort => return pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => return pinned(|| self.finish_execute_timeout(kind)).await,
    }
    Ok(Control::Continue)
  }

  /// Re-parses one restored statement before its first use in this run.
  ///
  /// A fatal shutdown or timeout must still close the connection even though
  /// the caller is inside an extended-query pipeline, so the outcome is
  /// three-valued instead of a boolean that conflates "skip until Sync" with
  /// "close".
  async fn ensure_stmt_parsed(&mut self, stmt: &str) -> Result<ParseOutcome> {
    if self.pending_parse.is_empty() || !self.pending_parse.contains(stmt) {
      return Ok(ParseOutcome::Ready);
    }
    let Some((sql, param_oid_li)) = self
      .prep
      .get(stmt)
      .map(|entry| (entry.sql.clone(), entry.param_oid_li.clone()))
    else {
      self.pending_parse.remove(stmt);
      return Ok(ParseOutcome::Ready);
    };
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    match timeout::race(
      pinned(|| {
        self
          .session
          .parse(stmt, &sql, &param_oid_li, budget, &abort)
      }),
      budget,
      &abort,
    )
    .await
    {
      timeout::Race::Done(Ok(())) => {
        self.pending_parse.remove(stmt);
        Ok(ParseOutcome::Ready)
      }
      timeout::Race::Done(Err(diag)) => {
        self.pending_parse.remove(stmt);
        self.prep.remove(stmt);
        self.pipeline_error(diag).await?;
        Ok(ParseOutcome::ErrorSkip)
      }
      timeout::Race::Abort => {
        if self.shutdown_terminate().await? {
          return Ok(ParseOutcome::Close);
        }
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.mode.arm_skip();
        self.sync_txn();
        Ok(ParseOutcome::ErrorSkip)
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
          return Ok(ParseOutcome::Close);
        }
        self.rearm_cancel();
        self.mode.arm_skip();
        self.sync_txn();
        Ok(ParseOutcome::ErrorSkip)
      }
    }
  }

  /// Handles `Parse`.
  pub(super) async fn do_parse(
    &mut self,
    stmt: &str,
    sql: &str,
    param_oid_li: &[Oid],
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    let incoming_bytes = PrepTable::estimate_bytes(stmt.len(), sql.len(), param_oid_li.len());
    if let Err(diag) = evict_prep_for_parse(
      &mut self.session,
      &mut self.prep,
      &mut self.pending_parse,
      &mut self.portals,
      stmt,
      incoming_bytes,
    )
    .await
    {
      return pinned(|| self.finish_execute_err(diag)).await;
    }
    let budget = self.timeout.statement_budget_now();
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
        self.pending_parse.remove(stmt);
        encode::send_be(&mut self.conn, &BeMessage::ParseComplete)?;
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => pinned(|| self.finish_execute_err(diag)).await,
      timeout::Race::Abort => pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => pinned(|| self.finish_execute_timeout(kind)).await,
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
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    if !self.pending_parse.is_empty() && self.pending_parse.contains(stmt) {
      match pinned(|| self.ensure_stmt_parsed(stmt)).await? {
        ParseOutcome::Ready => {}
        ParseOutcome::ErrorSkip => return Ok(Control::Continue),
        ParseOutcome::Close => return Ok(Control::Close),
      }
    }
    // Reject an over-limit portal before the executor inserts it, so the
    // reported error leaves no half-bound portal behind.
    if let Err(diag) = self.portals.check_capacity(portal) {
      return pinned(|| self.pipeline_error(diag)).await;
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
        self.prep.touch(stmt);
        self.portals.set(portal, stmt);
        encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => pinned(|| self.pipeline_error(diag)).await,
    }
  }

  /// Handles `Describe`.
  pub(super) async fn do_describe(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    match target {
      StatementOrPortal::Statement => {
        if !self.pending_parse.is_empty() && self.pending_parse.contains(name) {
          match pinned(|| self.ensure_stmt_parsed(name)).await? {
            ParseOutcome::Ready => {}
            ParseOutcome::ErrorSkip => return Ok(Control::Continue),
            ParseOutcome::Close => return Ok(Control::Close),
          }
        }
        match self.session.describe_stmt(name).await {
          Ok(desc) => {
            self.prep.touch(name);
            let field_li = desc.field_li;
            encode::send_be(
              &mut self.conn,
              &BeMessage::ParameterDescription(Cow::Borrowed(&desc.param_oid_li)),
            )?;
            if field_li.is_empty()
              && let Some(res) =
                try_send_show_description(&mut self.conn, &self.portals, &self.prep, name, false)
            {
              return res;
            }
            send_field_list(&mut self.conn, &field_li)
          }
          Err(diag) => pinned(|| self.pipeline_error(diag)).await,
        }
      }
      StatementOrPortal::Portal => match self.session.describe_portal(name).await {
        Ok(field_li) => {
          if let Some(stmt) = self.portals.stmt_name(name) {
            self.prep.touch(stmt);
          }
          if field_li.is_empty()
            && let Some(res) =
              try_send_show_description(&mut self.conn, &self.portals, &self.prep, name, true)
          {
            return res;
          }
          send_field_list(&mut self.conn, &field_li)
        }
        Err(diag) => pinned(|| self.pipeline_error(diag)).await,
      },
    }
  }

  /// Handles `Execute`.
  pub(super) async fn do_execute(&mut self, portal: &str, max_row: u32) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    if !self.pending_parse.is_empty()
      && let Some(stmt) = self
        .portals
        .stmt_name(portal)
        .filter(|stmt| self.pending_parse.contains(*stmt))
        .map(LocalHipStr::from)
    {
      match pinned(|| self.ensure_stmt_parsed(stmt.as_str())).await? {
        ParseOutcome::Ready => {}
        ParseOutcome::ErrorSkip => return Ok(Control::Continue),
        ParseOutcome::Close => return Ok(Control::Close),
      }
    }
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    // Single portal+prepared lookup reusing flags precomputed at `Parse`.
    let (maybe_guc, set_local) = self
      .portals
      .stmt_name(portal)
      .and_then(|stmt| self.prep.get_touch(stmt))
      .map_or((false, false), |entry| {
        (entry.syncs_guc, entry.is_set_local)
      });
    if self.txn == TransactionStatus::Idle && !self.mode.batch_open() {
      let single_sync_next = self.conn.stream.peek_buffered_tag() == Some(b'S');
      if !single_sync_next || maybe_guc || set_local || max_row != 0 {
        if let Control::Close = self.open_pipeline_batch().await? {
          return Ok(Control::Close);
        }
        if self.mode.skip_until_sync() {
          return Ok(Control::Continue);
        }
      }
    }
    if set_local && self.session.txn_status() == TransactionStatus::Idle {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new(
          SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
          "SET LOCAL can only be used in transaction blocks",
        ),
        Severity::Warning,
      )?;
    }
    let raced = timeout::race(
      self
        .session
        .execute_portal_flat(portal, max_row, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(out)) => {
        match &out {
          ExecOutput::FlatRowSet(batch)
            if self.conn.stream.pending_out() < self.conn.stream.cfg().flush_threshold =>
          {
            let threshold = self.conn.stream.cfg().flush_threshold;
            let mut flushed = false;
            for row_idx in 0..batch.row_cnt {
              let Some(spans) = batch.row_spans(row_idx) else {
                return Err(Error::State("flat row batch spans out of bounds"));
              };
              encode::send_flat_data_row(&mut self.conn, batch.flat_buf, spans)?;
              if self.conn.stream.pending_out() >= threshold {
                pinned(|| send_flat_row_tail(&mut self.conn, batch, row_idx + 1)).await?;
                flushed = true;
                break;
              }
            }
            if !flushed {
              if batch.suspended {
                encode::send_be(&mut self.conn, &BeMessage::PortalSuspended)?;
              } else {
                encode::send_command(&mut self.conn, &batch.cmd_tag)?;
              }
            }
          }
          ExecOutput::RowSet(batch)
            if self.conn.stream.pending_out() < self.conn.stream.cfg().flush_threshold =>
          {
            let threshold = self.conn.stream.cfg().flush_threshold;
            let mut flushed = false;
            for (idx, row) in batch.row_li.iter().enumerate() {
              encode::send_be(
                &mut self.conn,
                &BeMessage::DataRow(Cow::Borrowed(row.as_ref())),
              )?;
              if self.conn.stream.pending_out() >= threshold {
                pinned(|| {
                  send_row_tail(
                    &mut self.conn,
                    &batch.row_li[idx + 1..],
                    batch.suspended,
                    &batch.cmd_tag,
                  )
                })
                .await?;
                flushed = true;
                break;
              }
            }
            if !flushed {
              if batch.suspended {
                encode::send_be(&mut self.conn, &BeMessage::PortalSuspended)?;
              } else {
                encode::send_command(&mut self.conn, &batch.cmd_tag)?;
              }
            }
          }
          _ => {
            pinned(|| encode::send_extended_output(&mut self.conn, &out)).await?;
          }
        }
        let copy_in = matches!(&out, ExecOutput::CopyIn { .. });
        let copy_out = matches!(&out, ExecOutput::CopyOut(_));
        let syncs_guc = maybe_guc || output_syncs_guc(&out);
        drop(out);
        // Read the implicit batch state before opening a COPY stream, because
        // entering `CopyIn` hides the pipeline state that defers GUC
        // `ParameterStatus` until `Sync`.
        let batch_open = self.mode.batch_open();
        if copy_in && syncs_guc {
          if batch_open {
            self.mode.mark_syncs_guc();
          } else {
            self.sync_guc_from_session()?;
          }
        }
        if copy_in {
          self.mode.enter_copy_in(true);
          self.copy_budget = Some(budget);
          self.conn.flush().await?;
          if syncs_guc {
            self.refresh_timeout();
          }
          self.sync_txn();
          return Ok(Control::Continue);
        }
        if copy_out {
          let control = match pinned(|| self.stream_copy_out(budget, &abort, true)).await {
            Ok(control) => control,
            Err(err) => {
              // An extended-protocol COPY failure must discard every later
              // frame until the client sends `Sync`.
              self.mode.arm_skip();
              return Err(err);
            }
          };
          if batch_open {
            if syncs_guc {
              self.mode.mark_syncs_guc();
            }
          } else {
            self.sync_guc_from_session()?;
          }
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        // An extended-protocol `SET`/`RESET`/`DISCARD`/`ROLLBACK` bypasses
        // `apply_guc`, so mirror the executor value into the front-end state
        // used by `SHOW`. Defer `ParameterStatus` until `Sync` when an
        // implicit pipeline batch is open so transient local values are not
        // advertised before commit or rollback restores them.
        if syncs_guc {
          if batch_open {
            self.mode.mark_syncs_guc();
          } else {
            self.sync_guc_from_session()?;
          }
          self.refresh_timeout();
        }
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => pinned(|| self.finish_execute_err(diag)).await,
      timeout::Race::Abort => pinned(|| self.finish_execute_abort()).await,
      timeout::Race::Timeout(kind) => pinned(|| self.finish_execute_timeout(kind)).await,
    }
  }

  #[cold]
  async fn finish_execute_err(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    // An administrator terminate ends the connection with the
    // administrator FATAL instead of an ordinary extended-query error.
    if self.shutdown_terminate().await? {
      return Ok(Control::Close);
    }
    // Disarm a cancel the executor reported as a plain execution error so
    // the session does not look terminated on the next read.
    self.rearm_cancel();
    self.pipeline_error(diag).await
  }

  #[cold]
  async fn finish_execute_abort(&mut self) -> Result<Control> {
    if self.shutdown_terminate().await? {
      return Ok(Control::Close);
    }
    let diag = self.interrupt_execution(None).await;
    self.rearm_cancel();
    encode::send_error(&mut self.conn, &diag)?;
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }

  #[cold]
  async fn finish_execute_timeout(&mut self, kind: TimeoutKind) -> Result<Control> {
    let diag = self.interrupt_execution(Some(kind)).await;
    encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(kind))?;
    if kind.is_fatal() {
      return Ok(Control::Close);
    }
    self.rearm_cancel();
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }

  /// Handles `Close`.
  pub(super) async fn do_close(
    &mut self,
    target: StatementOrPortal,
    name: &str,
  ) -> Result<Control> {
    if self.mode.skip_until_sync() {
      return Ok(Control::Continue);
    }
    let result = match target {
      StatementOrPortal::Statement => {
        self.prep.remove(name);
        self.portals.remove_stmt(name);
        self.session.close_stmt(name).await
      }
      StatementOrPortal::Portal => {
        self.portals.remove(name);
        self.session.close_portal(name).await
      }
    };
    match result {
      Ok(()) => {
        encode::send_be(&mut self.conn, &BeMessage::CloseComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag).await,
    }
  }

  /// Closes an implicit extended-query batch and refreshes timeout and GUC state.
  pub(super) async fn finish_sync_batch(&mut self, sync: wire_mode::SyncBatch) -> Result<()> {
    if sync.batch {
      if let Err(diag) = self.session.sync(sync.commit).await {
        encode::send_error(&mut self.conn, &diag)?;
      }
      self.refresh_timeout();
      if sync.syncs_guc {
        self.sync_guc_from_session()?;
      }
    }
    self.sync_txn();
    Ok(())
  }

  /// Handles `Sync`.
  ///
  /// A series that ends cleanly commits its implicit transaction; a series that
  /// reported an error rolls it back before the next `ReadyForQuery`.
  pub(super) async fn do_sync(&mut self) -> Result<Control> {
    let had_portals = !self.portals.is_empty();
    let sync = self.mode.take_sync();
    self.finish_sync_batch(sync).await?;
    if !sync.batch
      && had_portals
      && self.txn == TransactionStatus::Idle
      && let Err(diag) = self.session.sync(sync.commit).await
    {
      encode::send_error(&mut self.conn, &diag)?;
    }
    if self.txn == TransactionStatus::Idle {
      // Named portals end with their transaction, so the binding hints go too.
      self.portals.clear();
    }
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Reports an extended-protocol failure and skips until `Sync`.
  ///
  /// An error inside an explicit transaction block moves the executor to
  /// `FailedTransaction ('E')`, so later statements are rejected until `Sync`
  /// rolls the block back.
  pub(super) async fn pipeline_error(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    if self.txn != TransactionStatus::Idle {
      self.mark_failed().await;
    }
    self.mode.arm_skip();
    self.sync_txn();
    Ok(Control::Continue)
  }
}
