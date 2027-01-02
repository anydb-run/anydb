//! Session teardown and idle dehydration.

use anydb_pg_err::SQLSTATE_ADMIN_SHUTDOWN;
use hio_exec::{cold_pin, try_now_ms};

use super::{wire_mode::WireMode, *};
use crate::{ADMIN_SHUTDOWN_MSG, idle::PendingOverlay};

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Sends every notification queued for this session and reports whether any
  /// frame was written. Raises an observable warning on notification queue overflow (`GV8_10`).
  pub(super) fn send_notification_li(&mut self) -> Result<bool> {
    let notification_li = self.session.take_notification_li();
    let overflow = self.session.take_notification_overflow();
    let mut wrote = !notification_li.is_empty();
    for item in &notification_li {
      encode::send_be(
        &mut self.conn,
        &BeMessage::NotificationResponse {
          process_id: item.process_id,
          channel: item.channel.as_str(),
          payload: item.payload.as_str(),
        },
      )?;
    }
    if overflow {
      encode::send_diag(
        &mut self.conn,
        &PgDiag::new(
          "54000",
          "session async LISTEN notification queue overflowed; notifications dropped",
        ),
        Severity::Warning,
      )?;
      wrote = true;
    }
    Ok(wrote)
  }

  /// Dehydrates the session into an idle connection.
  pub(super) async fn finish_idle(mut self) -> Result<RunEnd> {
    if self.shutting_down.get() || self.driver_abort.is_aborted() {
      // A session that goes idle after shutdown started is closed with the
      // same `FATAL 57P01` the driver sends to every parked connection. The
      // normal close path then releases the lease and the cancel entry too,
      // instead of only dropping the registry entry.
      let pid = self.pid;
      let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
      let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
      let _ = self.conn.flush().await;
      self.cleanup_closed().await;
      return Ok(RunEnd::Closed { pid });
    }
    // A replication handler may still own temporary slots; releasing them here
    // keeps dehydration from silently dropping connection-scoped slots.
    let replication = self.repl.is_some();
    if let Some(mut repl) = self.repl.take() {
      repl.cleanup().await;
    }
    let idle_timeout_ms = self.timeout.effective.idle_session_ms;
    let deadline_ms = match idle_deadline_ms(idle_timeout_ms) {
      Ok(deadline_ms) => deadline_ms,
      Err(err) => {
        self.cleanup_closed().await;
        return Err(err);
      }
    };
    let Self {
      conn,
      auth,
      bypass_rls,
      foreign_key_checks,
      session,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      guc,
      prep,
      deep_idle,
      registry,
      driver_abort,
      ..
    } = self;
    registry.remove(pid);
    let mut guc_delta = session.guc_delta();
    if !guc::defer_autoid_enabled(&guc) {
      guc::push_setting(&mut guc_delta, ON_CONFLICT_DEFER_AUTOID, GUC_OFF);
    }
    let admitted = session.admitted_at();
    let login_role_oid = session.login_role_oid();
    drop(session);
    let secret = cancel.secret;
    let peer = conn.peer;
    let Ok(state) = conn.into_idle() else {
      return Ok(RunEnd::Closed { pid });
    };
    let IdleState { io, tls, .. } = state;
    let deep_delay_ms = u64::try_from(deep_idle.as_millis()).unwrap_or(u64::MAX);
    let guc = (!guc_delta.setting_li.is_empty()).then(|| Box::new(guc_delta));
    let prep = (!prep.is_empty()).then(|| Box::new(prep));
    let pending = (guc.is_some() || prep.is_some()).then(|| Box::new(PendingOverlay { guc, prep }));
    let tenant_id = Some(auth.tenant_id);
    let session = PgIdleSession {
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth,
      bypass_rls,
      foreign_key_checks,
      pending,
      peer,
      idle_timeout_ms,
      login_role_oid,
      admitted,
    };
    let tls = match tls {
      IdleTls::Plain => SpiIdleTls::Plain,
      IdleTls::Ktls => SpiIdleTls::Ktls,
      IdleTls::UserTls(state) => SpiIdleTls::UserTls(state),
    };
    Ok(RunEnd::Idle(Box::new(SpiIdleParkReq {
      io: NetTcpStream::new(io),
      tls,
      abort: driver_abort,
      session,
      idle_timeout_ms,
      deep_delay_ms,
      tenant_id,
      deadline_ms,
    })))
  }

  /// Ends a closed session.
  pub(super) async fn finish_closed(mut self) -> Result<RunEnd> {
    self.cleanup_closed().await;
    Ok(RunEnd::Closed { pid: self.pid })
  }

  /// Releases every resource of a session that is ending for any reason.
  pub(super) async fn cleanup_closed(&mut self) {
    // A disconnect aborts in-flight work before the rollback can observe it,
    // matching the cancel plane so no executor call keeps running.
    self.registry.abort(self.pid);
    if self.mode.copy_in_extended().is_some() {
      let _ = self.session.copy_in_abort().await;
      self.mode = WireMode::Idle;
    }
    // A disconnected replication session must not leave its TEMPORARY slots
    // behind until the cluster-wide lease TTL expires.
    if let Some(mut repl) = self.repl.take() {
      repl.cleanup().await;
    }
    self.rollback().await;
    self.registry.remove(self.pid);
    let _ = self.conn.shutdown().await;
  }

  /// Rolls back uncommitted work and releases pessimistic locks.
  pub(super) async fn rollback(&mut self) {
    if let Err(err) = self.session.abort_and_rollback().await {
      log::debug!("anydb_pg_server: rollback failed: {err:?}");
    }
  }

  /// Terminates the session with `FATAL 57P01` when shutdown already began.
  ///
  /// Returns `true` when the control flow must close the connection.
  #[inline]
  pub(super) async fn shutdown_terminate(&mut self) -> Result<bool> {
    if !self.session.is_terminated() && !self.shutting_down.get() && !self.driver_abort.is_aborted()
    {
      return Ok(false);
    }
    cold_pin(|| self.shutdown_terminate_slow()).await
  }

  #[cold]
  pub(super) async fn shutdown_terminate_slow(&mut self) -> Result<bool> {
    self.rollback().await;
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
    let _ = self.conn.flush().await;
    Ok(true)
  }

  /// Preserve a cancelled storage commit's diagnostic when the wire timer
  /// wins the race. Other cleanup errors cannot change the initiating error.
  pub(super) async fn interrupt_execution(&mut self, kind: Option<TimeoutKind>) -> PgDiag {
    if let Some(kind) = kind {
      self.registry.abort(self.pid);
      if kind.is_fatal() {
        self.rollback().await;
        return timeout::timeout_diag(kind);
      }
    }
    match self.session.mark_failed().await {
      Err(diag) if diag.sqlstate == SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN => return *diag,
      Err(err) => log::debug!("anydb_pg_server: mark_failed failed: {err:?}"),
      Ok(()) => {}
    }
    kind.map_or_else(timeout::cancel_diag, timeout::timeout_diag)
  }

  /// Marks an active explicit transaction aborted or rolls back an implicit statement.
  pub(super) async fn mark_failed(&mut self) {
    if let Err(err) = self.session.mark_failed().await {
      log::debug!("anydb_pg_server: mark_failed failed: {err:?}");
    }
  }

  /// Replaces an aborted registration so a later statement starts cleanly.
  ///
  /// A live registration is left untouched: re-arming it would drop a cancel
  /// that races the end of the previous statement.
  pub(super) fn rearm_cancel(&mut self) {
    rearm_registration(
      &self.registry,
      &mut self.cancel,
      self.pid,
      self.conn_epoch,
      self.proto_ver,
    );
  }

  /// Mirrors the executor GUCs into the wire store and emits `ParameterStatus`
  /// for every tracked parameter whose advertised value changed.
  pub(super) fn sync_guc_from_session(&mut self) -> Result<()> {
    let Self {
      conn,
      auth,
      session,
      guc,
      ..
    } = self;
    guc::sync_from_session_with(guc, session, auth, |wire, value| {
      encode::send_parameter(conn, wire, value)
    })
  }

  /// Refreshes the transaction state from the executor.
  pub(super) fn sync_txn(&mut self) {
    let status = self.session.txn_status();
    match status {
      TransactionStatus::Idle => self.timeout.end_txn(),
      TransactionStatus::InTransaction | TransactionStatus::FailedTransaction => {
        self.timeout.begin_txn_now()
      }
    }
    self.txn = status;
  }

  /// Re-resolves the timeout policy after a GUC change.
  pub(super) fn refresh_timeout(&mut self) {
    let cfg = self.session.timeout_cfg();
    let ceiling = identity_ceiling(self.auth.timeout_ceiling_ms);
    self.timeout.refresh(
      cfg,
      ceiling,
      TimeoutCeiling::default(),
      TimeoutCeiling::default(),
    );
  }
}

/// Computes the absolute idle deadline when `idle_timeout_ms` is active.
///
/// Propagates executor clock failure instead of silently disabling
/// `idle_session_timeout`.
#[doc(hidden)]
pub fn idle_deadline_ms(idle_timeout_ms: u64) -> Result<Option<DeadlineMs>> {
  if idle_timeout_ms == 0 {
    return Ok(None);
  }
  let now = try_now_ms().map_err(|_| Error::State("executor monotonic clock unavailable"))?;
  Ok(Some(DeadlineMs::new(now.saturating_add(idle_timeout_ms))))
}

pub(super) fn identity_ceiling(ms: u64) -> TimeoutCeiling {
  if ms == 0 || ms == u64::MAX {
    TimeoutCeiling::default()
  } else {
    TimeoutCeiling {
      statement_ms: ms,
      ..TimeoutCeiling::default()
    }
  }
}
