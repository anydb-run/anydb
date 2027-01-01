//! repl portion of the active session state machine.

use core::{future::poll_fn, mem::take, task::Poll};

use anydb_pg_proto::ProtoError;
use hio::yield_now;

use super::*;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Finishes a replication stream and logs any lease or GC cleanup failure.
  async fn finish_repl_stream(&self, stream: &mut R::Stream, abort: &AbortToken, context: &str) {
    if let Err(diag) = stream.finish(abort).await {
      log::warn!(
        "anydb_pg_server: replication stream finish failed ({context}) for pid {}: {} ({})",
        self.pid,
        diag.message,
        diag.sqlstate
      );
    }
  }

  /// Rolls back any pending SQL session state after a replication abort or timeout.
  async fn abort_sql_rollback(&mut self, context: &str) -> Option<Box<PgDiag>> {
    match self.session.abort_and_rollback().await {
      Ok(()) => None,
      Err(diag) => {
        log::warn!(
          "anydb_pg_server: replication {context} rollback failed for pid {}: {} ({})",
          self.pid,
          diag.message,
          diag.sqlstate
        );
        Some(diag)
      }
    }
  }

  /// Runs one replication command.
  pub(super) async fn repl_query(&mut self, sql: &str) -> Result<Control> {
    let Some(mut repl) = self.repl.take() else {
      let diag = PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "replication handler is not available",
      );
      encode::send_error(&mut self.conn, &diag)?;
      return Ok(Control::StopBatch);
    };
    match self.repl_command(&mut repl, sql).await {
      Ok(control) => {
        self.repl = Some(repl);
        Ok(control)
      }
      Err(err) => {
        // An early transport or encoding failure must still release the
        // temporary slots owned by this connection instead of leaking them
        // until their cluster-wide lease TTL expires.
        repl.cleanup().await;
        Err(err)
      }
    }
  }

  /// Runs the command against one detached replication handler.
  async fn repl_command(&mut self, repl: &mut R, sql: &str) -> Result<Control> {
    let budget = self.timeout.statement_budget_now();
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      pinned(|| repl.handle_command(&self.auth, sql, budget, &abort)),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(outcome)) => self.repl_outcome(outcome, &abort).await,
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        Ok(Control::StopBatch)
      }
      timeout::Race::Abort => {
        let rollback_err = self.abort_sql_rollback("abort").await;
        if self.shutdown_terminate().await? {
          self.sync_txn();
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        let diag = rollback_err
          .filter(|err| err.sqlstate == SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN)
          .map_or_else(timeout::cancel_diag, |err| *err);
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        let rollback_err = self.abort_sql_rollback("timeout").await;
        let diag = if kind.is_fatal() {
          timeout::timeout_diag(kind)
        } else {
          rollback_err
            .filter(|err| err.sqlstate == SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN)
            .map_or_else(|| timeout::timeout_diag(kind), |err| *err)
        };
        encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(kind))?;
        self.sync_txn();
        if kind.is_fatal() {
          Ok(Control::Close)
        } else {
          self.rearm_cancel();
          Ok(Control::StopBatch)
        }
      }
    }
  }

  /// Encodes one replication command result.
  pub(super) async fn repl_outcome<'s>(
    &mut self,
    outcome: ReplOutcome<'s, R::Stream>,
    abort: &AbortToken,
  ) -> Result<Control> {
    match outcome {
      ReplOutcome::Done { tag } => {
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::RowSet {
        col_li,
        row_li,
        tag,
      } => {
        encode::send_row_description(&mut self.conn, &col_li)?;
        encode::send_row_list(&mut self.conn, &row_li)?;
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::Stream(mut stream) => {
        if abort.is_aborted() {
          // The stream acquired its replication slot lease together with the
          // outcome; a session cancelled before the copy loop starts must
          // release that lease instead of dropping it until its TTL expires.
          self
            .finish_repl_stream(&mut stream, abort, "abort before stream")
            .await;
          self.sync_txn();
          return Ok(Control::Close);
        }
        pinned(|| self.stream_loop(&mut stream, abort)).await
      }
    }
  }

  /// Drains one `CopyBoth` replication stream while reading subscriber feedback.
  ///
  /// Outbound frames are flushed before the loop waits for more input, so a
  /// subscriber receives `CopyBothResponse` and small `CopyData` frames without
  /// waiting for the 64 KiB batch threshold.
  ///
  /// The inbound path uses the same receive path as the command loop; mixing
  /// read styles would leave the readiness cache
  /// and the driver window out of step. A frame that is already partially
  /// buffered is drained before the outbound stream is polled again, so a
  /// cancelled read can only have been parked in the readiness wait, never in
  /// the middle of a transfer that `TransferGuard` would poison.
  pub(super) async fn stream_loop(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Control> {
    let result = self.stream_loop_inner(stream, abort).await;
    if result.is_err() {
      // Any transport failure must still release the CDC stream, slot lease and
      // GC safe point while preserving the primary transport error.
      self
        .finish_repl_stream(stream, abort, "transport failure")
        .await;
    }
    result
  }

  /// Body of `stream_loop`, split out so every exit runs the `finish` guard.
  pub(super) async fn stream_loop_inner(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Control> {
    const REPL_FAIR_QUOTA: usize = 8;
    let threshold = self.conn.stream.cfg().flush_threshold;
    let mut force_inbound = false;
    loop {
      if abort.is_aborted() || self.driver_abort.is_aborted() {
        self.finish_repl_stream(stream, abort, "aborted").await;
        return Ok(Control::Close);
      }
      // Inbound phase: drain already-buffered or previously notified frames
      // without issuing a throwaway `wait_readable` registration every turn.
      let inbound_ready = take(&mut force_inbound) || self.conn.stream.has_buffered_input();
      if inbound_ready {
        for _ in 0..REPL_FAIR_QUOTA {
          if let Some(control) = self.drain_repl_inbound(stream, abort).await? {
            return Ok(control);
          }
          if !self.conn.stream.has_buffered_input() {
            break;
          }
        }
      }

      // Outbound phase: forward at most `REPL_FAIR_QUOTA` ready frames per turn
      // before yielding back to inbound checks so sustained `CopyData` cannot
      // starve `StandbyStatusUpdate`, `CopyDone`, or `Terminate`.
      let mut outbound_full = true;
      for _ in 0..REPL_FAIR_QUOTA {
        enum OutStep {
          Queued { flush_now: bool },
          End,
          Err(Box<PgDiag>),
          Abort,
          YieldInbound,
        }
        let step = {
          let mut next_fut = pin!(stream.next_frame(abort));
          let immediate = poll_fn(|cx| match next_fut.as_mut().poll(cx) {
            Poll::Ready(out) => Poll::Ready(Some(out)),
            Poll::Pending => Poll::Ready(None),
          })
          .await;
          let outcome = match immediate {
            Some(out) => Either::Right(Either::Left(out)),
            None => {
              if self.conn.stream.pending_out() > 0 {
                self.conn.flush().await?;
              }
              if self.conn.stream.has_buffered_input() {
                force_inbound = true;
                outbound_full = false;
                break;
              }
              let driver_abort = self.driver_abort.clone();
              select(
                self.conn.wait_readable(),
                select(next_fut, select(abort.aborted(), driver_abort.aborted())),
              )
              .await
            }
          };
          match outcome {
            Either::Left(res) => {
              res?;
              OutStep::YieldInbound
            }
            Either::Right(Either::Left(Ok(Some(frame)))) => {
              let flush_now = matches!(frame, ReplFrame::CopyBothStart);
              self.send_repl_frame(frame)?;
              OutStep::Queued { flush_now }
            }
            Either::Right(Either::Left(Ok(None))) => OutStep::End,
            Either::Right(Either::Left(Err(diag))) => OutStep::Err(diag),
            Either::Right(Either::Right(_)) => OutStep::Abort,
          }
        };
        match step {
          OutStep::YieldInbound => {
            force_inbound = true;
            outbound_full = false;
            break;
          }
          OutStep::Queued { flush_now } => {
            if flush_now || self.conn.stream.pending_out() >= threshold {
              self.conn.flush().await?;
            }
          }
          OutStep::End => {
            if abort.is_aborted() {
              self
                .finish_repl_stream(stream, abort, "aborted at stream end")
                .await;
              return Ok(Control::Close);
            }
            return self.finish_copy(stream, abort).await;
          }
          OutStep::Err(diag) => {
            encode::send_error(&mut self.conn, &diag)?;
            self.conn.flush().await?;
            self
              .finish_repl_stream(stream, abort, "outbound error")
              .await;
            return Ok(Control::StopBatch);
          }
          OutStep::Abort => {
            self
              .finish_repl_stream(stream, abort, "outbound abort")
              .await;
            return Ok(Control::Close);
          }
        }
      }

      // Sustained synchronous outbound readiness never reaches the `None =>`
      // select branch above, so probe socket readability and yield one turn to
      // sibling tasks after each full outbound quota.
      if outbound_full && !self.conn.stream.has_buffered_input() {
        let driver_abort = self.driver_abort.clone();
        match select(
          self.conn.wait_readable(),
          select(yield_now(), select(abort.aborted(), driver_abort.aborted())),
        )
        .await
        {
          Either::Left(res) => {
            res?;
            force_inbound = true;
          }
          Either::Right(Either::Left(())) => {}
          Either::Right(Either::Right(_)) => {
            self
              .finish_repl_stream(stream, abort, "outbound yield abort")
              .await;
            return Ok(Control::Close);
          }
        }
      }
    }
  }

  /// Drains one inbound frontend frame through the bounded reader and applies it.
  async fn drain_repl_inbound(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Option<Control>> {
    let inbound = match self.read_body_bounded(None, false).await? {
      ReadWait::Frame(true) => self.conn.try_read_buffered_frame()?.map(|frame| {
        self.read_buf.clear();
        self.read_buf.extend_from_slice(frame.body);
        frame.tag
      }),
      ReadWait::Frame(false) => None,
      ReadWait::Deadline | ReadWait::Abort => {
        self
          .finish_repl_stream(stream, abort, "inbound wait stop")
          .await;
        return Ok(Some(Control::Close));
      }
    };
    self.handle_repl_inbound(inbound, stream, abort).await
  }

  /// Applies one inbound frontend frame of a replication stream.
  ///
  /// Returns `Some(control)` when the copy session ends; `None` continues.
  pub(super) async fn handle_repl_inbound(
    &mut self,
    inbound: Option<u8>,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Option<Control>> {
    match inbound {
      Some(b'd') => {
        if let Err(diag) = stream.on_standby_status(&self.read_buf, abort).await {
          encode::send_error(&mut self.conn, &diag)?;
          self
            .finish_repl_stream(stream, abort, "standby status error")
            .await;
          return Ok(Some(Control::StopBatch));
        }
      }
      Some(b'X') => {
        self
          .finish_repl_stream(stream, abort, "client terminate")
          .await;
        return Ok(Some(Control::Close));
      }
      Some(b'c') => {
        let control = self.finish_copy(stream, abort).await?;
        return Ok(Some(control));
      }
      Some(b'f') => {
        let diag = match encode::parse_fe_body(b'f', &self.read_buf, AuthKind::Password) {
          Ok(FeMessage::CopyFail { message }) => {
            let mut copy_diag = if message.is_empty() {
              PgDiag::new(SQLSTATE_QUERY_CANCELED, "COPY failed")
            } else {
              PgDiag::new(SQLSTATE_QUERY_CANCELED, format!("COPY failed: {message}"))
            };
            if let Err(finish_diag) = stream.finish(abort).await {
              log::warn!(
                "anydb_pg_server: replication copy fail finish failed for pid {}: {} ({})",
                self.pid,
                finish_diag.message,
                finish_diag.sqlstate
              );
              copy_diag = *finish_diag;
            }
            copy_diag
          }
          Ok(_) => {
            self
              .finish_repl_stream(stream, abort, "unexpected CopyFail decode")
              .await;
            PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, "unexpected frontend message")
          }
          Err(err) => {
            self
              .finish_repl_stream(stream, abort, "malformed CopyFail")
              .await;
            match err {
              Error::Proto(ProtoError::Utf8(_)) => PgDiag::new(
                SQLSTATE_PROTOCOL_VIOLATION,
                "invalid UTF-8 in CopyFail message",
              ),
              other => other.diag(),
            }
          }
        };
        encode::send_error(&mut self.conn, &diag)?;
        self.conn.flush().await?;
        return Ok(Some(Control::StopBatch));
      }
      Some(tag) => {
        self
          .finish_repl_stream(stream, abort, "unexpected frontend tag")
          .await;
        let diag = PgDiag::new(
          SQLSTATE_PROTOCOL_VIOLATION,
          format!("unexpected frontend message 0x{tag:02x} during replication"),
        );
        encode::send_error(&mut self.conn, &diag)?;
        self.conn.flush().await?;
        return Ok(Some(Control::Close));
      }
      None => {
        self.finish_repl_stream(stream, abort, "inbound eof").await;
        return Ok(Some(Control::Close));
      }
    }
    Ok(None)
  }

  /// Ends the copy session with `CopyDone` and `COPY 0`, or sends an
  /// `ErrorResponse` when `stream.finish` fails instead of faking success.
  pub(super) async fn finish_copy(
    &mut self,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Control> {
    if let Err(diag) = stream.finish(abort).await {
      log::warn!(
        "replication copy finish failed for pid {}: {} ({})",
        self.pid,
        diag.message,
        diag.sqlstate
      );
      encode::send_error(&mut self.conn, &diag)?;
      self.conn.flush().await?;
      return Ok(Control::StopBatch);
    }
    encode::send_be(&mut self.conn, &BeMessage::CopyDone)?;
    encode::send_command(&mut self.conn, "COPY 0")?;
    self.conn.flush().await?;
    Ok(Control::Continue)
  }

  /// Encodes one outbound replication frame into the pending write segment.
  pub(super) fn send_repl_frame(&mut self, frame: ReplFrame<'_>) -> Result<()> {
    match frame {
      ReplFrame::CopyBothStart => encode::send_be(
        &mut self.conn,
        &BeMessage::CopyBothResponse(CopyResponse {
          binary: false,
          column_format_li: Cow::Borrowed(&[]),
        }),
      ),
      ReplFrame::CopyData(data) => encode::send_be(&mut self.conn, &BeMessage::CopyData(data)),
    }
  }
}
