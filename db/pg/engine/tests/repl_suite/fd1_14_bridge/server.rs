//! In-process replication & SQL bridge server loop for FD1_14 real-publisher tests.

use core::{
  fmt::Display,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{io, rc::Rc, time::Duration};

use anydb_base::{OrgId, PgDiag, TimeoutBudget};
use anydb_pg_engine::{EmbedSqlSession, cdc_feed::BackgroundCdcFeed};
use anydb_pg_proto::{
  CopyOutStep, ExecOutput, ReplHandlerSpi, ReplOutcome, ReplStreamSpi, SqlSessionSpi, is_repl_cmd,
};
use anydb_pg_repl::{
  LsnTsoCodec, PgReplService, ReplBackend, ReplCommand, ReplConfig, SlotState, slot_key,
};
use anydb_pg_server::{Incoming, Listener};
use hio::{Either, select};
use hio_exec::sleep;
use hio_sync::{AbortSource, AbortToken};

use super::{
  BridgeShared, slot_state,
  wire::{
    StreamStep, carries_xlog_data, command_complete, copy_out_response, data_row, diag_io,
    error_body, io_other, keepalive_body, row_description, stream_step_of, txn_status_byte,
  },
};

/// Keepalive cadence of a live slot whose feed has nothing to send yet.
const IDLE_KEEPALIVE_INTERVAL: Duration = Duration::from_millis(250);

async fn maybe_advance_slot(shared: &Rc<BridgeShared>) -> io::Result<()> {
  let slot_name = { shared.advance_slot.borrow_mut().take() };
  let Some(slot_name) = slot_name else {
    return Ok(());
  };
  let backend = shared
    .engine
    .repl_backend_with::<BackgroundCdcFeed>(shared.org_id, shared.db_id.get());
  let key = slot_key(shared.org_id, shared.db_id.get(), &slot_name);
  let Some(raw) = backend.get(&key).await.map_err(io_other)? else {
    return Err(io::Error::other("prebuilt slot missing before start"));
  };
  let mut state = SlotState::decode(&raw).map_err(io_other)?;
  let next_ts = state
    .confirmed_commit_ts
    .max(state.snapshot_ts)
    .saturating_add(1);
  state
    .acknowledge(LsnTsoCodec::end_lsn(next_ts))
    .map_err(io_other)?;
  let encoded = state.encode().map_err(io_other)?;
  backend.put(&key, &encoded).await.map_err(io_other)?;
  *shared.advanced_lsn.borrow_mut() = Some(state.confirmed_flush_lsn);
  Ok(())
}

/// Slot a `START_REPLICATION` command streams from.
fn start_slot_name(query: &str) -> Option<String> {
  match anydb_pg_repl::parse(query) {
    Ok(ReplCommand::StartReplication(req)) => req.slot_name.map(|name| name.into_owned()),
    _ => None,
  }
}

/// Records the first failure of one connection, ignoring later duplicates.
fn record_conn_err(shared: &BridgeShared, conn_id: usize, err: impl Display) {
  let mut conn_err_li = shared.conn_err_li.borrow_mut();
  if !conn_err_li.iter().any(|(id, _)| *id == conn_id) {
    conn_err_li.push((conn_id, err.to_string()));
  }
}

/// Ends one publisher stream and reports a failed finish instead of dropping it.
///
/// A finish that fails leaves the slot lease and the GC safe point in an
/// unknown state, so the failure belongs in the connection diagnostics.
async fn finish_stream_checked<S: ReplStreamSpi>(
  shared: &BridgeShared,
  conn_id: usize,
  stream: &mut S,
  abort: &AbortToken,
) {
  if let Err(diag) = stream.finish(abort).await {
    let reason = format!("finish_error: {}", diag.message);
    shared
      .stream_end_li
      .borrow_mut()
      .push((conn_id, reason.clone()));
    record_conn_err(shared, conn_id, reason);
  }
}

async fn record_start_replication(shared: &BridgeShared, conn_id: usize, query: &str) {
  let slot_name = start_slot_name(query);
  let state = match slot_name {
    Some(name) => slot_state(&shared.engine, shared.org_id, shared.db_id, &name)
      .await
      .ok()
      .map(|slot| (slot.restart_lsn, slot.confirmed_flush_lsn, slot.snapshot_ts)),
    None => None,
  };
  shared
    .start_record_li
    .borrow_mut()
    .push((conn_id, query.to_owned(), state));
}

macro_rules! fail_query {
  ($conn:expr, $shared:expr, $diag:expr, $session:expr) => {{
    $shared
      .error_sqlstate_li
      .borrow_mut()
      .push($diag.sqlstate.to_owned());
    $conn
      .write_frame(b'E', &error_body(&$diag))
      .await
      .map_err(io_other)?;
    let status = txn_status_byte($session.txn_status());
    $conn.write_frame(b'Z', &[status]).await.map_err(io_other)?;
    $conn.flush().await.map_err(io_other)?;
  }};
}

macro_rules! ready_flush {
  ($conn:expr, $session:expr) => {{
    let status = txn_status_byte($session.txn_status());
    $conn.write_frame(b'Z', &[status]).await.map_err(io_other)?;
    $conn.flush().await.map_err(io_other)?;
  }};
}

/// Serves one real publisher (`PgReplService` plus `EmbedSqlSession`) on `listener`.
pub(super) async fn serve(listener: Listener, shared: Rc<BridgeShared>) -> io::Result<()> {
  let mut conn_id = 0usize;
  loop {
    let mut conn = match listener.accept().await.map_err(io_other)? {
      Incoming::Conn(conn) => conn,
      _ => return Err(io::Error::other("expected replication connection")),
    };
    conn_id = conn_id.saturating_add(1);
    let result: io::Result<()> = async {
      conn.read_startup().await.map_err(io_other)?;
      conn
        .write_frame(b'R', &[0, 0, 0, 0])
        .await
        .map_err(io_other)?;
      conn.write_frame(b'Z', b"I").await.map_err(io_other)?;
      conn.flush().await.map_err(io_other)?;
      let cfg = ReplConfig::try_new(OrgId::new(shared.org_id), shared.db_id, "acme_db")
        .expect("ReplConfig::try_new must succeed");
      let idle = Duration::from_millis((cfg.lease_ttl_ms / 3).max(1));
      let backend = shared
        .engine
        .repl_backend_with::<BackgroundCdcFeed>(shared.org_id, shared.db_id.get())
        .with_idle_poll(idle);
      let mut service = PgReplService::new(backend, cfg);
      let mut session = EmbedSqlSession::new(Rc::clone(&shared.engine), shared.auth.clone());
      let abort = AbortSource::new().token();
      loop {
        let query = {
          let Some(frame) = conn.read_frame().await.map_err(io_other)? else {
            shared
              .stream_end_li
              .borrow_mut()
              .push((conn_id, String::from("conn_eof")));
            break;
          };
          match frame.tag {
            b'Q' => String::from_utf8_lossy(frame.body)
              .trim_end_matches('\0')
              .to_owned(),
            b'X' => {
              shared
                .stream_end_li
                .borrow_mut()
                .push((conn_id, String::from("client_terminate")));
              break;
            }
            _ => continue,
          }
        };
        shared.log_li.borrow_mut().push(query.clone());
        if is_repl_cmd(&query) {
          if query
            .trim_start()
            .to_ascii_uppercase()
            .starts_with("START_REPLICATION")
          {
            if let Some(gate) = shared.stream_gate.take() {
              gate
                .await
                .map_err(|_| io::Error::other("stream gate dropped"))?;
            }
            shared.in_stream_segment.set(false);
            maybe_advance_slot(&shared).await?;
            record_start_replication(&shared, conn_id, &query).await;
          }
          match service
            .handle_command(&shared.auth, &query, TimeoutBudget::empty(), &abort)
            .await
          {
            Ok(ReplOutcome::Done { tag }) => {
              conn
                .write_frame(b'C', &command_complete(tag))
                .await
                .map_err(io_other)?;
              ready_flush!(conn, session);
            }
            Ok(ReplOutcome::RowSet {
              col_li,
              row_li,
              tag,
            }) => {
              let desc = row_description(&col_li);
              conn.write_frame(b'T', &desc).await.map_err(io_other)?;
              for row in &row_li {
                let body = data_row(row.as_ref());
                conn.write_frame(b'D', &body).await.map_err(io_other)?;
              }
              conn
                .write_frame(b'C', &command_complete(tag))
                .await
                .map_err(io_other)?;
              ready_flush!(conn, session);
            }
            Ok(ReplOutcome::Stream(mut stream)) => {
              let slot_name = start_slot_name(&query);
              let mut finish_stream = false;
              let mut send_copy_end = false;
              // A live slot never ends its COPY stream from the publisher side:
              // a `CopyDone` would make the subscriber treat the stream as
              // complete and immediately open a second replication stream.
              // Once the feed runs dry the bridge keeps the copy phase open and
              // serves feedback until the subscriber ends it, like an idle
              // walsender does.
              let mut idle_hold = false;
              let mut idle_wal_end = 0_u64;
              let mut end_reason = String::from("end_of_stream");
              loop {
                let step = if idle_hold {
                  if conn.stream.has_buffered_input() {
                    StreamStep::Inbound
                  } else {
                    match select(conn.wait_readable(), sleep(IDLE_KEEPALIVE_INTERVAL)).await {
                      Either::Left(res) => {
                        res.map_err(io_other)?;
                        StreamStep::Inbound
                      }
                      Either::Right(()) => StreamStep::Idle,
                    }
                  }
                } else if conn.stream.has_buffered_input() {
                  StreamStep::Inbound
                } else {
                  let mut next_fut = pin!(stream.next_frame(&abort));
                  let immediate = poll_fn(|cx| match next_fut.as_mut().poll(cx) {
                    Poll::Ready(out) => Poll::Ready(Some(out)),
                    Poll::Pending => Poll::Ready(None),
                  })
                  .await;
                  match immediate {
                    Some(res) => match res {
                      Ok(Some(frame)) => stream_step_of(&shared, frame),
                      Ok(None) => StreamStep::End,
                      Err(diag) => {
                        let err = diag_io(diag);
                        shared
                          .stream_end_li
                          .borrow_mut()
                          .push((conn_id, format!("stream_error: {err}")));
                        return Err(err);
                      }
                    },
                    None => {
                      conn.flush().await.map_err(io_other)?;
                      if conn.stream.has_buffered_input() {
                        StreamStep::Inbound
                      } else {
                        match select(conn.wait_readable(), select(next_fut, abort.aborted())).await
                        {
                          Either::Left(res) => {
                            res.map_err(io_other)?;
                            StreamStep::Inbound
                          }
                          Either::Right(Either::Left(res)) => match res {
                            Ok(Some(frame)) => stream_step_of(&shared, frame),
                            Ok(None) => StreamStep::End,
                            Err(diag) => {
                              let err = diag_io(diag);
                              shared
                                .stream_end_li
                                .borrow_mut()
                                .push((conn_id, format!("stream_error: {err}")));
                              return Err(err);
                            }
                          },
                          Either::Right(Either::Right(())) => StreamStep::Abort,
                        }
                      }
                    }
                  }
                };
                match step {
                  StreamStep::CopyBoth => {
                    conn.write_frame(b'W', &[0, 0, 0]).await.map_err(io_other)?;
                    conn.flush().await.map_err(io_other)?;
                  }
                  StreamStep::CopyData(data) => {
                    conn.write_frame(b'd', &data).await.map_err(io_other)?;
                    conn.flush().await.map_err(io_other)?;
                    if carries_xlog_data(&data) {
                      match shared.drop_stream_after_xlog_cnt.get() {
                        Some(remaining) if remaining <= 1 => {
                          shared.drop_stream_after_xlog_cnt.set(None);
                          shared
                            .stream_end_li
                            .borrow_mut()
                            .push((conn_id, String::from("transport_disconnect")));
                          return Err(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            "injected stream disconnect",
                          ));
                        }
                        Some(remaining) => {
                          shared
                            .drop_stream_after_xlog_cnt
                            .set(Some(remaining.saturating_sub(1)));
                        }
                        None => {}
                      }
                    }
                  }
                  StreamStep::Inbound => {
                    let frame = match conn.read_frame_ready().await {
                      Ok(Some(frame)) => frame,
                      Ok(None) => {
                        end_reason = String::from("inbound_eof");
                        finish_stream = true;
                        break;
                      }
                      Err(err) => {
                        let err = io_other(err);
                        shared
                          .stream_end_li
                          .borrow_mut()
                          .push((conn_id, format!("stream_error: {err}")));
                        return Err(err);
                      }
                    };
                    let (tag, body) = (frame.tag, frame.body.to_vec());
                    match tag {
                      b'd' => {
                        // A finished stream no longer owns the slot lease, so
                        // feedback of an idle hold is only drained, never
                        // acknowledged.
                        if idle_hold {
                          continue;
                        }
                        if let Err(diag) = stream.on_standby_status(&body, &abort).await {
                          let err = diag_io(diag);
                          shared
                            .stream_end_li
                            .borrow_mut()
                            .push((conn_id, format!("stream_error: {err}")));
                          return Err(err);
                        }
                      }
                      b'X' => {
                        end_reason = String::from("client_terminate");
                        finish_stream = true;
                      }
                      b'c' | b'f' => {
                        end_reason = String::from("client_copy_done");
                        finish_stream = true;
                        send_copy_end = true;
                      }
                      _ => {}
                    }
                  }
                  StreamStep::Idle => {
                    let body = keepalive_body(idle_wal_end, LsnTsoCodec::now_micro())?;
                    conn.write_frame(b'd', &body).await.map_err(io_other)?;
                    conn.flush().await.map_err(io_other)?;
                  }
                  StreamStep::End => {
                    shared
                      .stream_end_li
                      .borrow_mut()
                      .push((conn_id, String::from("publisher_end_of_stream")));
                    finish_stream_checked(&shared, conn_id, &mut stream, &abort).await;
                    idle_wal_end = match slot_name.as_deref() {
                      Some(name) => slot_state(&shared.engine, shared.org_id, shared.db_id, name)
                        .await
                        .map_or(0, |slot| slot.confirmed_flush_lsn),
                      None => 0,
                    };
                    idle_hold = true;
                    continue;
                  }
                  StreamStep::Abort => {
                    end_reason = String::from("abort");
                    finish_stream = true;
                  }
                }
                if finish_stream {
                  break;
                }
              }
              shared
                .stream_end_li
                .borrow_mut()
                .push((conn_id, end_reason));
              if finish_stream {
                finish_stream_checked(&shared, conn_id, &mut stream, &abort).await;
              }
              if send_copy_end {
                conn.write_frame(b'c', &[]).await.map_err(io_other)?;
                conn
                  .write_frame(b'C', &command_complete("COPY 0"))
                  .await
                  .map_err(io_other)?;
                conn.flush().await.map_err(io_other)?;
              }
            }
            Err(diag) => fail_query!(conn, shared, diag, session),
          }
        } else {
          let budget = TimeoutBudget::empty();
          let sql_abort = AbortSource::new().token();
          let out = match session.execute_simple(&query, budget, &sql_abort).await {
            Ok(out) => out,
            Err(diag) => {
              fail_query!(conn, shared, diag, session);
              continue;
            }
          };
          let mut copy_failed: Option<PgDiag> = None;
          match out.into_iter().next() {
            Some(ExecOutput::RowSet(batch)) => {
              let desc = row_description(&batch.col_li);
              conn.write_frame(b'T', &desc).await.map_err(io_other)?;
              for row in &batch.row_li {
                let body = data_row(row.as_ref());
                conn.write_frame(b'D', &body).await.map_err(io_other)?;
              }
              conn
                .write_frame(b'C', &command_complete(&batch.cmd_tag))
                .await
                .map_err(io_other)?;
            }
            Some(ExecOutput::FlatRowSet(flat)) => {
              let batch = flat.to_row_batch();
              let desc = row_description(&batch.col_li);
              conn.write_frame(b'T', &desc).await.map_err(io_other)?;
              for row in &batch.row_li {
                let body = data_row(row.as_ref());
                conn.write_frame(b'D', &body).await.map_err(io_other)?;
              }
              conn
                .write_frame(b'C', &command_complete(&batch.cmd_tag))
                .await
                .map_err(io_other)?;
            }
            Some(ExecOutput::Command { cmd_tag }) => {
              if cmd_tag.is_empty() {
                conn.write_frame(b'I', &[]).await.map_err(io_other)?;
              } else {
                conn
                  .write_frame(b'C', &command_complete(&cmd_tag))
                  .await
                  .map_err(io_other)?;
              }
            }
            Some(ExecOutput::CopyOut(start)) => {
              let binary = start.binary;
              let format_li = start.col_format_li.to_vec();
              let response = copy_out_response(binary, &format_li);
              conn.write_frame(b'H', &response).await.map_err(io_other)?;
              conn.flush().await.map_err(io_other)?;
              let mut copy_text = String::new();
              loop {
                match session.next_copy_out(budget, &sql_abort).await {
                  Ok(CopyOutStep::Chunk(chunk)) => {
                    copy_text.push_str(&String::from_utf8_lossy(&chunk));
                    conn.write_frame(b'd', &chunk).await.map_err(io_other)?;
                    conn.flush().await.map_err(io_other)?;
                  }
                  Ok(CopyOutStep::Done(tag)) => {
                    conn.write_frame(b'c', &[]).await.map_err(io_other)?;
                    conn
                      .write_frame(b'C', &command_complete(&tag))
                      .await
                      .map_err(io_other)?;
                    break;
                  }
                  Err(diag) => {
                    copy_failed = Some(*diag);
                    break;
                  }
                }
              }
              shared.copy_text_li.borrow_mut().push(copy_text);
            }
            Some(ExecOutput::CopyIn { .. }) => {
              let diag = PgDiag::new("0A000", "COPY FROM STDIN is not supported");
              fail_query!(conn, shared, diag, session);
              continue;
            }
            None => {}
          }
          if let Some(diag) = copy_failed {
            fail_query!(conn, shared, diag, session);
            continue;
          }
          ready_flush!(conn, session);
        }
      }
      Ok(())
    }
    .await;
    if let Err(err) = result {
      record_conn_err(&shared, conn_id, err);
    }
  }
}
