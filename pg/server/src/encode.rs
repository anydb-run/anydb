//! Encoding of backend messages and PostgreSQL diagnostics.
//!
//! `pg/proto` owns the byte layout, so this module only chooses the message and
//! forwards every `PgDiag` field into the matching `ErrorResponse` slot. A
//! protocol message is encoded into one scratch vector, moved into the channel's
//! pooled write buffer and dropped; the scratch vector is not retained.

use std::borrow::Cow;

use anydb_pg_err::PgDiag;
use anydb_pg_net::{Conn, Frame};
use anydb_pg_proto::{
  AuthKind, BeMessage, CopyResponse, DataRowFieldList, ErrorResponse, FeMessage, FieldDescription,
  Severity, SqlState, TransactionStatus,
};
use anydb_pg_spi::{ExecOutput, RowBatch, TxnState};

use crate::error::{Error, Result};

/// Maps the SPI transaction state to the protocol status byte.
#[inline]
pub const fn txn_status(state: TxnState) -> TransactionStatus {
  match state {
    TxnState::Idle => TransactionStatus::Idle,
    TxnState::InTxn => TransactionStatus::InTransaction,
    TxnState::Failed => TransactionStatus::FailedTransaction,
  }
}

/// Reads one frame into `dst`, reusing its allocation across frames.
pub async fn read_payload_into(
  conn: &mut Conn,
  managed: bool,
  dst: &mut Vec<u8>,
) -> Result<Option<u8>> {
  // A managed receive hands a pool block straight from the driver. This hio
  // revision keeps the core driver borrowed until that window is drained and
  // exposes no public drain hook, so only an active session that will never
  // park (an embedded server) takes this path. A server that dehydrates idle
  // connections uses the ordinary pooled read.
  let frame = if managed {
    conn.read_frame().await?
  } else {
    conn.stream.read_frame().await?
  };
  Ok(copy_frame_into(frame, dst))
}

/// Reads one frame and copies its body out of the channel's read buffer.
pub async fn read_payload(conn: &mut Conn, managed: bool) -> Result<Option<(u8, Vec<u8>)>> {
  let mut body = Vec::new();
  Ok(
    read_payload_into(conn, managed, &mut body)
      .await?
      .map(|tag| (tag, body)),
  )
}

/// Completes reading one frame assuming the connection is already readable or buffered.
pub async fn read_payload_ready(conn: &mut Conn, managed: bool) -> Result<Option<(u8, Vec<u8>)>> {
  let frame = if managed {
    conn.read_frame_ready().await?
  } else {
    conn.stream.read_frame_ready().await?
  };
  Ok(frame.map(|frame| (frame.tag, frame.body.to_vec())))
}

/// Copies a borrowed frame's body into `dst`, returning its tag byte.
#[inline]
fn copy_frame_into(frame: Option<Frame<'_>>, dst: &mut Vec<u8>) -> Option<u8> {
  frame.map(|frame| {
    dst.clear();
    dst.extend_from_slice(frame.body);
    frame.tag
  })
}

/// Decodes one frontend message from its tag byte and borrowed body slice.
#[inline]
pub fn parse_fe_body<'a>(tag: u8, body: &'a [u8], auth: AuthKind) -> Result<FeMessage<'a>> {
  Ok(FeMessage::parse_body(tag, body, auth)?)
}

/// Queues one backend message, reusing the connection's scratch buffer.
pub fn send_be(conn: &mut Conn, message: &BeMessage<'_>) -> Result<()> {
  conn.scratch.clear();
  message.encode(&mut conn.scratch)?;
  let Some((&tag, rest)) = conn.scratch.split_first() else {
    return Err(Error::State("encoded message is empty"));
  };
  let Some(body) = rest.get(4..) else {
    return Err(Error::State("encoded message lacks its length field"));
  };
  conn.stream.push_frame(tag, body)?;
  Ok(())
}

/// Sends a full v3 `ErrorResponse` built from a `PgDiag`.
pub fn send_diag(conn: &mut Conn, diag: &PgDiag, severity: Severity) -> Result<()> {
  let response = ErrorResponse {
    severity,
    sqlstate: SqlState::parse(diag.sqlstate).unwrap_or(SqlState::INTERNAL_ERROR),
    message: &diag.message,
    detail: diag.detail.as_deref(),
    hint: diag.hint.as_deref(),
    position: diag.position,
    internal_position: None,
    internal_query: None,
    where_ctx: None,
    schema: diag.schema.as_deref(),
    table: diag.table.as_deref(),
    column: diag.column.as_deref(),
    data_type: diag.datatype.as_deref(),
    constraint: diag.constraint.as_deref(),
    file: None,
    line: None,
    routine: None,
  };
  send_be(conn, &BeMessage::ErrorResponse(Box::new(response)))
}

/// Sends an `ERROR` diagnostic.
#[inline]
pub fn send_error(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  send_diag(conn, diag, Severity::Error)
}

/// Sends `CommandComplete` with a tag borrowed from the caller.
#[inline]
pub fn send_command(conn: &mut Conn, tag: &str) -> Result<()> {
  send_be(conn, &BeMessage::CommandComplete { tag })
}

/// Sends `ReadyForQuery` for a transaction state.
#[inline]
pub fn send_ready(conn: &mut Conn, state: TxnState) -> Result<()> {
  send_be(
    conn,
    &BeMessage::ReadyForQuery {
      status: txn_status(state),
    },
  )
}

/// Sends one `ParameterStatus` pair.
#[inline]
pub fn send_parameter(conn: &mut Conn, name: &str, value: &str) -> Result<()> {
  send_be(conn, &BeMessage::ParameterStatus { name, value })
}

/// Sends a row description.
pub fn send_row_description(conn: &mut Conn, field_li: &[FieldDescription<'_>]) -> Result<()> {
  send_be(conn, &BeMessage::RowDescription(Cow::Borrowed(field_li)))
}

/// Sends every row of one batch.
pub fn send_row_list(conn: &mut Conn, row_li: &[DataRowFieldList<'_>]) -> Result<()> {
  for row in row_li {
    send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
  }
  Ok(())
}

/// Sends one row set without its `RowDescription`, used by extended-query `Execute`.
pub fn send_row_batch_body(conn: &mut Conn, batch: &RowBatch<'_>) -> Result<bool> {
  send_row_list(conn, &batch.row_li)?;
  if batch.suspended {
    send_be(conn, &BeMessage::PortalSuspended)?;
  } else {
    send_command(conn, &batch.cmd_tag)?;
  }
  Ok(batch.suspended)
}

/// Sends one row set and reports whether its portal is still suspended.
pub fn send_row_batch(conn: &mut Conn, batch: &RowBatch<'_>) -> Result<bool> {
  send_row_description(conn, &batch.col_li)?;
  send_row_batch_body(conn, batch)
}

fn send_output_with_mode(
  conn: &mut Conn,
  out: &ExecOutput<'_>,
  include_row_desc: bool,
) -> Result<bool> {
  match out {
    ExecOutput::RowSet(batch) => {
      if include_row_desc {
        send_row_batch(conn, batch)
      } else {
        send_row_batch_body(conn, batch)
      }
    }
    ExecOutput::Command { cmd_tag } => {
      send_command(conn, cmd_tag)?;
      Ok(false)
    }
    ExecOutput::CopyIn {
      binary,
      col_format_li,
    } => {
      send_be(
        conn,
        &BeMessage::CopyInResponse(CopyResponse {
          binary: *binary,
          column_format_li: Cow::Borrowed(col_format_li),
        }),
      )?;
      Ok(false)
    }
    ExecOutput::CopyOut {
      binary,
      col_format_li,
      chunk_li,
      cmd_tag,
    } => {
      send_be(
        conn,
        &BeMessage::CopyOutResponse(CopyResponse {
          binary: *binary,
          column_format_li: Cow::Borrowed(col_format_li),
        }),
      )?;
      for chunk in chunk_li {
        send_be(conn, &BeMessage::CopyData(chunk))?;
      }
      send_be(conn, &BeMessage::CopyDone)?;
      send_command(conn, cmd_tag)?;
      Ok(false)
    }
  }
}

/// Sends one simple-query executor output.
pub fn send_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, true)
}

/// Sends one extended-query `Execute` output without repeating `RowDescription`.
pub fn send_extended_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, false)
}

/// Sends the `NoData` response used after describing a statement without rows.
#[inline]
pub fn send_no_data(conn: &mut Conn) -> Result<()> {
  send_be(conn, &BeMessage::NoData)
}
