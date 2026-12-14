//! Wire responses: OK and ERR packets, result sets and prepared metadata.

use anydb_base::SqlType;
use anydb_kv::KvClient;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  ColumnDefinition41, SERVER_STATUS_AUTOCOMMIT, SERVER_STATUS_IN_TRANS,
  SERVER_STATUS_MORE_RESULTS_EXISTS, encode_binary_row, encode_text_row, text_column, typed_column,
};

use super::{
  Row,
  binary::{binary_value, mysql_flag, mysql_type},
  cursor,
};
use crate::{
  error::Result,
  exec::Outcome,
  session::MariaDbSession,
  wire::{
    MariaDbWire, column_count_payload, eof_payload, err_payload, ok_payload, ok_payload_result,
    result_terminator,
  },
};

/// Wire form and extra status bits of one response.
#[derive(Debug, Clone, Copy)]
pub(super) struct Reply {
  /// Whether rows are encoded in the binary prepared statement form.
  pub binary: bool,
  /// Additional `SERVER_STATUS_*` bits.
  pub status_extra: u16,
}

/// One result set ready for the wire, either immediate or behind a cursor.
pub(super) struct ResultBatch<'s, 'c> {
  /// Column metadata of the result set.
  pub column_li: &'s [ColumnDefinition41<'c>],
  /// Rows of the result set.
  pub row_li: Vec<Row>,
  /// Whether rows are encoded in the binary prepared statement form.
  pub binary: bool,
  /// Additional `SERVER_STATUS_*` bits.
  pub status_extra: u16,
  /// Statement id of the read-only cursor that keeps the rows.
  pub stmt_cursor: Option<u32>,
}

/// Sends one OK packet.
pub(super) async fn send_ok<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &MariaDbSession<B>,
) -> Result<()> {
  wire
    .write_packet(&ok_payload(status(session)), seq.wrapping_add(1))
    .await
}

/// Sends one ERR packet.
pub(super) async fn send_error(wire: &mut MariaDbWire, seq: u8, diag: &MariaDbDiag) -> Result<()> {
  wire
    .write_packet(&err_payload(diag), seq.wrapping_add(1))
    .await
}

/// Sends the prepare response, parameter definitions and column definitions.
pub(super) async fn send_prepare_ok<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &MariaDbSession<B>,
  seq: u8,
  stmt_id: u32,
  param_cnt: u16,
  column_cnt: usize,
) -> Result<()> {
  let mut next = seq.wrapping_add(1);
  let mut body = Vec::with_capacity(12);
  body.push(0);
  body.extend_from_slice(&stmt_id.to_le_bytes());
  body.extend_from_slice(&u16::try_from(column_cnt).unwrap_or(u16::MAX).to_le_bytes());
  body.extend_from_slice(&param_cnt.to_le_bytes());
  body.push(0);
  body.extend_from_slice(&[0_u8; 2]);
  wire.write_packet(&body, next).await?;
  next = next.wrapping_add(1);
  let param_column = text_column(b"?", b"", b"");
  for _ in 0..param_cnt {
    let mut body = Vec::new();
    param_column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  // With CLIENT_DEPRECATE_EOF the metadata blocks are not terminated at all;
  // the prepare response already carries the column and parameter counts.
  if param_cnt > 0 && !session.client_deprecate_eof {
    wire
      .write_packet(&eof_payload(status(session)), next)
      .await?;
    next = next.wrapping_add(1);
  }
  let result_column = text_column(b"result", b"", b"");
  for _ in 0..column_cnt {
    let mut body = Vec::new();
    result_column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  if column_cnt > 0 && !session.client_deprecate_eof {
    wire
      .write_packet(&eof_payload(status(session)), next)
      .await?;
  }
  Ok(())
}

/// Sends one result set either immediately or behind a read-only cursor.
pub(super) async fn send_rows<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &mut MariaDbSession<B>,
  batch: ResultBatch<'_, '_>,
) -> Result<()> {
  if let Some(stmt_id) = batch.stmt_cursor {
    return cursor::open(wire, session, seq, stmt_id, batch).await;
  }
  send_result_set(
    wire,
    seq,
    batch.column_li,
    &batch.row_li,
    Reply {
      binary: batch.binary,
      status_extra: batch.status_extra,
    },
    session,
  )
  .await
}

/// Sends one complete result set.
async fn send_result_set<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  column_li: &[ColumnDefinition41<'_>],
  row_li: &[Row],
  reply: Reply,
  session: &MariaDbSession<B>,
) -> Result<()> {
  let mut next = seq.wrapping_add(1);
  wire
    .write_packet(&column_count_payload(column_li.len()), next)
    .await?;
  next = next.wrapping_add(1);
  for column in column_li {
    let mut body = Vec::new();
    column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  let status = status(session) | reply.status_extra;
  let binary = reply.binary;
  // A peer that negotiated CLIENT_DEPRECATE_EOF omits the EOF after the column
  // definitions and receives one OK as the trailing terminator instead.
  if !session.client_deprecate_eof {
    wire
      .write_packet(&result_terminator(status, false), next)
      .await?;
    next = next.wrapping_add(1);
  }
  for row in row_li {
    let mut body = Vec::new();
    if binary {
      let value_li = row
        .iter()
        .zip(column_li.iter())
        .map(|(value, column)| binary_value(column, value.as_deref()))
        .collect::<Result<Vec<_>>>()?;
      encode_binary_row(column_li, &value_li, &mut body)?;
    } else {
      let value_li = row.iter().map(Option::as_deref).collect::<Vec<_>>();
      encode_text_row(&value_li, &mut body);
    }
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  wire
    .write_packet(
      &result_terminator(status, session.client_deprecate_eof),
      next,
    )
    .await
}

/// Server status bits of this session.
pub(super) fn status<B: KvClient>(session: &MariaDbSession<B>) -> u16 {
  let mut status = if session.autocommit() {
    SERVER_STATUS_AUTOCOMMIT
  } else {
    0
  };
  if session.in_txn {
    status |= SERVER_STATUS_IN_TRANS;
  }
  status
}

/// Sends one execution outcome over the wire.
pub(super) async fn send_outcome<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &mut MariaDbSession<B>,
  outcome: Outcome,
  reply: Reply,
  stmt_cursor: Option<u32>,
) -> Result<()> {
  // The OK packet reports the identifier generated by this statement, which
  // stays zero for a statement that inserted no generated row. The session
  // value retained for `LAST_INSERT_ID()` only advances on a generated insert.
  let wire_insert_id = outcome.last_insert_id;
  if wire_insert_id != 0 {
    session.last_insert_id = wire_insert_id;
  }
  session.affected_row_cnt = outcome.affected_row_cnt;
  if outcome.has_row_set {
    let column_li = outcome
      .col_name_li
      .iter()
      .enumerate()
      .map(|(idx, name)| {
        let ty = outcome
          .col_type_li
          .get(idx)
          .copied()
          .unwrap_or(SqlType::Text);
        typed_column(name.as_bytes(), mysql_type(ty), mysql_flag(ty))
      })
      .collect::<Vec<_>>();
    let batch = ResultBatch {
      column_li: &column_li,
      row_li: outcome.row_li,
      binary: reply.binary,
      status_extra: reply.status_extra,
      stmt_cursor,
    };
    send_rows(wire, seq, session, batch).await
  } else {
    wire
      .write_packet(
        &ok_payload_result(
          status(session) | reply.status_extra,
          outcome.affected_row_cnt,
          wire_insert_id,
        ),
        seq.wrapping_add(1),
      )
      .await
  }
}

/// Sends every result set of one `CALL`.
pub(super) async fn send_outcome_li<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &mut MariaDbSession<B>,
  outcome_li: Vec<Outcome>,
  binary: bool,
) -> Result<()> {
  if outcome_li.is_empty() {
    return send_ok(wire, seq, session).await;
  }
  let last = outcome_li.len() - 1;
  for (index, outcome) in outcome_li.into_iter().enumerate() {
    let status_extra = if index == last {
      0
    } else {
      SERVER_STATUS_MORE_RESULTS_EXISTS
    };
    send_outcome(
      wire,
      seq,
      session,
      outcome,
      Reply {
        binary,
        status_extra,
      },
      None,
    )
    .await?;
  }
  Ok(())
}
