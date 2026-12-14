//! Read-only prepared statement cursors and `COM_STMT_FETCH` batches.

use anydb_kv::KvClient;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  ColumnDefinition41, SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_LAST_ROW_SENT, StmtFetch,
  encode_binary_row, encode_text_row,
};

use super::{
  Control,
  binary::binary_value,
  result::{ResultBatch, send_error, status},
};
use crate::{
  error::{Error, Result},
  session::{Cursor, MariaDbSession},
  wire::{MariaDbWire, column_count_payload, result_terminator},
};

/// Opens a read-only cursor and sends only the result set metadata.
pub(super) async fn open<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  stmt_id: u32,
  batch: ResultBatch<'_, '_>,
) -> Result<()> {
  let mut next = seq.wrapping_add(1);
  wire
    .write_packet(&column_count_payload(batch.column_li.len()), next)
    .await?;
  next = next.wrapping_add(1);
  let mut column_packet_li = Vec::with_capacity(batch.column_li.len());
  for column in batch.column_li {
    let mut body = Vec::new();
    column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
    column_packet_li.push(body);
  }
  let status = status(session) | SERVER_STATUS_CURSOR_EXISTS | batch.status_extra;
  wire
    .write_packet(
      &result_terminator(status, session.client_deprecate_eof),
      next,
    )
    .await?;
  session.cursor.insert(
    stmt_id,
    Cursor {
      column_packet_li,
      row_li: batch.row_li.into(),
      binary: batch.binary,
    },
  );
  Ok(())
}

/// Sends the next batch of an open cursor under `COM_STMT_FETCH`.
pub(super) async fn fetch<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  fetch: StmtFetch,
) -> Result<Control> {
  let Some(mut cursor) = session.cursor.remove(&fetch.stmt_id) else {
    send_error(wire, seq, &no_cursor_diag()).await?;
    return Ok(Control::Continue);
  };
  let column_li = cursor
    .column_packet_li
    .iter()
    .map(|packet| ColumnDefinition41::decode(packet).map_err(Error::Proto))
    .collect::<Result<Vec<_>>>()?;
  let remaining = cursor.row_li.len();
  let take = usize::try_from(fetch.num_rows).map_or(remaining, |rows| rows.min(remaining));
  let mut next = seq.wrapping_add(1);
  for _ in 0..take {
    let Some(row) = cursor.row_li.pop_front() else {
      break;
    };
    let mut body = Vec::new();
    if cursor.binary {
      let value_li = row
        .iter()
        .zip(&column_li)
        .map(|(value, column)| binary_value(column, value.as_deref()))
        .collect::<Result<Vec<_>>>()?;
      encode_binary_row(&column_li, &value_li, &mut body)?;
    } else {
      let value_li = row.iter().map(Option::as_deref).collect::<Vec<_>>();
      encode_text_row(&value_li, &mut body);
    }
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  let status = if cursor.row_li.is_empty() {
    status(session) | SERVER_STATUS_LAST_ROW_SENT
  } else {
    status(session)
  };
  let deprecate_eof = session.client_deprecate_eof;
  // Keep the drained cursor registered so repeated fetches still report the
  // last row instead of reopening the result set.
  session.cursor.insert(fetch.stmt_id, cursor);
  wire
    .write_packet(&result_terminator(status, deprecate_eof), next)
    .await?;
  Ok(Control::Continue)
}

/// Diagnostic of a fetch naming a statement without an open cursor.
fn no_cursor_diag() -> MariaDbDiag {
  MariaDbDiag::new(1421, "HY000", "The prepared statement has no open cursor")
}
