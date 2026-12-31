//! PostgreSQL wire-frame builders and stream payload observers for the FD1_14 bridge.

use std::{fmt::Display, io};

use anydb_base::PgDiag;
use anydb_pg_proto::{
  FieldDescription, FormatCode, PgOutputMsg, PgOutputVersion, ReplFrame, ReplMsg,
  TransactionStatus, TupleValue,
};

use super::BridgeShared;

/// One step of the outbound publisher stream bridge.
pub(super) enum StreamStep {
  CopyBoth,
  CopyData(Vec<u8>),
  Inbound,
  /// Idle tick of a live slot whose feed has nothing to send yet.
  Idle,
  End,
  Abort,
}

pub(super) fn io_other(err: impl Display) -> io::Error {
  io::Error::other(err.to_string())
}

pub(super) fn diag_io(diag: Box<PgDiag>) -> io::Error {
  io_other(diag.message)
}

pub(super) fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

pub(super) fn row_description(col_li: &[FieldDescription<'_>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(col_li.len() as i16).to_be_bytes());
  for col in col_li {
    out.extend_from_slice(col.name.as_bytes());
    out.push(0);
    out.extend_from_slice(&col.table_oid.get().to_be_bytes());
    out.extend_from_slice(&col.column_attnum.to_be_bytes());
    out.extend_from_slice(&col.type_oid.get().to_be_bytes());
    out.extend_from_slice(&col.type_len.to_be_bytes());
    out.extend_from_slice(&col.type_mod.to_be_bytes());
    out.extend_from_slice(&col.format.as_i16().to_be_bytes());
  }
  out
}

pub(super) fn copy_out_response(binary: bool, col_format_li: &[FormatCode]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(u8::from(binary));
  out.extend_from_slice(&(col_format_li.len() as i16).to_be_bytes());
  for format in col_format_li {
    out.extend_from_slice(&format.as_i16().to_be_bytes());
  }
  out
}

/// Encodes one `PrimaryKeepalive` payload of an idle live stream.
pub(super) fn keepalive_body(wal_end: u64, send_time: i64) -> io::Result<Vec<u8>> {
  let msg = ReplMsg::PrimaryKeepalive {
    wal_end,
    send_time,
    reply_requested: false,
  };
  let mut body = Vec::new();
  msg.encode(&mut body).map_err(io_other)?;
  Ok(body)
}

pub(super) fn command_complete(tag: &str) -> Vec<u8> {
  let mut out = tag.as_bytes().to_vec();
  out.push(0);
  out
}

pub(super) fn error_body(diag: &PgDiag) -> Vec<u8> {
  let mut body = Vec::new();
  for (tag, value) in [
    (b'S', "ERROR"),
    (b'V', "ERROR"),
    (b'C', diag.sqlstate),
    (b'M', diag.message.as_str()),
  ] {
    body.push(tag);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
  }
  body.push(0);
  body
}

pub(super) fn txn_status_byte(status: TransactionStatus) -> u8 {
  match status {
    TransactionStatus::Idle => b'I',
    TransactionStatus::InTransaction => b'T',
    TransactionStatus::FailedTransaction => b'E',
  }
}

fn record_stream_payload(shared: &BridgeShared, payload: &[u8]) {
  let Ok(msg) = ReplMsg::parse(payload) else {
    return;
  };
  let ReplMsg::XLogData { data, .. } = msg else {
    return;
  };
  let Ok(out) =
    PgOutputMsg::parse_in_stream(PgOutputVersion::V4, shared.in_stream_segment.get(), data)
  else {
    return;
  };
  match out {
    PgOutputMsg::StreamStart { .. } => shared.in_stream_segment.set(true),
    PgOutputMsg::StreamStop
    | PgOutputMsg::StreamCommit { .. }
    | PgOutputMsg::StreamAbort { .. } => shared.in_stream_segment.set(false),
    PgOutputMsg::Insert { tuple, .. } => {
      let field_li = tuple
        .col_li
        .iter()
        .map(|value| match *value {
          TupleValue::Text(raw) => String::from_utf8_lossy(raw).into_owned(),
          _ => String::new(),
        })
        .collect::<Vec<String>>();
      shared.insert_field_li.borrow_mut().push(field_li);
    }
    _ => {}
  }
}

pub(super) fn carries_xlog_data(payload: &[u8]) -> bool {
  matches!(ReplMsg::parse(payload), Ok(ReplMsg::XLogData { .. }))
}

pub(super) fn stream_step_of(shared: &BridgeShared, frame: ReplFrame<'_>) -> StreamStep {
  match frame {
    ReplFrame::CopyBothStart => StreamStep::CopyBoth,
    ReplFrame::CopyData(data) => {
      record_stream_payload(shared, data);
      StreamStep::CopyData(data.to_vec())
    }
  }
}
