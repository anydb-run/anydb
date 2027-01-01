//! Encoding of backend messages and PostgreSQL diagnostics.
//!
//! `pg/proto` owns the byte layout, so this module only chooses the message and
//! forwards every `PgDiag` field into the matching `ErrorResponse` slot. The
//! message is encoded straight into the channel's pooled write block, where its
//! length field is patched in place.

use core::{mem::take, slice::from_ref};
use std::{borrow::Cow, cell::Cell};

use anydb_base::PgDiag;
use anydb_pg_net::Conn;
use anydb_pg_proto::{
  AuthKind, BeMessage, BindMessage, CopyOutStart, CopyResponse, DataRowFieldList, ExecOutput,
  FeMessage, FieldDescription, FlatRowBatch, ParseMessage, ProtoError, Severity, SqlState,
  TransactionStatus, decode_bind_into as proto_decode_bind_into,
  decode_parse_into as proto_decode_parse_into,
};

use crate::error::{Error, Result};

/// Stack buffer capacity used by [`send_diag`] to encode typical diagnostics
/// without heap allocation.
const DIAG_STACK_CAP: usize = 512;
/// High-water capacity above which the oversized diagnostic scratch buffer trims.
const DIAG_HEAP_HIGH_WATER: usize = 64 * 1024;
/// Retained capacity after trimming an oversized diagnostic scratch buffer.
const DIAG_HEAP_LOW_WATER: usize = 8 * 1024;

thread_local! {
  static DIAG_SCRATCH: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// Returns the oversized diagnostic scratch buffer to thread-local storage on drop.
struct DiagHeapGuard(Vec<u8>);

impl Drop for DiagHeapGuard {
  fn drop(&mut self) {
    self.0.clear();
    if self.0.capacity() > DIAG_HEAP_HIGH_WATER {
      self.0.shrink_to(DIAG_HEAP_LOW_WATER);
    }
    let buf = take(&mut self.0);
    DIAG_SCRATCH.with(|cell| cell.set(buf));
  }
}

/// Stack-first diagnostic body sink that spills to a reused heap buffer only when needed.
enum DiagBuf<'a> {
  Stack {
    buf: &'a mut [u8; DIAG_STACK_CAP],
    len: usize,
  },
  Heap(DiagHeapGuard),
}

impl DiagBuf<'_> {
  #[inline]
  fn push_byte(&mut self, byte: u8) {
    self.push_bytes(from_ref(&byte));
  }

  #[inline]
  fn push_bytes(&mut self, src: &[u8]) {
    match self {
      Self::Stack { buf, len } => {
        if let Some(end) = len.checked_add(src.len())
          && end <= buf.len()
        {
          buf[*len..end].copy_from_slice(src);
          *len = end;
          return;
        }
        let mut vec = DIAG_SCRATCH.with(Cell::take);
        vec.clear();
        vec.reserve(len.saturating_add(src.len()));
        vec.extend_from_slice(&buf[..*len]);
        vec.extend_from_slice(src);
        *self = Self::Heap(DiagHeapGuard(vec));
      }
      Self::Heap(guard) => guard.0.extend_from_slice(src),
    }
  }

  #[inline]
  fn push_cstr(&mut self, value: &str) -> Result<()> {
    let raw = value.as_bytes();
    if raw.contains(&0) {
      return Err(Error::Proto(ProtoError::EmbeddedNul("C string")));
    }
    self.push_bytes(raw);
    self.push_byte(0);
    Ok(())
  }

  #[inline]
  fn push_opt_cstr(&mut self, tag: u8, value: Option<&str>) -> Result<()> {
    if let Some(value) = value {
      self.push_byte(tag);
      self.push_cstr(value)?;
    }
    Ok(())
  }

  #[inline]
  fn push_opt_u32(&mut self, tag: u8, value: Option<u32>) {
    if let Some(mut num) = value {
      self.push_byte(tag);
      let mut digits = [0_u8; 10];
      let mut idx = digits.len();
      loop {
        idx = idx.saturating_sub(1);
        if let Some(slot) = digits.get_mut(idx) {
          *slot = b'0' + (num % 10) as u8;
        }
        num /= 10;
        if num == 0 || idx == 0 {
          break;
        }
      }
      self.push_bytes(&digits[idx..]);
      self.push_byte(0);
    }
  }

  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Stack { buf, len } => &buf[..*len],
      Self::Heap(guard) => &guard.0,
    }
  }
}

/// Decodes one frontend message from its tag byte and borrowed body slice.
#[inline]
pub fn parse_fe_body<'a>(tag: u8, body: &'a [u8], auth: AuthKind) -> Result<FeMessage<'a>> {
  Ok(FeMessage::parse_body(tag, body, auth)?)
}

/// Decodes one `Parse` body into a caller-reused [`ParseMessage`] buffer.
#[inline]
pub fn decode_parse_into<'a>(dst: &mut ParseMessage<'a>, body: &'a [u8]) -> Result<()> {
  Ok(proto_decode_parse_into(dst, body)?)
}

/// Decodes one `Bind` body into a caller-reused [`BindMessage`] buffer.
#[inline]
pub fn decode_bind_into<'a>(dst: &mut BindMessage<'a>, body: &'a [u8]) -> Result<()> {
  Ok(proto_decode_bind_into(dst, body)?)
}

/// Queues one backend message straight into the pooled write block.
pub fn send_be(conn: &mut Conn, message: &BeMessage<'_>) -> Result<()> {
  conn.stream.push_message(message)?;
  Ok(())
}

/// Sends a full v3 `ErrorResponse` built from a `PgDiag` without boxing.
pub fn send_diag(conn: &mut Conn, diag: &PgDiag, severity: Severity) -> Result<()> {
  let mut stack = [0_u8; DIAG_STACK_CAP];
  let mut out = DiagBuf::Stack {
    buf: &mut stack,
    len: 0,
  };
  let sev = severity.as_str();
  let sqlstate = SqlState::parse(diag.sqlstate).unwrap_or(SqlState::INTERNAL_ERROR);
  out.push_byte(b'S');
  out.push_bytes(sev.as_bytes());
  out.push_byte(0);
  out.push_byte(b'V');
  out.push_bytes(sev.as_bytes());
  out.push_byte(0);
  out.push_byte(b'C');
  out.push_bytes(sqlstate.as_bytes());
  out.push_byte(0);
  out.push_byte(b'M');
  out.push_cstr(&diag.message)?;
  out.push_opt_cstr(b'D', diag.detail.as_deref())?;
  out.push_opt_cstr(b'H', diag.hint.as_deref())?;
  out.push_opt_u32(b'P', diag.position);
  out.push_opt_cstr(b's', diag.schema.as_deref())?;
  out.push_opt_cstr(b't', diag.table.as_deref())?;
  out.push_opt_cstr(b'c', diag.column.as_deref())?;
  out.push_opt_cstr(b'd', diag.datatype.as_deref())?;
  out.push_opt_cstr(b'n', diag.constraint.as_deref())?;
  out.push_byte(0);
  conn.stream.push_frame(b'E', out.as_slice())?;
  Ok(())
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
pub fn send_ready(conn: &mut Conn, status: TransactionStatus) -> Result<()> {
  send_be(conn, &BeMessage::ReadyForQuery { status })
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

/// Streams one row list, flushing whenever the queued batch crosses the
/// transport threshold.
///
/// A wide row set therefore never waits for every `DataRow` frame before the
/// first bytes leave the core: the pending write block is capped at roughly
/// [`anydb_pg_net::StreamCfg::flush_threshold`] instead of the whole result.
pub async fn send_row_stream(conn: &mut Conn, row_li: &[DataRowFieldList<'_>]) -> Result<()> {
  let threshold = conn.stream.cfg().flush_threshold;
  for row in row_li {
    send_be(conn, &BeMessage::DataRow(Cow::Borrowed(row.as_ref())))?;
    if conn.stream.pending_out() >= threshold {
      conn.flush().await?;
    }
  }
  Ok(())
}

/// Sends one flat-buffered `DataRow` frame directly into the pooled write block.
#[inline]
pub fn send_flat_data_row(
  conn: &mut Conn,
  flat_buf: &[u8],
  row_spans: &[(u32, u32)],
) -> Result<()> {
  conn.stream.push_flat_data_row(flat_buf, row_spans)?;
  Ok(())
}

/// Streams a flat-encoded row batch, flushing whenever queued bytes cross the
/// transport threshold.
pub async fn send_flat_row_stream(
  conn: &mut Conn,
  batch: &FlatRowBatch<'_>,
  start_row: usize,
) -> Result<()> {
  let threshold = conn.stream.cfg().flush_threshold;
  for row_idx in start_row..batch.row_cnt {
    let Some(spans) = batch.row_spans(row_idx) else {
      return Err(Error::State("flat row batch spans out of bounds"));
    };
    send_flat_data_row(conn, batch.flat_buf, spans)?;
    if conn.stream.pending_out() >= threshold {
      conn.flush().await?;
    }
  }
  Ok(())
}

/// Sends the header of one `COPY ... TO STDOUT` stream.
pub fn send_copy_out_start(conn: &mut Conn, start: &CopyOutStart<'_>) -> Result<()> {
  send_be(
    conn,
    &BeMessage::CopyOutResponse(CopyResponse {
      binary: start.binary,
      column_format_li: Cow::Borrowed(start.col_format_li.as_ref()),
    }),
  )
}

/// Ends one `COPY ... TO STDOUT` stream with `CopyDone` and its tag.
pub fn send_copy_out_end(conn: &mut Conn, tag: &str) -> Result<()> {
  send_be(conn, &BeMessage::CopyDone)?;
  send_command(conn, tag)
}

async fn send_output_with_mode(
  conn: &mut Conn,
  out: &ExecOutput<'_>,
  include_row_desc: bool,
) -> Result<bool> {
  match out {
    ExecOutput::RowSet(batch) => {
      if include_row_desc {
        send_row_description(conn, &batch.col_li)?;
      }
      send_row_stream(conn, &batch.row_li).await?;
      if batch.suspended {
        send_be(conn, &BeMessage::PortalSuspended)?;
      } else {
        send_command(conn, &batch.cmd_tag)?;
      }
      Ok(batch.suspended)
    }
    ExecOutput::FlatRowSet(batch) => {
      if include_row_desc {
        send_row_description(conn, &batch.col_li)?;
      }
      send_flat_row_stream(conn, batch, 0).await?;
      if batch.suspended {
        send_be(conn, &BeMessage::PortalSuspended)?;
      } else {
        send_command(conn, &batch.cmd_tag)?;
      }
      Ok(batch.suspended)
    }
    ExecOutput::Command { cmd_tag } => {
      if cmd_tag.is_empty() {
        // An empty statement produces `EmptyQueryResponse`, never an empty
        // `CommandComplete` tag.
        send_be(conn, &BeMessage::EmptyQueryResponse)?;
      } else {
        send_command(conn, cmd_tag)?;
      }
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
          column_format_li: Cow::Borrowed(col_format_li.as_ref()),
        }),
      )?;
      Ok(false)
    }
    ExecOutput::CopyOut(start) => {
      send_copy_out_start(conn, start)?;
      Ok(false)
    }
  }
}

/// Sends one simple-query executor output.
pub async fn send_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, true).await
}

/// Sends one extended-query `Execute` output without repeating `RowDescription`.
pub async fn send_extended_output(conn: &mut Conn, out: &ExecOutput<'_>) -> Result<bool> {
  send_output_with_mode(conn, out, false).await
}

/// Sends the `NoData` response used after describing a statement without rows.
#[inline]
pub fn send_no_data(conn: &mut Conn) -> Result<()> {
  send_be(conn, &BeMessage::NoData)
}
