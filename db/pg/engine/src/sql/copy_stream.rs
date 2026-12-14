//! Incremental `COPY TO STDOUT` output and `COPY FROM STDIN` decoding.
//!
//! A `COPY TO` cursor pulls one input chunk per request and emits one framed
//! record at a time, so a large relation never materializes in memory. The
//! matching decoder turns each `CopyData` payload into typed rows as it
//! arrives, keeping only a partial record across messages.

use core::{
  cell::RefCell,
  mem::{size_of, take},
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{Datum, OwnedDatum};
use anydb_exec::{CopyFormat, CopyParser, DataChunk, DataRow, ExecContext, PhysExec};
use anydb_expr::EvalEffect;
use anydb_pg_proto::{DecodeBuf, PgResult, encode_datum_binary, pg_error};
use anydb_sql_dialect::PgDialect;
use hio_sync::AbortToken;

use super::{
  exec_bridge::{PgQueryProvider, exec_diag},
  *,
};
use crate::sql::dml_host::split_record_li;

/// Hard cap of the in-flight `COPY FROM STDIN` buffer.
///
/// `work_mem` bounds a normal statement; this ceiling stops a pathological
/// configuration from staging an unbounded stream in one session.
const COPY_IN_BUF_CAP: usize = 64 * 1024 * 1024;

/// One streaming `COPY TO STDOUT` cursor.
pub(crate) struct CopyOutStream<B: KvClient> {
  exec: PhysExec<B>,
  format: CopyFormat,
  binary: bool,
  /// Binary `PGCOPY` header not yet merged into a chunk.
  header: Option<Vec<u8>>,
  /// Binary row-count trailer not yet emitted.
  trailer_sent: bool,
  /// Records of the most recent chunk not yet handed to the server.
  pending: VecDeque<Vec<u8>>,
  /// Records emitted so far, used for the `COPY <row_cnt>` completion tag.
  row_cnt: usize,
  /// Whether this stream owns the autocommit transaction of the statement.
  pub(super) owns_txn: bool,
  /// Session effect collector carrying the statement time zone.
  effect: Rc<RefCell<EvalEffect>>,
}

impl<B: KvClient> CopyOutStream<B> {
  /// Creates a stream over one formatted or raw scan.
  pub(crate) fn new(
    exec: PhysExec<B>,
    format: CopyFormat,
    owns_txn: bool,
    effect: Rc<RefCell<EvalEffect>>,
  ) -> Self {
    Self {
      exec,
      format,
      binary: format == CopyFormat::Binary,
      header: (format == CopyFormat::Binary).then(binary_header),
      trailer_sent: false,
      pending: VecDeque::new(),
      row_cnt: 0,
      owns_txn,
      effect,
    }
  }

  /// Records emitted by the stream so far.
  pub(crate) const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Pulls the next framed record, or `None` once the stream ended.
  pub(crate) async fn next(
    &mut self,
    budget: anydb_base::TimeoutBudget,
    abort: &AbortToken,
    now_micro: i64,
  ) -> PgResult<Option<Vec<u8>>> {
    if let Some(record) = self.pending.pop_front() {
      return Ok(Some(record));
    }
    let mut ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(budget)
      .with_abort(abort.clone())
      .with_effect(Rc::clone(&self.effect));
    ctx.now_micro = now_micro;
    loop {
      let Some(chunk) = self.exec.next_chunk(&mut ctx).await.map_err(exec_diag)? else {
        if self.binary && !self.trailer_sent {
          self.trailer_sent = true;
          // A zero-row stream still needs its header before the trailer.
          let mut last = self.header.take().unwrap_or_default();
          last.extend_from_slice(&(-1_i16).to_be_bytes());
          return Ok(Some(last));
        }
        return Ok(None);
      };
      if chunk.is_empty() {
        continue;
      }
      if self.binary {
        self.row_cnt = self.row_cnt.saturating_add(chunk.row_len());
        let frame = self.binary_frame(&chunk)?;
        self.pending.push_back(frame);
      } else {
        // One formatted chunk may hold several records. Text escapes embedded
        // newlines, while CSV keeps quoted newlines, so the split follows the
        // wire format.
        for row in 0..chunk.row_len() {
          for col in 0..chunk.col_len() {
            let Some(Datum::Text(payload)) = chunk.datum(row, col) else {
              continue;
            };
            for record in split_record_li(payload.as_bytes(), self.format) {
              self.row_cnt = self.row_cnt.saturating_add(1);
              self.pending.push_back(record);
            }
          }
        }
      }
      if let Some(record) = self.pending.pop_front() {
        return Ok(Some(record));
      }
    }
  }

  /// Encodes one chunk as PostgreSQL binary `COPY` frames.
  fn binary_frame(&mut self, chunk: &DataChunk) -> PgResult<Vec<u8>> {
    let mut frame = self.header.take().unwrap_or_default();
    let mut field_buf = Vec::with_capacity(64);
    for row in 0..chunk.row_len() {
      let ncol = i16::try_from(chunk.col_len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for col in 0..chunk.col_len() {
        // The column count already reached the wire, so a missing cell must
        // fail the statement instead of emitting a truncated frame.
        let cell = chunk.datum(row, col).ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_INTERNAL_ERROR,
            "COPY output chunk is missing a column",
          )
        })?;
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        field_buf.clear();
        encode_datum_binary(cell, &mut field_buf)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        let len = i32::try_from(field_buf.len())
          .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "COPY field exceeds i32"))?;
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&field_buf);
      }
    }
    Ok(frame)
  }
}

/// PostgreSQL binary `COPY` stream header.
fn binary_header() -> Vec<u8> {
  let mut buf = Vec::with_capacity(19);
  buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf
}

/// Incremental decoder of one `COPY FROM STDIN` stream.
pub(super) struct CopyInDecoder {
  format: CopyFormat,
  /// Field delimiter parsed from the `COPY` options.
  delimiter: u8,
  col_ty_li: Vec<SqlType>,
  /// Unparsed tail of the text/CSV stream.
  tail: Vec<u8>,
  /// Unparsed tail of the binary stream.
  bin_buf: Vec<u8>,
  binary_header_done: bool,
  /// Decoded rows accepted so far.
  row_li: Vec<DataRow>,
  /// Estimated heap bytes retained by `row_li`.
  row_byte: usize,
  /// Upper bound of the retained tail, binary buffer and decoded rows.
  cap_byte: usize,
  /// First decode failure, reported when the peer finishes the stream.
  error: Option<Box<PgDiag>>,
}

impl CopyInDecoder {
  /// Creates a decoder for one wire format, target column list and budget.
  ///
  /// `work_mem` bounds the rows retained until `CopyDone`, so a hostile stream
  /// is rejected instead of growing the staging buffer without limit.
  pub(super) fn new(
    format: CopyFormat,
    col_ty_li: Vec<SqlType>,
    delimiter: u8,
    work_mem: usize,
  ) -> Self {
    Self {
      format,
      delimiter,
      col_ty_li,
      tail: Vec::new(),
      bin_buf: Vec::new(),
      binary_header_done: false,
      row_li: Vec::new(),
      row_byte: 0,
      cap_byte: work_mem.clamp(1, COPY_IN_BUF_CAP),
      error: None,
    }
  }

  /// Consumes one `CopyData` payload, decoding every complete record.
  ///
  /// A payload that pushes the retained buffer past `work_mem` is rejected
  /// immediately and the inbound state is dropped.
  pub(super) fn push(&mut self, data: &[u8]) -> PgResult<()> {
    if self.error.is_some() {
      return Ok(());
    }
    // Reject an oversized payload before copying it into the staging buffer.
    if self.retained_byte().saturating_add(data.len()) > self.cap_byte {
      self.reset_stream();
      return Err(cap_diag());
    }
    if self.format == CopyFormat::Binary {
      self.bin_buf.extend_from_slice(data);
      let accepted = self.row_li.len();
      if let Err(diag) = self.decode_binary() {
        self.error = Some(diag);
        return Ok(());
      }
      self.account_row_byte(accepted);
      return self.check_cap();
    }
    self.tail.extend_from_slice(data);
    let parsed = {
      let mut parser = CopyParser::new(&self.tail, self.format, &self.col_ty_li)
        .map_err(bad_copy)?
        .with_delimiter(self.delimiter);
      let mut out = Vec::new();
      loop {
        match parser.next_row() {
          Ok(Some(row)) => out.push(row),
          Ok(None) => break,
          Err(err) => {
            self.error = Some(bad_copy(err));
            return Ok(());
          }
        }
      }
      (out, parser.consumed())
    };
    let (out, consumed) = parsed;
    self.tail.drain(..consumed);
    for row in &out {
      self.row_byte = self.row_byte.saturating_add(decoded_row_byte(row));
    }
    self.row_li.extend(out);
    self.check_cap()
  }

  /// Adds the estimated bytes of the rows appended since `accepted`.
  fn account_row_byte(&mut self, accepted: usize) {
    for row in &self.row_li[accepted..] {
      self.row_byte = self.row_byte.saturating_add(decoded_row_byte(row));
    }
  }

  /// Bytes currently retained by the staging buffers and decoded rows.
  fn retained_byte(&self) -> usize {
    self
      .tail
      .len()
      .saturating_add(self.bin_buf.len())
      .saturating_add(self.row_byte)
  }

  /// Rejects the stream once its retained buffer exceeds `work_mem`.
  fn check_cap(&mut self) -> PgResult<()> {
    if self.retained_byte() <= self.cap_byte {
      return Ok(());
    }
    self.reset_stream();
    Err(cap_diag())
  }

  /// Drops every inbound buffer of the rejected stream.
  fn reset_stream(&mut self) {
    self.tail.clear();
    self.bin_buf.clear();
    self.row_li.clear();
    self.row_byte = 0;
    self.binary_header_done = false;
  }

  /// Finalizes the stream and returns every decoded row.
  pub(super) fn finish(&mut self) -> PgResult<Vec<DataRow>> {
    if let Some(diag) = self.error.take() {
      return Err(diag);
    }
    if self.format == CopyFormat::Binary {
      // Drivers such as pgx omit the optional `-1` row-count trailer.
      if !self.bin_buf.is_empty() {
        return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY row"));
      }
      return Ok(take(&mut self.row_li));
    }
    if !self.tail.is_empty() {
      let parsed = {
        let mut parser = CopyParser::new(&self.tail, self.format, &self.col_ty_li)
          .map_err(bad_copy)?
          .with_delimiter(self.delimiter);
        let mut out = Vec::new();
        while let Some(row) = parser.next_row_final().map_err(bad_copy)? {
          out.push(row);
        }
        out
      };
      self.tail.clear();
      self.row_li.extend(parsed);
    }
    Ok(take(&mut self.row_li))
  }

  /// Decodes every complete binary record of `bin_buf`.
  fn decode_binary(&mut self) -> PgResult<()> {
    const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";
    const HEADER_LEN: usize = 19;
    if !self.binary_header_done {
      if self.bin_buf.len() < HEADER_LEN {
        return Ok(());
      }
      if &self.bin_buf[..SIGNATURE.len()] != SIGNATURE {
        return Err(pg_error(SQLSTATE_BAD_COPY, "invalid binary COPY header"));
      }
      let flags = u32::from_be_bytes([
        self.bin_buf[11],
        self.bin_buf[12],
        self.bin_buf[13],
        self.bin_buf[14],
      ]);
      let ext_len = u32::from_be_bytes([
        self.bin_buf[15],
        self.bin_buf[16],
        self.bin_buf[17],
        self.bin_buf[18],
      ]);
      // PostgreSQL clears the obsolete WITH OIDS bit and then rejects every
      // remaining critical flag in the high half. Bit 31 is critical too, so
      // the mask must not drop it.
      if flags & 0xFFFE_0000 != 0 {
        return Err(pg_error(
          SQLSTATE_BAD_COPY,
          "unrecognized critical flags in binary COPY header",
        ));
      }
      let header_end = HEADER_LEN
        .checked_add(ext_len as usize)
        .filter(|&end| end <= self.bin_buf.len())
        .ok_or_else(|| pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY header"))?;
      self.bin_buf.drain(..header_end);
      self.binary_header_done = true;
    }
    let col_cnt = self.col_ty_li.len();
    let mut pos = 0_usize;
    let mut row_li = Vec::new();
    while self.bin_buf.len() >= pos + 2 {
      let field_cnt = i16::from_be_bytes([self.bin_buf[pos], self.bin_buf[pos + 1]]);
      if field_cnt == -1 {
        pos += 2;
        break;
      }
      if field_cnt < 0 || field_cnt as usize != col_cnt {
        return Err(pg_error(
          SQLSTATE_BAD_COPY,
          "binary COPY row has the wrong field count",
        ));
      }
      let mut cursor = pos + 2;
      let mut raw_li: Vec<Option<&[u8]>> = Vec::with_capacity(col_cnt);
      let mut complete = true;
      for _ in 0..col_cnt {
        if self.bin_buf.len() < cursor + 4 {
          complete = false;
          break;
        }
        let len = i32::from_be_bytes([
          self.bin_buf[cursor],
          self.bin_buf[cursor + 1],
          self.bin_buf[cursor + 2],
          self.bin_buf[cursor + 3],
        ]);
        cursor += 4;
        if len == -1 {
          raw_li.push(None);
          continue;
        }
        let len = usize::try_from(len)
          .map_err(|_| pg_error(SQLSTATE_BAD_COPY, "negative binary COPY field length"))?;
        if self.bin_buf.len() < cursor + len {
          complete = false;
          break;
        }
        raw_li.push(Some(&self.bin_buf[cursor..cursor + len]));
        cursor += len;
      }
      if !complete {
        break;
      }
      let mut decode = DecodeBuf::new();
      let mut row = Vec::with_capacity(col_cnt);
      for (raw, ty) in raw_li.into_iter().zip(&self.col_ty_li) {
        let Some(raw) = raw else {
          row.push(OwnedDatum::Null);
          continue;
        };
        row.push(
          decode
            .decode_binary(*ty, raw)
            .map_err(|err| pg_error(SQLSTATE_BAD_COPY, err.to_string()))?
            .into_owned(),
        );
      }
      row_li.push(row);
      pos = cursor;
    }
    self.bin_buf.drain(..pos);
    self.row_li.extend(row_li);
    Ok(())
  }
}

/// Maps one executor decode failure to the `COPY` diagnostic.
fn bad_copy(err: anydb_exec::Error) -> Box<PgDiag> {
  pg_error(SQLSTATE_BAD_COPY, err.to_string())
}

/// Diagnostic of a `COPY FROM STDIN` stream that outgrew `work_mem`.
fn cap_diag() -> Box<PgDiag> {
  pg_error("54000", "COPY FROM STDIN buffer exceeds work_mem")
}

/// Estimated memory retained by one decoded row.
///
/// Only heap bytes owned by the datum count, so a large text, blob, vector or
/// array payload is bounded without running `Display` formatting.
fn decoded_row_byte(row: &DataRow) -> usize {
  row.iter().fold(
    row.len().saturating_mul(size_of::<OwnedDatum>()),
    |acc, value| acc.saturating_add(datum_heap_byte(value)),
  )
}

fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(item_li) => item_li.len().saturating_mul(size_of::<f32>()),
    _ => 0,
  }
}
