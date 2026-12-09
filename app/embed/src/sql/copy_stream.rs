//! Incremental `COPY TO STDOUT` output and `COPY FROM STDIN` decoding.
//!
//! A `COPY TO` cursor pulls one input chunk per request and emits one framed
//! record at a time, so a large relation never materializes in memory. The
//! matching decoder turns each `CopyData` payload into typed rows as it
//! arrives, keeping only a partial record across messages.

use core::mem::take;
use std::collections::VecDeque;

use anydb_base::OwnedDatum;
use anydb_exec::{CopyFormat, CopyParser, DataRow, ExecContext, PhysExec};
use anydb_pg_proto::{DecodeBuf, PgResult, encode_datum_binary, pg_error};
use anydb_sql_dialect::PgDialect;
use anydb_sysview::PgSysViewProvider;
use hio_sync::AbortToken;

use super::{exec_bridge::exec_diag, *};
use crate::sql::dml_host::split_record_li;

/// One streaming `COPY TO STDOUT` cursor.
pub(crate) struct CopyOutStream {
  exec: PhysExec,
  format: CopyFormat,
  binary: bool,
  /// Binary `PGCOPY` header not yet merged into a chunk.
  header: Option<Vec<u8>>,
  /// Binary row-count trailer not yet emitted.
  trailer_sent: bool,
  /// Records of the most recent chunk not yet handed to the server.
  pending: VecDeque<Vec<u8>>,
  /// Whether this stream owns the autocommit transaction of the statement.
  pub(super) owns_txn: bool,
}

impl CopyOutStream {
  /// Creates a stream over one formatted or raw scan.
  pub(crate) fn new(exec: PhysExec, format: CopyFormat, owns_txn: bool) -> Self {
    Self {
      exec,
      format,
      binary: format == CopyFormat::Binary,
      header: (format == CopyFormat::Binary).then(binary_header),
      trailer_sent: false,
      pending: VecDeque::new(),
      owns_txn,
    }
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
    let mut ctx =
      ExecContext::<PgDialect, PgSysViewProvider>::new_in(budget).with_abort(abort.clone());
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
      let row_li = chunk.into_row_li();
      if row_li.is_empty() {
        continue;
      }
      if self.binary {
        let frame = self.binary_frame(&row_li)?;
        self.pending.push_back(frame);
      } else {
        // One formatted chunk may hold several records. Text escapes embedded
        // newlines, while CSV keeps quoted newlines, so the split follows the
        // wire format.
        for row in row_li {
          for cell in row {
            let OwnedDatum::Text(payload) = cell else {
              continue;
            };
            for record in split_record_li(payload.as_str().as_bytes(), self.format) {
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
  fn binary_frame(&mut self, row_li: &[DataRow]) -> PgResult<Vec<u8>> {
    let mut frame = self.header.take().unwrap_or_default();
    let mut field_buf = Vec::with_capacity(64);
    for row in row_li {
      let ncol = i16::try_from(row.len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for cell in row {
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        field_buf.clear();
        encode_datum_binary(cell.as_datum(), &mut field_buf)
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
  col_ty_li: Vec<SqlType>,
  /// Unparsed tail of the text/CSV stream.
  tail: Vec<u8>,
  /// Unparsed tail of the binary stream.
  bin_buf: Vec<u8>,
  binary_header_done: bool,
  /// Decoded rows accepted so far.
  row_li: Vec<DataRow>,
  /// First decode failure, reported when the peer finishes the stream.
  error: Option<Box<PgDiag>>,
}

impl CopyInDecoder {
  /// Creates a decoder for one wire format and target column list.
  pub(super) fn new(format: CopyFormat, col_ty_li: Vec<SqlType>) -> Self {
    Self {
      format,
      col_ty_li,
      tail: Vec::new(),
      bin_buf: Vec::new(),
      binary_header_done: false,
      row_li: Vec::new(),
      error: None,
    }
  }

  /// Consumes one `CopyData` payload, decoding every complete record.
  pub(super) fn push(&mut self, data: &[u8]) -> PgResult<()> {
    if self.error.is_some() {
      return Ok(());
    }
    if self.format == CopyFormat::Binary {
      self.bin_buf.extend_from_slice(data);
      if let Err(diag) = self.decode_binary() {
        self.error = Some(diag);
      }
      return Ok(());
    }
    self.tail.extend_from_slice(data);
    let parsed = {
      let mut parser =
        CopyParser::new(&self.tail, self.format, &self.col_ty_li).map_err(bad_copy)?;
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
    self.row_li.extend(out);
    Ok(())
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
        let mut parser =
          CopyParser::new(&self.tail, self.format, &self.col_ty_li).map_err(bad_copy)?;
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
      if flags & 0x7fff_0000 != 0 {
        return Err(pg_error(SQLSTATE_BAD_COPY, "unsupported binary COPY flags"));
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
