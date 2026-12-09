//! `COPY FROM STDIN` decoding and row insertion.

use core::fmt::Write as _;

use super::*;

/// PostgreSQL caps a statement at 65535 bind parameters.
const MAX_COPY_BIND_PARAM: usize = 65_535;

impl EmbedSqlSession {
  /// Inserts one decoded `COPY FROM STDIN` row set through the normal planner.
  ///
  /// Rows are bound as multi-row `INSERT` statements inside one transaction, so
  /// the whole `COPY` either commits or rolls back as a unit and statement-level
  /// triggers observe the statement boundary instead of every row.
  pub(super) async fn insert_copy_row_li(
    &mut self,
    insert_sql: &str,
    binary: bool,
    row_li: &[CopyRow],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    Box::pin(async move {
      let Some(first) = row_li.first() else {
        return Ok(0);
      };
      let col_cnt = first.len();
      if col_cnt == 0 {
        return Err(pg_error(SQLSTATE_BAD_COPY, "COPY row has no fields"));
      }
      let owns_txn = self.txn_state == TransactionStatus::Idle;
      if owns_txn {
        self.exec_begin("BEGIN", timeout).await?;
      }
      let result = self
        .copy_insert_batch_li(insert_sql, binary, row_li, timeout, abort)
        .await;
      match result {
        Ok(cnt) => {
          if owns_txn {
            self.exec_commit(timeout).await?;
          }
          Ok(cnt)
        }
        Err(err) => {
          if owns_txn {
            let _ = self.exec_rollback().await;
          }
          Err(err)
        }
      }
    })
    .await
  }

  /// Executes the decoded rows in bounded multi-row `INSERT` statements.
  async fn copy_insert_batch_li(
    &mut self,
    insert_sql: &str,
    binary: bool,
    row_li: &[CopyRow],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    const STMT: &str = "anydb$copy_in";
    const PORTAL: &str = "anydb$copy_in";
    let col_cnt = row_li.first().map_or(1, Vec::len);
    let max_row_cnt = (MAX_COPY_BIND_PARAM / col_cnt).max(1);
    let fmt_code = if binary {
      FormatCode::Binary
    } else {
      FormatCode::Text
    };
    let mut cnt = 0_u64;
    for batch in row_li.chunks(max_row_cnt) {
      if abort.is_aborted() {
        self.abort_statement().await?;
        return Err(pg_error(
          SQLSTATE_QUERY_CANCELED,
          "canceling statement due to user request",
        ));
      }
      let sql = multi_row_insert_sql(insert_sql, batch.len(), col_cnt)?;
      self.parse(STMT, &sql, &[], timeout, abort).await?;
      let fmt_li = vec![fmt_code; batch.len().saturating_mul(col_cnt)];
      let val_li: Vec<Option<&[u8]>> = batch
        .iter()
        .flat_map(|row| row.iter().map(Option::as_deref))
        .collect();
      self
        .bind(BindReq {
          portal: PORTAL,
          stmt: STMT,
          param_format_li: &fmt_li,
          param_val_li: &val_li,
          result_format_li: &[],
        })
        .await?;
      let out = self.execute_portal(PORTAL, 0, timeout, abort).await?;
      drop(out);
      self.close_stmt(STMT).await?;
      self.close_portal(PORTAL).await?;
      cnt = cnt.saturating_add(u64::try_from(batch.len()).unwrap_or(u64::MAX));
    }
    Ok(cnt)
  }
}

/// Rewrites the single-row parameterized `INSERT` template into `row_cnt` rows.
fn multi_row_insert_sql(template: &str, row_cnt: usize, col_cnt: usize) -> PgResult<String> {
  let Some((head, _)) = template.split_once(" VALUES (") else {
    return Err(pg_error(
      SQLSTATE_PROTOCOL_VIOLATION,
      "COPY INSERT template is malformed",
    ));
  };
  let mut sql = String::with_capacity(template.len().saturating_add(row_cnt * col_cnt * 4));
  sql.push_str(head);
  sql.push_str(" VALUES ");
  let mut param = 1_usize;
  for row in 0..row_cnt {
    if row > 0 {
      sql.push(',');
    }
    sql.push('(');
    for col in 0..col_cnt {
      if col > 0 {
        sql.push(',');
      }
      let _ = write!(sql, "${param}");
      param = param.saturating_add(1);
    }
    sql.push(')');
  }
  Ok(sql)
}
/// Decodes a PostgreSQL text `COPY FROM STDIN` stream into wire-ready rows.
pub(super) fn decode_copy_text(buf: &[u8], delimiter: u8, col_cnt: usize) -> PgResult<CopyRowLi> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  for (idx, &byte) in buf.iter().enumerate() {
    if byte != b'\n' {
      continue;
    }
    let line = &buf[start..idx];
    start = idx + 1;
    if line == b"\\." {
      return Ok(out);
    }
    out.push(decode_copy_text_row(line, delimiter, col_cnt)?);
  }
  if start < buf.len() {
    let line = &buf[start..];
    if line != b"\\." {
      out.push(decode_copy_text_row(line, delimiter, col_cnt)?);
    }
  }
  Ok(out)
}

/// Decodes one text `COPY` line.
pub(super) fn decode_copy_text_row(
  line: &[u8],
  delimiter: u8,
  col_cnt: usize,
) -> PgResult<CopyRow> {
  let mut row = Vec::with_capacity(col_cnt);
  for field in line.split(|&byte| byte == delimiter) {
    if field == b"\\N" {
      row.push(None);
    } else {
      row.push(Some(copy_unescape(field)));
    }
  }
  if row.len() != col_cnt {
    return Err(pg_error(
      SQLSTATE_BAD_COPY,
      format!("COPY row has {} fields, expected {col_cnt}", row.len()),
    ));
  }
  Ok(row)
}

/// Expands the PostgreSQL text `COPY` backslash escapes of one field.
pub(super) fn copy_unescape(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(raw.len());
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    if byte != b'\\' {
      out.push(byte);
      idx += 1;
      continue;
    }
    idx += 1;
    let Some(&escaped) = raw.get(idx) else {
      out.push(b'\\');
      break;
    };
    match escaped {
      b'b' => {
        out.push(8);
        idx += 1;
      }
      b'f' => {
        out.push(12);
        idx += 1;
      }
      b'n' => {
        out.push(b'\n');
        idx += 1;
      }
      b'r' => {
        out.push(b'\r');
        idx += 1;
      }
      b't' => {
        out.push(b'\t');
        idx += 1;
      }
      b'v' => {
        out.push(11);
        idx += 1;
      }
      b'\\' => {
        out.push(b'\\');
        idx += 1;
      }
      b'x' => {
        idx += 1;
        let (value, used) = copy_hex(raw, idx, 2);
        if used == 0 {
          out.push(b'x');
        } else {
          out.push(value);
          idx += used;
        }
      }
      b'0'..=b'7' => {
        let (value, used) = copy_octal(raw, idx);
        out.push(value);
        idx += used;
      }
      other => {
        out.push(other);
        idx += 1;
      }
    }
  }
  out
}

/// Reads at most `max` hexadecimal digits and returns the value and count used.
pub(super) fn copy_hex(raw: &[u8], start: usize, max: usize) -> (u8, usize) {
  let mut value = 0_u16;
  let mut used = 0_usize;
  while used < max {
    let Some(&byte) = raw.get(start + used) else {
      break;
    };
    let Some(digit) = (byte as char).to_digit(16) else {
      break;
    };
    value = (value << 4) | digit as u16;
    used += 1;
  }
  (u8::try_from(value).unwrap_or(0), used)
}

/// Reads at most three octal digits and returns the value and count used.
pub(super) fn copy_octal(raw: &[u8], start: usize) -> (u8, usize) {
  let mut value = 0_u16;
  let mut used = 0_usize;
  while used < 3 {
    let Some(&byte) = raw.get(start + used) else {
      break;
    };
    if !(b'0'..=b'7').contains(&byte) {
      break;
    }
    value = (value << 3) | u16::from(byte - b'0');
    used += 1;
  }
  (u8::try_from(value).unwrap_or(0), used)
}

/// Decodes an RFC 4180 CSV `COPY FROM STDIN` stream into wire-ready rows.
///
/// Quoted fields may contain the delimiter, `""` encodes one literal quote and
/// a quoted field may span several lines. An unquoted empty field is `NULL`; a
/// quoted empty field is the empty string. A line containing only `\.` ends the
/// stream, matching PostgreSQL.
pub(super) fn decode_copy_csv(buf: &[u8], delimiter: u8, col_cnt: usize) -> PgResult<CopyRowLi> {
  let mut out = Vec::new();
  let mut pos = 0_usize;
  while pos < buf.len() {
    match buf[pos] {
      b'\n' | b'\r' => {
        pos += 1;
        continue;
      }
      b'\\'
        if buf.get(pos + 1) == Some(&b'.')
          && matches!(buf.get(pos + 2), None | Some(b'\n') | Some(b'\r')) =>
      {
        break;
      }
      _ => {}
    }
    let mut row = Vec::with_capacity(col_cnt);
    for col in 0..col_cnt {
      if col > 0 {
        if buf.get(pos) != Some(&delimiter) {
          return Err(pg_error(
            SQLSTATE_BAD_COPY,
            format!("COPY row has fewer than {col_cnt} fields"),
          ));
        }
        pos += 1;
      }
      let quoted = buf.get(pos) == Some(&b'"');
      if quoted {
        pos += 1;
      }
      let mut field = Vec::new();
      loop {
        let Some(&byte) = buf.get(pos) else {
          if quoted {
            return Err(pg_error(SQLSTATE_BAD_COPY, "unterminated CSV quoted field"));
          }
          break;
        };
        if quoted {
          if byte != b'"' {
            field.push(byte);
            pos += 1;
            continue;
          }
          if buf.get(pos + 1) == Some(&b'"') {
            field.push(b'"');
            pos += 2;
            continue;
          }
          pos += 1;
          break;
        }
        if byte == delimiter || byte == b'\n' {
          break;
        }
        if byte == b'\r' && buf.get(pos + 1) == Some(&b'\n') {
          break;
        }
        field.push(byte);
        pos += 1;
      }
      row.push(if quoted || !field.is_empty() {
        Some(field)
      } else {
        None
      });
      if col + 1 == col_cnt {
        if buf
          .get(pos)
          .is_some_and(|byte| *byte != b'\r' && *byte != b'\n')
        {
          return Err(pg_error(
            SQLSTATE_BAD_COPY,
            format!("COPY row has more than {col_cnt} fields"),
          ));
        }
        if buf.get(pos) == Some(&b'\r') {
          pos += 1;
        }
        if buf.get(pos) == Some(&b'\n') {
          pos += 1;
        }
      }
    }
    out.push(row);
  }
  Ok(out)
}

/// Decodes a PostgreSQL binary `COPY FROM STDIN` stream into wire-ready rows.
pub(super) fn decode_copy_binary(buf: &[u8], col_cnt: usize) -> PgResult<CopyRowLi> {
  const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";
  const HEADER_LEN: usize = 19;
  if buf.len() < HEADER_LEN || &buf[..SIGNATURE.len()] != SIGNATURE {
    return Err(pg_error(SQLSTATE_BAD_COPY, "invalid binary COPY header"));
  }
  let flag_li = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
  let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]);
  if flag_li & 0x7fff_0000 != 0 {
    return Err(pg_error(SQLSTATE_BAD_COPY, "unsupported binary COPY flags"));
  }
  let mut pos = HEADER_LEN
    .checked_add(ext_len as usize)
    .filter(|&end| end <= buf.len())
    .ok_or_else(|| PgDiag::new(SQLSTATE_BAD_COPY, "truncated binary COPY header"))?;
  let mut out = Vec::new();
  loop {
    let Some((&hi, &lo)) = buf.get(pos).zip(buf.get(pos + 1)) else {
      // PostgreSQL ends the stream at `CopyDone`; drivers such as pgx omit
      // the optional `-1` row-count trailer.
      if pos == buf.len() {
        break;
      }
      return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY row"));
    };
    pos += 2;
    let field_cnt = i16::from_be_bytes([hi, lo]);
    if field_cnt == -1 {
      break;
    }
    if field_cnt < 0 || field_cnt as usize != col_cnt {
      return Err(pg_error(
        SQLSTATE_BAD_COPY,
        "binary COPY row has the wrong field count",
      ));
    }
    let mut row = Vec::with_capacity(col_cnt);
    for _ in 0..col_cnt {
      let Some(byte_li) = buf.get(pos..pos + 4) else {
        return Err(pg_error(
          SQLSTATE_BAD_COPY,
          "truncated binary COPY field length",
        ));
      };
      pos += 4;
      let len = i32::from_be_bytes([byte_li[0], byte_li[1], byte_li[2], byte_li[3]]);
      if len == -1 {
        row.push(None);
        continue;
      }
      let len = usize::try_from(len)
        .map_err(|_| PgDiag::new(SQLSTATE_BAD_COPY, "negative binary COPY field length"))?;
      let Some(value) = buf.get(pos..pos + len) else {
        return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY field"));
      };
      pos += len;
      row.push(Some(value.to_vec()));
    }
    out.push(row);
  }
  Ok(out)
}
