//! `COPY FROM STDIN` decoding and row insertion.

use super::*;

impl EmbedSqlSession {
  /// Inserts one decoded `COPY FROM STDIN` row set through the normal planner.
  pub(super) async fn insert_copy_row_li(
    &mut self,
    insert_sql: &str,
    binary: bool,
    row_li: &[CopyRow],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    Box::pin(async move {
      const STMT: &str = "anydb$copy_in";
      const PORTAL: &str = "anydb$copy_in";
      self
        .parse(STMT, insert_sql, &[], TimeoutBudget::empty(), abort)
        .await?;
      let fmt_code = if binary {
        FormatCode::Binary
      } else {
        FormatCode::Text
      };
      let mut cnt = 0_u64;
      for row in row_li {
        if abort.is_aborted() {
          self.abort_statement().await?;
          return Err(pg_error(
            SQLSTATE_QUERY_CANCELED,
            "canceling statement due to user request",
          ));
        }
        let fmt_li = vec![fmt_code; row.len()];
        let val_li: Vec<Option<&[u8]>> = row.iter().map(|value| value.as_deref()).collect();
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
        cnt = cnt.saturating_add(1);
      }
      self.close_stmt(STMT).await?;
      self.close_portal(PORTAL).await?;
      Ok(cnt)
    })
    .await
  }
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
