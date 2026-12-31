//! PostgreSQL text and CSV `COPY` field and row writers.

use crate::text::TextCopyOpt;

/// Encodes one optional field in PostgreSQL text `COPY` format into `out`.
pub fn write_text_field(field: Option<&[u8]>, opt: &TextCopyOpt<'_>, out: &mut Vec<u8>) {
  let Some(raw) = field else {
    out.extend_from_slice(opt.null_bytes);
    return;
  };
  let delimiter = opt.delimiter;
  let mut plain_start = 0_usize;
  for (idx, &byte) in raw.iter().enumerate() {
    let escaped: &[u8] = match byte {
      b'\\' => br"\\",
      b'\n' => br"\n",
      b'\r' => br"\r",
      b'\t' => br"\t",
      8 => br"\b",
      11 => br"\v",
      12 => br"\f",
      value if value == delimiter => {
        if plain_start < idx {
          out.extend_from_slice(&raw[plain_start..idx]);
        }
        out.push(b'\\');
        out.push(value);
        plain_start = idx + 1;
        continue;
      }
      _ => continue,
    };
    if plain_start < idx {
      out.extend_from_slice(&raw[plain_start..idx]);
    }
    out.extend_from_slice(escaped);
    plain_start = idx + 1;
  }
  if plain_start < raw.len() {
    out.extend_from_slice(&raw[plain_start..]);
  }
}

/// Encodes one optional field in PostgreSQL CSV `COPY` format into `out`.
pub fn write_csv_field(field: Option<&[u8]>, opt: &TextCopyOpt<'_>, out: &mut Vec<u8>) {
  let Some(raw) = field else {
    out.extend_from_slice(opt.null_bytes);
    return;
  };
  let needs_quote = raw == opt.null_bytes
    || raw
      .iter()
      .any(|&byte| byte == opt.delimiter || byte == opt.quote || byte == b'\r' || byte == b'\n');
  if !needs_quote {
    out.extend_from_slice(raw);
    return;
  }
  out.push(opt.quote);
  let mut plain_start = 0_usize;
  for (idx, &byte) in raw.iter().enumerate() {
    if byte == opt.quote || byte == opt.escape {
      if plain_start < idx {
        out.extend_from_slice(&raw[plain_start..idx]);
      }
      out.push(opt.escape);
      out.push(byte);
      plain_start = idx + 1;
    }
  }
  if plain_start < raw.len() {
    out.extend_from_slice(&raw[plain_start..]);
  }
  out.push(opt.quote);
}

/// Encodes one `\n`-terminated text or CSV `COPY` row into `out`.
pub fn write_copy_row(row: &[Option<&[u8]>], opt: &TextCopyOpt<'_>, out: &mut Vec<u8>) {
  for (idx, &field) in row.iter().enumerate() {
    if idx != 0 {
      out.push(opt.delimiter);
    }
    if opt.csv {
      write_csv_field(field, opt, out);
    } else {
      write_text_field(field, opt, out);
    }
  }
  out.push(b'\n');
}
