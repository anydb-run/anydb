//! Wire format codes and datum text rendering.

use super::*;

pub(super) fn expand_format_code_li_into(
  raw_li: &[FormatCode],
  slot_cnt: usize,
  out: &mut Vec<FormatCode>,
) -> PgResult<()> {
  out.clear();
  if slot_cnt == 0 {
    if raw_li.len() > 1 {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        format!("bind supplies {} format codes for 0 slots", raw_li.len()),
      ));
    }
    out.extend_from_slice(raw_li);
    return Ok(());
  }
  match raw_li {
    [] => out.resize(slot_cnt, FormatCode::Text),
    [single] => out.resize(slot_cnt, *single),
    many if many.len() == slot_cnt => out.extend_from_slice(many),
    _ => {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        format!(
          "bind supplies {} format codes for {slot_cnt} slots",
          raw_li.len()
        ),
      ));
    }
  }
  Ok(())
}

pub(super) fn resolve_col_fmt_li(col_ty_li: &[SqlType], req: &[FormatCode]) -> Vec<FormatCode> {
  match req {
    [] => vec![FormatCode::Text; col_ty_li.len()],
    [single] => vec![*single; col_ty_li.len()],
    many => (0..col_ty_li.len())
      .map(|i| many.get(i).copied().unwrap_or(FormatCode::Text))
      .collect(),
  }
}

pub(super) fn encode_row_cell_into(
  buf: &mut Vec<u8>,
  val: &OwnedDatum,
  col_ty: SqlType,
  fmt: FormatCode,
  time_zone: Option<&TimeZoneSpec>,
) -> PgResult<()> {
  if fmt == FormatCode::Text && matches!(val, OwnedDatum::Float4(_) | OwnedDatum::Float8(_)) {
    push_datum_text_into(buf, val);
    return Ok(());
  }
  let start = buf.len();
  let effective_ty = if col_ty == SqlType::Unknown {
    val.as_datum().sql_type().unwrap_or(SqlType::Text)
  } else {
    col_ty
  };
  if encode_datum_typed_tz(effective_ty, val.as_datum(), fmt, buf, time_zone).is_ok() {
    return Ok(());
  }
  buf.truncate(start);
  if fmt == FormatCode::Binary {
    // A binary result must never silently become text: the client would
    // decode the bytes with the wrong representation instead of failing.
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "cannot encode datum in binary format",
    ));
  }
  push_datum_text_into(buf, val);
  Ok(())
}

pub(super) fn value_type(value: &OwnedDatum) -> SqlType {
  value.as_datum().sql_type().unwrap_or(SqlType::Text)
}

pub(super) fn push_datum_text_into(out: &mut Vec<u8>, value: &OwnedDatum) {
  match value {
    OwnedDatum::Null => {}
    OwnedDatum::Bool(v) => out.push(if *v { b't' } else { b'f' }),
    OwnedDatum::Int1(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint1(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int2(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint2(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int4(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint4(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int8(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint8(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int128(v) => out.extend_from_slice(ItoaBuffer::new().format(v.get()).as_bytes()),
    OwnedDatum::Uint128(v) => out.extend_from_slice(ItoaBuffer::new().format(v.get()).as_bytes()),
    OwnedDatum::Float4(v) => out.extend_from_slice(ZmijBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Float8(v) => out.extend_from_slice(ZmijBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Oid(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Text(v) => out.extend_from_slice(v.as_bytes()),
    OwnedDatum::Bytea(v) => {
      /// Lower-case hexadecimal digits of the PostgreSQL `bytea` text form.
      const HEX: &[u8; 16] = b"0123456789abcdef";
      out.extend_from_slice(b"\\x");
      for byte in v.as_slice() {
        out.push(HEX[usize::from(byte >> 4)]);
        out.push(HEX[usize::from(byte & 0x0F)]);
      }
    }
    other => {
      if encode_datum_text(other.as_datum(), out).is_err() {
        out.extend_from_slice(format!("{other:?}").as_bytes());
      }
    }
  }
}

pub(crate) fn datum_text(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  let mut out = Vec::new();
  push_datum_text_into(&mut out, value);
  Some(out)
}

pub(super) fn u64_text(value: u64) -> String {
  ItoaBuffer::new().format(value).to_owned()
}

pub(super) fn command_tag(prefix: &str, count: usize) -> String {
  let mut tag = String::with_capacity(prefix.len() + 8);
  tag.push_str(prefix);
  tag.push(' ');
  tag.push_str(ItoaBuffer::new().format(count));
  tag
}
