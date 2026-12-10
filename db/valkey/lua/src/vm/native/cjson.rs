//! `cjson` backed by `sonic-rs` for decoding.

use core::str;
use std::rc::Rc;

use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value as JsonValue};

use super::{arg, bytes_arg, string_value};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, Table, TableRef, Value, number_text},
  vm::Ctx,
};

/// `cjson` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("encode", Native::JsonEncode),
  ("decode", Native::JsonDecode),
];

/// Installs the `cjson` library.
pub(super) fn install(table: &TableRef) {
  {
    let mut lib = table.borrow_mut();
    for &(name, native) in ENTRY_LI {
      lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
    }
    lib.raw_set(
      Key::Str(Rc::from(b"null".as_slice())),
      Value::Native(Native::JsonNull),
    );
  }
  let meta = Table::new_shared();
  meta.borrow_mut().raw_set(
    Key::Str(Rc::from(b"__newindex".as_slice())),
    Value::Native(Native::JsonEmptyArrayOption),
  );
  table.borrow_mut().set_meta(Some(meta));
}

/// Dispatches one `cjson` builtin.
pub(super) fn invoke<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::JsonEncode => {
      let mut out = Vec::new();
      let empty_as_array = empty_as_array(ctx);
      encode(&arg(arg_li, 0), &mut out, empty_as_array, 0)?;
      vec![string_value(out)]
    }
    Native::JsonDecode => {
      let raw = bytes_arg(arg_li, 0)?;
      let value: JsonValue =
        sonic_rs::from_slice(&raw).map_err(|_| Error::Runtime("malformed json document"))?;
      vec![decode(&value)?]
    }
    Native::JsonEmptyArrayOption => {
      let key = bytes_arg(arg_li, 1)?;
      if key.as_slice() != b"encode_empty_table_as_array" {
        return Err(Error::Runtime("unknown cjson option"));
      }
      ctx.cjson_empty_as_array = arg(arg_li, 2).truthy();
      Vec::new()
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn empty_as_array<H: LuaHost>(ctx: &Ctx<'_, H>) -> bool {
  ctx.cjson_empty_as_array
}

fn decode(value: &JsonValue) -> Result<Value> {
  let out = match value.get_type() {
    JsonType::Null => Value::Native(Native::JsonNull),
    JsonType::Boolean => Value::Bool(value.as_bool().unwrap_or(false)),
    JsonType::Number => Value::Number(value.as_f64().unwrap_or(0.0)),
    JsonType::String => string_value(value.as_str().unwrap_or_default().as_bytes().to_vec()),
    JsonType::Array => {
      let table = Table::new_shared();
      {
        let mut table = table.borrow_mut();
        if let Some(item_li) = value.as_array() {
          for (idx, item) in item_li.iter().enumerate() {
            table.raw_set(
              Key::Number(Key::number_bits((idx + 1) as f64)),
              decode(item)?,
            );
          }
        }
      }
      Value::Table(table)
    }
    JsonType::Object => {
      let table = Table::new_shared();
      {
        let mut table = table.borrow_mut();
        if let Some(pair_li) = value.as_object() {
          for (key, item) in pair_li.iter() {
            table.raw_set(Key::Str(Rc::from(key.as_bytes())), decode(item)?);
          }
        }
      }
      Value::Table(table)
    }
  };
  Ok(out)
}

fn encode(value: &Value, out: &mut Vec<u8>, empty_as_array: bool, depth: u32) -> Result<()> {
  if depth > 128 {
    return Err(Error::Runtime("json nesting is too deep"));
  }
  match value {
    Value::Nil => out.extend_from_slice(b"null"),
    Value::Bool(true) => out.extend_from_slice(b"true"),
    Value::Bool(false) => out.extend_from_slice(b"false"),
    Value::Native(Native::JsonNull) => out.extend_from_slice(b"null"),
    Value::Number(raw) => {
      if !raw.is_finite() {
        return Err(Error::Runtime("cannot serialise non-finite number"));
      }
      if raw.fract() == 0.0 && raw.abs() < 1e15 {
        out.extend_from_slice((*raw as i64).to_string().as_bytes());
      } else {
        out.extend_from_slice(number_text(*raw).as_bytes());
      }
    }
    Value::Str(raw) => escape(raw, out),
    Value::Table(table) => encode_table(table, out, empty_as_array, depth)?,
    Value::Func(_) | Value::Native(_) | Value::Thread(_) => {
      return Err(Error::Runtime("cannot serialise a function value"));
    }
  }
  Ok(())
}

fn encode_table(
  table: &TableRef,
  out: &mut Vec<u8>,
  empty_as_array: bool,
  depth: u32,
) -> Result<()> {
  let (len, field_cnt) = {
    let table = table.borrow();
    (table.length() as usize, table.field_cnt())
  };
  if field_cnt == 0 {
    out.extend_from_slice(if empty_as_array { b"[]" } else { b"{}" });
    return Ok(());
  }
  if field_cnt == len {
    out.push(b'[');
    let table = table.borrow();
    for idx in 1..=len {
      if idx > 1 {
        out.push(b',');
      }
      encode(
        &table.raw_get(&Key::Number(Key::number_bits(idx as f64))),
        out,
        empty_as_array,
        depth + 1,
      )?;
    }
    out.push(b']');
    return Ok(());
  }
  out.push(b'{');
  let table = table.borrow();
  let mut first = true;
  for (key, value) in table.entry_li() {
    if !first {
      out.push(b',');
    }
    first = false;
    let key_bytes = match key {
      Key::Str(raw) => raw.to_vec(),
      Key::Number(bits) => number_text(f64::from_bits(*bits)).into_bytes(),
      Key::Bool(raw) => {
        if *raw {
          b"true".to_vec()
        } else {
          b"false".to_vec()
        }
      }
      _ => return Err(Error::Runtime("cannot serialise a non-scalar key")),
    };
    escape(&key_bytes, out);
    out.push(b':');
    encode(value, out, empty_as_array, depth + 1)?;
  }
  out.push(b'}');
  Ok(())
}

fn escape(raw: &[u8], out: &mut Vec<u8>) {
  out.push(b'"');
  match str::from_utf8(raw) {
    Ok(text) => {
      for ch in text.chars() {
        push_char(ch, out);
      }
    }
    Err(_) => {
      for byte in raw {
        match byte {
          b'"' => out.extend_from_slice(b"\\\""),
          b'\\' => out.extend_from_slice(b"\\\\"),
          0x20..=0x7e => out.push(*byte),
          _ => push_hex(*byte, out),
        }
      }
    }
  }
  out.push(b'"');
}

fn push_char(ch: char, out: &mut Vec<u8>) {
  match ch {
    '"' => out.extend_from_slice(b"\\\""),
    '\\' => out.extend_from_slice(b"\\\\"),
    '\n' => out.extend_from_slice(b"\\n"),
    '\r' => out.extend_from_slice(b"\\r"),
    '\t' => out.extend_from_slice(b"\\t"),
    '\u{08}' => out.extend_from_slice(b"\\b"),
    '\u{0c}' => out.extend_from_slice(b"\\f"),
    other if (other as u32) < 0x20 => {
      let code = other as u32;
      out.extend_from_slice(format!("\\u{code:04x}").as_bytes());
    }
    other => {
      let mut buf = [0u8; 4];
      out.extend_from_slice(other.encode_utf8(&mut buf).as_bytes());
    }
  }
}

fn push_hex(byte: u8, out: &mut Vec<u8>) {
  out.extend_from_slice(format!("\\u{byte:04x}").as_bytes());
}
