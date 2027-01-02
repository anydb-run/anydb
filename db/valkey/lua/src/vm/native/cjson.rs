//! `cjson` backed by `sonic-rs` for decoding.

use core::str;
use std::{cell::RefCell, rc::Rc};

use anydb_valkey_proto::format_i64;
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value as JsonValue};

use super::{arg, bytes_arg, string_value};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, Table, TableRef, Value, number_text},
  vm::Ctx,
};

/// Maximum nesting accepted by `cjson.decode` and `cjson.encode`.
const MAX_DEPTH: u32 = 128;
/// Maximum values one encode or decode traversal may visit.
const MAX_NODE_CNT: u32 = 100_000;
/// Maximum encoded/decoded bytes of one `cjson` payload.
const MAX_OUTPUT_BYTES: usize = super::MAX_LUA_STRING_BYTES;
/// Instruction budget stride while pre-scanning raw JSON input.
const PRECHECK_STRIDE: usize = 256;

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
      let mut st = EncState {
        active: Vec::new(),
        node_cnt: 0,
      };
      encode(ctx, &arg(arg_li, 0), &mut out, empty_as_array, 0, &mut st)?;
      vec![string_value(out)]
    }
    Native::JsonDecode => {
      let raw = bytes_arg(arg_li, 0)?;
      precheck_json(ctx, &raw)?;
      let value: JsonValue =
        sonic_rs::from_slice(&raw).map_err(|_| Error::Runtime("malformed json document"))?;
      let mut node_cnt = 0;
      vec![decode(ctx, &value, 0, &mut node_cnt)?]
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

fn precheck_json<H: LuaHost>(ctx: &mut Ctx<'_, H>, raw: &[u8]) -> Result<()> {
  if raw.len() > MAX_OUTPUT_BYTES {
    return Err(Error::Runtime("json document is too large"));
  }
  let mut in_str = false;
  let mut esc = false;
  let mut depth = 0_u32;
  let mut node_est = 1_u32;
  let max_nodes = MAX_NODE_CNT.saturating_mul(2);
  for (idx, &byte) in raw.iter().enumerate() {
    if idx.is_multiple_of(PRECHECK_STRIDE) {
      ctx.charge()?;
    }
    if in_str {
      if esc {
        esc = false;
      } else if byte == b'\\' {
        esc = true;
      } else if byte == b'"' {
        in_str = false;
      }
      continue;
    }
    match byte {
      b'"' => in_str = true,
      b'[' | b'{' => {
        depth = depth.saturating_add(1);
        if depth > MAX_DEPTH {
          return Err(Error::Runtime("json nesting is too deep"));
        }
        node_est = node_est.saturating_add(1);
        if node_est > max_nodes {
          return Err(Error::Runtime("json document has too many nodes"));
        }
      }
      b']' | b'}' => depth = depth.saturating_sub(1),
      b',' => {
        node_est = node_est.saturating_add(1);
        if node_est > max_nodes {
          return Err(Error::Runtime("json document has too many nodes"));
        }
      }
      _ => {}
    }
  }
  Ok(())
}

fn empty_as_array<H: LuaHost>(ctx: &Ctx<'_, H>) -> bool {
  ctx.cjson_empty_as_array
}

fn check_budget(out: &[u8], add: usize) -> Result<()> {
  if out
    .len()
    .checked_add(add)
    .is_none_or(|n| n > MAX_OUTPUT_BYTES)
  {
    return Err(Error::Runtime("json encoding is too large"));
  }
  Ok(())
}

fn push_slice(out: &mut Vec<u8>, slice: &[u8]) -> Result<()> {
  check_budget(out, slice.len())?;
  out.extend_from_slice(slice);
  Ok(())
}

fn decode<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  value: &JsonValue,
  depth: u32,
  node_cnt: &mut u32,
) -> Result<Value> {
  ctx.charge()?;
  if depth > MAX_DEPTH {
    return Err(Error::Runtime("json nesting is too deep"));
  }
  *node_cnt = node_cnt.saturating_add(1);
  if *node_cnt > MAX_NODE_CNT {
    return Err(Error::Runtime("json document has too many nodes"));
  }
  let out = match value.get_type() {
    JsonType::Null => Value::Native(Native::JsonNull),
    JsonType::Boolean => Value::Bool(matches!(value.as_bool(), Some(true))),
    JsonType::Number => {
      let Some(num) = value.as_f64() else {
        return Err(Error::Runtime("json number is out of range"));
      };
      Value::Number(num)
    }
    JsonType::String => {
      let text = match value.as_str() {
        Some(text) => text.as_bytes(),
        None => b"",
      };
      string_value(text.to_vec())
    }
    JsonType::Array => {
      let table = Table::new_shared();
      {
        let mut table = table.borrow_mut();
        if let Some(item_li) = value.as_array() {
          for (idx, item) in item_li.iter().enumerate() {
            table.raw_set(
              Key::Number(Key::number_bits((idx + 1) as f64)),
              decode(ctx, item, depth + 1, node_cnt)?,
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
            table.raw_set(
              Key::Str(Rc::from(key.as_bytes())),
              decode(ctx, item, depth + 1, node_cnt)?,
            );
          }
        }
      }
      Value::Table(table)
    }
  };
  Ok(out)
}

/// Bounds shared by one encode traversal.
struct EncState {
  active: Vec<*const RefCell<Table>>,
  node_cnt: u32,
}

fn encode<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  value: &Value,
  out: &mut Vec<u8>,
  empty_as_array: bool,
  depth: u32,
  st: &mut EncState,
) -> Result<()> {
  ctx.charge()?;
  if depth > MAX_DEPTH {
    return Err(Error::Runtime("json nesting is too deep"));
  }
  st.node_cnt = st.node_cnt.saturating_add(1);
  if st.node_cnt > MAX_NODE_CNT {
    return Err(Error::Runtime("json document has too many nodes"));
  }
  if out.len() > MAX_OUTPUT_BYTES {
    return Err(Error::Runtime("json encoding is too large"));
  }
  match value {
    Value::Nil => push_slice(out, b"null")?,
    Value::Bool(true) => push_slice(out, b"true")?,
    Value::Bool(false) => push_slice(out, b"false")?,
    Value::Native(Native::JsonNull) => push_slice(out, b"null")?,
    Value::Number(raw) => {
      if !raw.is_finite() {
        return Err(Error::Runtime("cannot serialise non-finite number"));
      }
      if raw.fract() == 0.0 && raw.abs() < 1e15 && raw.to_bits() != (-0.0_f64).to_bits() {
        let mut buf = [0_u8; 20];
        push_slice(out, format_i64(*raw as i64, &mut buf))?;
      } else {
        push_slice(out, number_text(*raw).as_bytes())?;
      }
    }
    Value::Str(raw) => escape(raw, out)?,
    Value::Table(table) => encode_table(ctx, table, out, empty_as_array, depth, st)?,
    Value::Func(_) | Value::Native(_) | Value::Thread(_) => {
      return Err(Error::Runtime("cannot serialise a function value"));
    }
  }
  Ok(())
}

fn encode_table<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  table: &TableRef,
  out: &mut Vec<u8>,
  empty_as_array: bool,
  depth: u32,
  st: &mut EncState,
) -> Result<()> {
  let ptr = Rc::as_ptr(table);
  if st.active.contains(&ptr) {
    return Err(Error::Runtime("cannot serialise a cyclic table"));
  }
  st.active.push(ptr);
  let result = encode_table_inner(ctx, table, out, empty_as_array, depth, st);
  st.active.pop();
  result
}

fn encode_table_inner<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  table: &TableRef,
  out: &mut Vec<u8>,
  empty_as_array: bool,
  depth: u32,
  st: &mut EncState,
) -> Result<()> {
  let (len, field_cnt) = {
    let table = table.borrow();
    (table.length() as usize, table.field_cnt())
  };
  if field_cnt == 0 {
    return push_slice(out, if empty_as_array { b"[]" } else { b"{}" });
  }
  if field_cnt == len {
    push_slice(out, b"[")?;
    for idx in 1..=len {
      if idx > 1 {
        push_slice(out, b",")?;
      }
      let item = table
        .borrow()
        .raw_get(&Key::Number(Key::number_bits(idx as f64)));
      encode(ctx, &item, out, empty_as_array, depth + 1, st)?;
    }
    return push_slice(out, b"]");
  }
  push_slice(out, b"{")?;
  let table = table.borrow();
  for (idx, (key, value)) in table.entry_li().enumerate() {
    if idx > 0 {
      push_slice(out, b",")?;
    }
    match key {
      Key::Str(raw) => escape(raw, out)?,
      Key::Number(bits) => escape(number_text(f64::from_bits(*bits)).as_bytes(), out)?,
      Key::Bool(raw) => escape(if *raw { b"true" } else { b"false" }, out)?,
      _ => return Err(Error::Runtime("cannot serialise a non-scalar key")),
    }
    push_slice(out, b":")?;
    encode(ctx, value, out, empty_as_array, depth + 1, st)?;
  }
  push_slice(out, b"}")
}

fn escape(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
  let Ok(text) = str::from_utf8(raw) else {
    return Err(Error::Runtime("cannot serialise invalid UTF-8 string"));
  };
  push_slice(out, b"\"")?;
  for ch in text.chars() {
    push_char(ch, out)?;
  }
  push_slice(out, b"\"")
}

fn push_char(ch: char, out: &mut Vec<u8>) -> Result<()> {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  match ch {
    '"' => push_slice(out, b"\\\""),
    '\\' => push_slice(out, b"\\\\"),
    '\n' => push_slice(out, b"\\n"),
    '\r' => push_slice(out, b"\\r"),
    '\t' => push_slice(out, b"\\t"),
    '\u{08}' => push_slice(out, b"\\b"),
    '\u{0c}' => push_slice(out, b"\\f"),
    other if (other as u32) < 0x20 => {
      let code = (other as u32) as usize;
      let buf = [
        b'\\',
        b'u',
        b'0',
        b'0',
        HEX[(code >> 4) & 0xf],
        HEX[code & 0xf],
      ];
      push_slice(out, &buf)
    }
    other => {
      let mut buf = [0u8; 4];
      push_slice(out, other.encode_utf8(&mut buf).as_bytes())
    }
  }
}
