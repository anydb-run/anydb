//! Native builtins installed into the global table.

use core::{f64::consts::PI, fmt::Write};
use std::rc::Rc;

use super::{
  Ctx, coroutine::invoke as coroutine_invoke, fatal_error, meta::value_text, op::call_sync,
  value_internal, value_public,
};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHostSpi,
  proto::MAX_STACK,
  rt::{Key, Table, TableRef, Thread, Value},
  value::LuaValue,
};

/// Installs the standard libraries and returns the string metatable.
pub(super) fn install_global(global: &TableRef) -> Option<TableRef> {
  let math = Table::new_shared();
  {
    let mut table = math.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("floor", Native::MathFloor);
    set("ceil", Native::MathCeil);
    set("abs", Native::MathAbs);
    set("max", Native::MathMax);
    set("min", Native::MathMin);
    set("sqrt", Native::MathSqrt);
    set("pow", Native::MathPow);
    set("fmod", Native::MathFmod);
    table.raw_set(Key::Str(Rc::from("huge")), Value::Number(f64::INFINITY));
    table.raw_set(Key::Str(Rc::from("pi")), Value::Number(PI));
  }
  let string_lib = Table::new_shared();
  {
    let mut table = string_lib.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("len", Native::StringLen);
    set("sub", Native::StringSub);
    set("upper", Native::StringUpper);
    set("lower", Native::StringLower);
    set("rep", Native::StringRep);
    set("byte", Native::StringByte);
    set("char", Native::StringChar);
    set("format", Native::StringFormat);
  }
  let table_lib = Table::new_shared();
  {
    let mut table = table_lib.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("insert", Native::TableInsert);
    set("remove", Native::TableRemove);
    set("concat", Native::TableConcat);
  }
  let co_lib = Table::new_shared();
  {
    let mut table = co_lib.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("create", Native::CoroutineCreate);
    set("resume", Native::CoroutineResume);
    set("yield", Native::CoroutineYield);
    set("status", Native::CoroutineStatus);
    set("running", Native::CoroutineRunning);
  }
  let redis = Table::new_shared();
  {
    let mut table = redis.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("call", Native::RedisCall);
    set("pcall", Native::RedisPCall);
    set("log", Native::RedisLog);
    set("sha1hex", Native::RedisSha1Hex);
  }
  let str_meta = Table::new_shared();
  str_meta.borrow_mut().raw_set(
    Key::Str(Rc::from("__index")),
    Value::Table(Rc::clone(&string_lib)),
  );
  {
    let mut table = global.borrow_mut();
    let mut set = |name: &str, native: Native| {
      table.raw_set(Key::Str(Rc::from(name)), Value::Native(native));
    };
    set("type", Native::Type);
    set("tostring", Native::ToString);
    set("tonumber", Native::ToNumber);
    set("pairs", Native::Pairs);
    set("ipairs", Native::IPairs);
    set("next", Native::Next);
    set("select", Native::Select);
    set("unpack", Native::Unpack);
    set("rawget", Native::RawGet);
    set("rawset", Native::RawSet);
    set("rawequal", Native::RawEqual);
    set("rawlen", Native::RawLen);
    set("setmetatable", Native::SetMetaTable);
    set("getmetatable", Native::GetMetaTable);
    set("pcall", Native::PCall);
    set("xpcall", Native::Xpcall);
    set("error", Native::ErrorFn);
    set("assert", Native::Assert);
    set("print", Native::Print);
    table.raw_set(Key::Str(Rc::from("math")), Value::Table(math));
    table.raw_set(Key::Str(Rc::from("string")), Value::Table(string_lib));
    table.raw_set(Key::Str(Rc::from("table")), Value::Table(table_lib));
    table.raw_set(Key::Str(Rc::from("coroutine")), Value::Table(co_lib));
    table.raw_set(Key::Str(Rc::from("redis")), Value::Table(redis));
    table.raw_set(
      Key::Str(Rc::from("_VERSION")),
      Value::Str(Rc::from("Lua 5.1")),
    );
    table.raw_set(
      Key::Str(Rc::from("KEYS")),
      Value::Table(Table::new_shared()),
    );
    table.raw_set(
      Key::Str(Rc::from("ARGV")),
      Value::Table(Table::new_shared()),
    );
  }
  Some(str_meta)
}

fn arg(arg_li: &[Value], idx: usize) -> Value {
  arg_li.get(idx).cloned().unwrap_or_default()
}

fn number_arg(arg_li: &[Value], idx: usize) -> Result<f64> {
  arg(arg_li, idx)
    .to_number()
    .ok_or(Error::Runtime("number expected"))
}

fn text_arg(arg_li: &[Value], idx: usize) -> Result<String> {
  arg(arg_li, idx)
    .to_text()
    .ok_or(Error::Runtime("string expected"))
}

fn table_arg(arg_li: &[Value], idx: usize) -> Result<TableRef> {
  match arg(arg_li, idx) {
    Value::Table(table) => Ok(table),
    _ => Err(Error::Runtime("table expected")),
  }
}

fn string_value(raw: String) -> Value {
  Value::Str(Rc::from(raw))
}

pub(super) fn error_value(err: &Error) -> Value {
  match err {
    Error::RaisedValue(raw) => value_internal(raw),
    _ => string_value(format!("{err}")),
  }
}

/// Runs one native builtin.
pub(super) fn invoke_native<H: LuaHostSpi>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Vec<Value>> {
  if let Some(out) = coroutine_invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  match native {
    Native::Type => Ok(vec![string_value(arg(arg_li, 0).type_name().to_owned())]),
    Native::ToString => {
      let text = value_text(thread, ctx, &arg(arg_li, 0))?;
      Ok(vec![string_value(text)])
    }
    Native::ToNumber => {
      let value = arg(arg_li, 0);
      if let Some(base) = arg_li.get(1) {
        let base = base.to_number().unwrap_or(10.0) as u32;
        if !(2..=36).contains(&base) {
          return Err(Error::Runtime("tonumber base is out of range"));
        }
        let Some(text) = value.to_text() else {
          return Ok(vec![Value::Nil]);
        };
        let parsed = u32::from_str_radix(text.trim(), base)
          .map(|raw| Value::Number(f64::from(raw)))
          .unwrap_or(Value::Nil);
        return Ok(vec![parsed]);
      }
      Ok(vec![value.to_number().map_or(Value::Nil, Value::Number)])
    }
    Native::Pairs => {
      let table = arg(arg_li, 0);
      if !matches!(table, Value::Table(_)) {
        return Err(Error::Runtime("pairs expects a table"));
      }
      Ok(vec![Value::Native(Native::Next), table, Value::Nil])
    }
    Native::IPairs => {
      let table = arg(arg_li, 0);
      if !matches!(table, Value::Table(_)) {
        return Err(Error::Runtime("ipairs expects a table"));
      }
      Ok(vec![
        Value::Native(Native::IPairsIter),
        table,
        Value::Number(0.0),
      ])
    }
    Native::Next => {
      let table = table_arg(arg_li, 0)?;
      let key = arg(arg_li, 1);
      let key_li = table.borrow().key_li();
      let start = if matches!(key, Value::Nil) {
        0
      } else {
        key_li
          .iter()
          .position(|item| item.raw_eq(&key))
          .map_or(key_li.len(), |idx| idx + 1)
      };
      let Some(next_key) = key_li.get(start).cloned() else {
        return Ok(vec![Value::Nil]);
      };
      let Some(index) = Key::from_value(&next_key) else {
        return Ok(vec![Value::Nil]);
      };
      let value = table.borrow().raw_get(&index);
      Ok(vec![next_key, value])
    }
    Native::IPairsIter => {
      let table = table_arg(arg_li, 0)?;
      let idx = number_arg(arg_li, 1)? as u32 + 1;
      let key = Key::Number(f64::from(idx).to_bits());
      let value = table.borrow().raw_get(&key);
      if matches!(value, Value::Nil) {
        Ok(vec![Value::Nil])
      } else {
        Ok(vec![Value::Number(f64::from(idx)), value])
      }
    }
    Native::Select => {
      let selector = arg(arg_li, 0);
      if matches!(&selector, Value::Str(raw) if raw.as_ref() == "#") {
        return Ok(vec![Value::Number((arg_li.len() - 1) as f64)]);
      }
      let raw = selector
        .to_number()
        .ok_or(Error::Runtime("select expects a number"))?;
      let total = arg_li.len() as i64;
      let index = if raw < 0.0 {
        total + raw as i64
      } else {
        (raw as i64).min(total)
      };
      if index < 1 {
        return Err(Error::Runtime("select index is out of range"));
      }
      Ok(arg_li[index as usize..].to_vec())
    }
    Native::Unpack => {
      let table = table_arg(arg_li, 0)?;
      let len = table.borrow().length();
      let start = arg_li.get(1).and_then(Value::to_number).unwrap_or(1.0) as u32;
      let end = (arg_li
        .get(2)
        .and_then(Value::to_number)
        .unwrap_or(f64::from(len)) as u32)
        .min(start.saturating_add(MAX_STACK as u32));
      let mut out = Vec::new();
      for idx in start..=end {
        ctx.charge()?;
        let key = Key::Number(f64::from(idx).to_bits());
        out.push(table.borrow().raw_get(&key));
      }
      Ok(out)
    }
    Native::RawGet => {
      let table = table_arg(arg_li, 0)?;
      let Some(key) = Key::from_value(&arg(arg_li, 1)) else {
        return Ok(vec![Value::Nil]);
      };
      Ok(vec![table.borrow().raw_get(&key)])
    }
    Native::RawSet => {
      let table = table_arg(arg_li, 0)?;
      let key = Key::from_value(&arg(arg_li, 1)).ok_or(Error::Runtime("table index is nil"))?;
      table.borrow_mut().raw_set(key, arg(arg_li, 2));
      Ok(vec![Value::Table(table)])
    }
    Native::RawEqual => Ok(vec![Value::Bool(arg(arg_li, 0).raw_eq(&arg(arg_li, 1)))]),
    Native::RawLen => match arg(arg_li, 0) {
      Value::Table(table) => Ok(vec![Value::Number(f64::from(table.borrow().length()))]),
      Value::Str(raw) => Ok(vec![Value::Number(raw.len() as f64)]),
      _ => Err(Error::Runtime("rawlen expects a table or string")),
    },
    Native::SetMetaTable => {
      let table = table_arg(arg_li, 0)?;
      let current = table.borrow().meta();
      if let Some(current) = current {
        let shield = current.borrow().raw_get(&Key::Str(Rc::from("__metatable")));
        if !matches!(shield, Value::Nil) {
          return Err(Error::Runtime("cannot change a protected metatable"));
        }
      }
      let meta = match arg(arg_li, 1) {
        Value::Nil => None,
        Value::Table(meta) => Some(meta),
        _ => return Err(Error::Runtime("metatable must be a table or nil")),
      };
      table.borrow_mut().set_meta(meta);
      Ok(vec![Value::Table(table)])
    }
    Native::GetMetaTable => {
      let meta = match arg(arg_li, 0) {
        Value::Table(table) => table.borrow().meta(),
        Value::Str(_) => ctx.str_meta.clone(),
        _ => None,
      };
      if let Some(meta_table) = &meta {
        let shield = meta_table
          .borrow()
          .raw_get(&Key::Str(Rc::from("__metatable")));
        if !matches!(shield, Value::Nil) {
          return Ok(vec![shield]);
        }
      }
      Ok(vec![meta.map_or(Value::Nil, Value::Table)])
    }
    Native::PCall => {
      let func = arg(arg_li, 0);
      let rest = arg_li.get(1..).unwrap_or_default().to_vec();
      match call_sync(thread, ctx, func, rest) {
        Ok(mut value_li) => {
          let mut out = Vec::with_capacity(value_li.len() + 1);
          out.push(Value::Bool(true));
          out.append(&mut value_li);
          Ok(out)
        }
        Err(err) => {
          if fatal_error(&err) {
            return Err(err);
          }
          Ok(vec![Value::Bool(false), error_value(&err)])
        }
      }
    }
    Native::Xpcall => {
      let func = arg(arg_li, 0);
      let handler = arg(arg_li, 1);
      let rest = arg_li.get(2..).unwrap_or_default().to_vec();
      match call_sync(thread, ctx, func, rest) {
        Ok(mut value_li) => {
          let mut out = Vec::with_capacity(value_li.len() + 1);
          out.push(Value::Bool(true));
          out.append(&mut value_li);
          Ok(out)
        }
        Err(err) => {
          if fatal_error(&err) {
            return Err(err);
          }
          let message = error_value(&err);
          let mut value_li = call_sync(thread, ctx, handler, vec![message])?;
          let mut out = Vec::with_capacity(value_li.len() + 1);
          out.push(Value::Bool(false));
          out.append(&mut value_li);
          Ok(out)
        }
      }
    }
    Native::ErrorFn => Err(Error::RaisedValue(arg(arg_li, 0).to_public())),
    Native::Assert => {
      if arg(arg_li, 0).truthy() {
        return Ok(arg_li.to_vec());
      }
      if arg_li.len() > 1 {
        return Err(Error::RaisedValue(arg(arg_li, 1).to_public()));
      }
      Err(Error::Raised(Box::from("assertion failed!")))
    }
    Native::Print => {
      let mut out = String::new();
      for (idx, value) in arg_li.iter().enumerate() {
        if idx > 0 {
          out.push('\t');
        }
        out.push_str(&value_text(thread, ctx, value)?);
      }
      ctx.host.log(0, &out);
      Ok(Vec::new())
    }
    Native::MathFloor => Ok(vec![Value::Number(number_arg(arg_li, 0)?.floor())]),
    Native::MathCeil => Ok(vec![Value::Number(number_arg(arg_li, 0)?.ceil())]),
    Native::MathAbs => Ok(vec![Value::Number(number_arg(arg_li, 0)?.abs())]),
    Native::MathSqrt => Ok(vec![Value::Number(number_arg(arg_li, 0)?.sqrt())]),
    Native::MathPow => Ok(vec![Value::Number(
      number_arg(arg_li, 0)?.powf(number_arg(arg_li, 1)?),
    )]),
    Native::MathFmod => Ok(vec![Value::Number(
      number_arg(arg_li, 0)? % number_arg(arg_li, 1)?,
    )]),
    Native::MathMax => {
      let mut best = number_arg(arg_li, 0)?;
      for value in arg_li.iter().skip(1) {
        let raw = value.to_number().ok_or(Error::Runtime("number expected"))?;
        if raw > best {
          best = raw;
        }
      }
      Ok(vec![Value::Number(best)])
    }
    Native::MathMin => {
      let mut best = number_arg(arg_li, 0)?;
      for value in arg_li.iter().skip(1) {
        let raw = value.to_number().ok_or(Error::Runtime("number expected"))?;
        if raw < best {
          best = raw;
        }
      }
      Ok(vec![Value::Number(best)])
    }
    Native::StringLen => Ok(vec![Value::Number(text_arg(arg_li, 0)?.len() as f64)]),
    Native::StringUpper => Ok(vec![string_value(text_arg(arg_li, 0)?.to_uppercase())]),
    Native::StringLower => Ok(vec![string_value(text_arg(arg_li, 0)?.to_lowercase())]),
    Native::StringRep => {
      let text = text_arg(arg_li, 0)?;
      let cnt = number_arg(arg_li, 1)?;
      if cnt < 0.0 {
        return Err(Error::Runtime("string repetition count is negative"));
      }
      let cnt = cnt as usize;
      let total = text
        .len()
        .checked_mul(cnt)
        .ok_or(Error::Runtime("repeated string is too large"))?;
      if total > 1_048_576 {
        return Err(Error::Runtime("repeated string is too large"));
      }
      Ok(vec![string_value(text.repeat(cnt))])
    }
    Native::StringSub => {
      let text = text_arg(arg_li, 0)?;
      let bytes = text.as_bytes();
      let len = bytes.len() as i64;
      let mut first = number_arg(arg_li, 1)? as i64;
      let mut last = arg_li.get(2).and_then(Value::to_number).unwrap_or(-1.0) as i64;
      if first < 0 {
        first += len + 1;
      }
      if last < 0 {
        last += len + 1;
      }
      let first = first.max(1);
      let last = last.min(len);
      if first > last {
        return Ok(vec![string_value(String::new())]);
      }
      let slice = bytes
        .get((first - 1) as usize..last as usize)
        .unwrap_or(&[]);
      Ok(vec![string_value(
        String::from_utf8_lossy(slice).into_owned(),
      )])
    }
    Native::StringByte => {
      let text = text_arg(arg_li, 0)?;
      let bytes = text.as_bytes();
      let len = bytes.len() as i64;
      let mut first = number_arg(arg_li, 1).unwrap_or(1.0) as i64;
      let mut last = arg_li
        .get(2)
        .and_then(Value::to_number)
        .unwrap_or(first as f64) as i64;
      if first < 0 {
        first += len + 1;
      }
      if last < 0 {
        last += len + 1;
      }
      let first = first.max(1);
      let last = last.min(len);
      let mut out = Vec::new();
      for idx in first..=last {
        if let Some(byte) = bytes.get((idx - 1) as usize) {
          out.push(Value::Number(f64::from(*byte)));
        }
      }
      Ok(out)
    }
    Native::StringChar => {
      let mut out = String::new();
      for value in arg_li {
        let code = value.to_number().ok_or(Error::Runtime("number expected"))? as u32;
        if let Some(ch) = char::from_u32(code) {
          out.push(ch);
        }
      }
      Ok(vec![string_value(out)])
    }
    Native::StringFormat => {
      let fmt = text_arg(arg_li, 0)?;
      Ok(vec![string_value(format_text(&fmt, &arg_li[1..])?)])
    }
    Native::TableInsert => {
      let table = table_arg(arg_li, 0)?;
      let len = table.borrow().length();
      let (pos, value) = if arg_li.len() >= 3 {
        (number_arg(arg_li, 1)? as u32, arg(arg_li, 2))
      } else {
        (len + 1, arg(arg_li, 1))
      };
      let mut table = table.borrow_mut();
      let mut idx = len + 1;
      while idx > pos {
        ctx.charge()?;
        let key = Key::Number(f64::from(idx - 1).to_bits());
        let item = table.raw_get(&key);
        table.raw_set(Key::Number(f64::from(idx).to_bits()), item);
        idx -= 1;
      }
      table.raw_set(Key::Number(f64::from(pos).to_bits()), value);
      Ok(Vec::new())
    }
    Native::TableRemove => {
      let table = table_arg(arg_li, 0)?;
      let len = table.borrow().length();
      let pos = arg_li
        .get(1)
        .and_then(Value::to_number)
        .unwrap_or(f64::from(len)) as u32;
      let key = Key::Number(f64::from(pos).to_bits());
      let value = table.borrow().raw_get(&key);
      {
        let mut table = table.borrow_mut();
        let mut idx = pos;
        while idx < len {
          ctx.charge()?;
          let next_key = Key::Number(f64::from(idx + 1).to_bits());
          let item = table.raw_get(&next_key);
          table.raw_set(Key::Number(f64::from(idx).to_bits()), item);
          idx += 1;
        }
        table.raw_set(Key::Number(f64::from(len).to_bits()), Value::Nil);
      }
      Ok(vec![value])
    }
    Native::TableConcat => {
      let table = table_arg(arg_li, 0)?;
      let sep = arg_li.get(1).and_then(Value::to_text).unwrap_or_default();
      let len = table.borrow().length();
      let start = arg_li.get(2).and_then(Value::to_number).unwrap_or(1.0) as u32;
      let end = arg_li
        .get(3)
        .and_then(Value::to_number)
        .unwrap_or(f64::from(len)) as u32;
      let mut out = String::new();
      for idx in start..=end {
        ctx.charge()?;
        if idx > start {
          out.push_str(&sep);
        }
        let key = Key::Number(f64::from(idx).to_bits());
        let item = table.borrow().raw_get(&key);
        out.push_str(
          &item
            .to_text()
            .ok_or(Error::Runtime("table.concat expects string values"))?,
        );
      }
      Ok(vec![string_value(out)])
    }
    Native::RedisCall | Native::RedisPCall => {
      let cmd = text_arg(arg_li, 0)?;
      let host_arg_li: Vec<LuaValue> = arg_li[1..].iter().map(value_public).collect();
      let raw = if matches!(native, Native::RedisCall) {
        ctx.host.call(&cmd, &host_arg_li)?
      } else {
        match ctx.host.pcall(&cmd, &host_arg_li) {
          Ok(raw) => raw,
          Err(err) => {
            if fatal_error(&err) {
              return Err(err);
            }
            return Ok(vec![error_value(&err)]);
          }
        }
      };
      Ok(vec![value_internal(&raw)])
    }
    Native::RedisLog => {
      let level = number_arg(arg_li, 0)? as i32;
      let msg = text_arg(arg_li, 1)?;
      ctx.host.log(level, &msg);
      Ok(Vec::new())
    }
    Native::RedisSha1Hex => {
      let text = text_arg(arg_li, 0)?;
      let digest = ctx.host.sha1hex(text.as_bytes())?;
      Ok(vec![Value::Str(Rc::from(&*digest))])
    }
    Native::CoroutineCreate
    | Native::CoroutineResume
    | Native::CoroutineYield
    | Native::CoroutineStatus
    | Native::CoroutineRunning => Err(Error::Runtime("coroutine dispatch failed")),
  }
}

fn format_text(fmt: &str, arg_li: &[Value]) -> Result<String> {
  let mut out = String::new();
  let mut arg_idx = 0usize;
  let mut char_li = fmt.chars().peekable();
  while let Some(ch) = char_li.next() {
    if ch != '%' {
      out.push(ch);
      continue;
    }
    let mut spec = String::new();
    while let Some(&next) = char_li.peek() {
      if next.is_ascii_alphabetic() || next == '%' {
        break;
      }
      spec.push(next);
      let _ = char_li.next();
    }
    let Some(conv) = char_li.next() else {
      out.push('%');
      out.push_str(&spec);
      break;
    };
    let value = arg_li.get(arg_idx).cloned().unwrap_or_default();
    let zero_pad = spec.starts_with('0');
    let width = spec
      .trim_start_matches('-')
      .trim_start_matches('0')
      .split('.')
      .next()
      .and_then(|head| head.parse::<usize>().ok())
      .unwrap_or(0)
      .min(1024);
    match conv {
      '%' => out.push('%'),
      's' => {
        arg_idx += 1;
        let text = value.to_text().unwrap_or_default();
        if width > text.len() {
          for _ in 0..(width - text.len()) {
            out.push(' ');
          }
        }
        out.push_str(&text);
      }
      'd' | 'i' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64;
        if width > 0 && zero_pad {
          let _ = write!(out, "{raw:0width$}");
        } else if width > 0 {
          let _ = write!(out, "{raw:width$}");
        } else {
          let _ = write!(out, "{raw}");
        }
      }
      'f' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0);
        let prec = spec
          .split_once('.')
          .and_then(|(_, tail)| tail.parse::<usize>().ok())
          .unwrap_or(6)
          .min(64);
        if width > 0 {
          let _ = write!(out, "{raw:width$.prec$}");
        } else {
          let _ = write!(out, "{raw:.prec$}");
        }
      }
      'q' => {
        arg_idx += 1;
        out.push('"');
        for item in value.to_text().unwrap_or_default().chars() {
          match item {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
          }
        }
        out.push('"');
      }
      other => {
        out.push('%');
        out.push_str(&spec);
        out.push(other);
      }
    }
  }
  Ok(out)
}
