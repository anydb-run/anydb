//! Lua `struct` library with `c0` length-prefixed blobs.

use std::rc::Rc;

use super::{arg, bytes_arg, checked_out_len, string_value};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, TableRef, Value},
  vm::Ctx,
};

/// `struct` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("pack", Native::StructPack),
  ("unpack", Native::StructUnpack),
  ("size", Native::StructSize),
];

/// Installs the `struct` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `struct` builtin.
pub(super) fn invoke<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::StructPack => {
      let fmt = bytes_arg(arg_li, 0)?;
      let op_li = parse(&fmt)?;
      vec![string_value(pack(ctx, &op_li, arg_li)?)]
    }
    Native::StructUnpack => {
      let fmt = bytes_arg(arg_li, 0)?;
      let raw = bytes_arg(arg_li, 1)?;
      let start = unpack_start(arg_li.get(2), raw.len())?;
      let op_li = parse(&fmt)?;
      unpack(ctx, &op_li, &raw, start)?
    }
    Native::StructSize => {
      let fmt = bytes_arg(arg_li, 0)?;
      let op_li = parse(&fmt)?;
      match size(&op_li) {
        Some(total) => vec![Value::Number(total as f64)],
        None => vec![Value::Nil],
      }
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

#[derive(Clone, Copy, PartialEq)]
enum Endian {
  Little,
  Big,
}

#[derive(Clone, Copy)]
enum Kind {
  Pad,
  Int { size: u8, signed: bool },
  Float(u8),
  CStr,
  Fixed(usize),
  Prefix,
}

#[derive(Clone, Copy)]
struct Op {
  kind: Kind,
  endian: Endian,
  align: usize,
}

fn parse(fmt: &[u8]) -> Result<Vec<Op>> {
  let mut op_li = Vec::new();
  let mut endian = Endian::Little;
  let mut align = 1usize;
  let mut at = 0usize;
  while let Some(&ch) = fmt.get(at) {
    at += 1;
    match ch {
      b' ' | b'\t' | b'\n' | b'\r' => {}
      b'<' => endian = Endian::Little,
      b'>' => endian = Endian::Big,
      b'=' => endian = Endian::Little,
      b'!' => {
        let (value, next) = number(fmt, at);
        align = match value {
          None => 8,
          Some(0) => return Err(Error::Runtime("invalid alignment")),
          Some(raw) => raw,
        };
        at = next;
      }
      b'x' => op_li.push(Op {
        kind: Kind::Pad,
        endian,
        align,
      }),
      b'b' => int_op(&mut op_li, 1, true, endian, align),
      b'B' => int_op(&mut op_li, 1, false, endian, align),
      b'h' => int_op(&mut op_li, 2, true, endian, align),
      b'H' => int_op(&mut op_li, 2, false, endian, align),
      b'l' => int_op(&mut op_li, 8, true, endian, align),
      b'L' => int_op(&mut op_li, 8, false, endian, align),
      b'i' | b'I' => {
        let (value, next) = number(fmt, at);
        at = next;
        let size = match value {
          None => 4,
          Some(raw @ 1..=8) => raw as u8,
          Some(_) => return Err(Error::Runtime("invalid integral size")),
        };
        int_op(&mut op_li, size, ch == b'i', endian, align);
      }
      b'f' => float_op(&mut op_li, 4, endian, align),
      b'd' | b'n' => float_op(&mut op_li, 8, endian, align),
      b's' => op_li.push(Op {
        kind: Kind::CStr,
        endian,
        align,
      }),
      b'c' => {
        let (value, next) = number(fmt, at);
        at = next;
        let kind = match value.unwrap_or(1) {
          0 => Kind::Prefix,
          raw => Kind::Fixed(raw.clamp(1, 1_048_576)),
        };
        op_li.push(Op {
          kind,
          endian,
          align,
        });
      }
      _ => return Err(Error::Runtime("invalid struct option")),
    }
  }
  Ok(op_li)
}

fn number(fmt: &[u8], mut at: usize) -> (Option<usize>, usize) {
  let start = at;
  let mut value = 0usize;
  while let Some(&ch) = fmt.get(at) {
    if !ch.is_ascii_digit() {
      break;
    }
    value = value
      .saturating_mul(10)
      .saturating_add(usize::from(ch - b'0'));
    at += 1;
  }
  if at == start {
    (None, at)
  } else {
    (Some(value.min(1_048_576)), at)
  }
}

fn int_op(op_li: &mut Vec<Op>, size: u8, signed: bool, endian: Endian, align: usize) {
  op_li.push(Op {
    kind: Kind::Int { size, signed },
    endian,
    align,
  });
}

fn float_op(op_li: &mut Vec<Op>, size: u8, endian: Endian, align: usize) {
  op_li.push(Op {
    kind: Kind::Float(size),
    endian,
    align,
  });
}

fn size(op_li: &[Op]) -> Option<usize> {
  let mut offset = 0usize;
  for op in op_li {
    offset = align_to(offset, align_step(op));
    offset += match op.kind {
      Kind::Pad => 1,
      Kind::Int { size, .. } | Kind::Float(size) => usize::from(size),
      Kind::CStr | Kind::Prefix => return None,
      Kind::Fixed(len) => len,
    };
  }
  Some(offset)
}

/// Alignment step of one item: capped by the item size, and skipped for
/// byte-oriented kinds like the reference C implementation.
fn align_step(op: &Op) -> usize {
  match op.kind {
    Kind::Pad | Kind::CStr | Kind::Fixed(_) | Kind::Prefix => 1,
    Kind::Int { size, .. } | Kind::Float(size) => op.align.min(usize::from(size)),
  }
}

fn align_to(offset: usize, align: usize) -> usize {
  if align <= 1 {
    offset
  } else {
    offset.div_ceil(align) * align
  }
}

fn pack<H: LuaHost>(ctx: &mut Ctx<'_, H>, op_li: &[Op], arg_li: &[Value]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  let mut arg_idx = 1usize;
  for op in op_li {
    ctx.charge()?;
    let aligned = align_to(out.len(), align_step(op));
    checked_out_len(aligned, 0)?;
    out.resize(aligned, 0);
    match op.kind {
      Kind::Pad => {
        checked_out_len(out.len(), 1)?;
        out.push(0);
      }
      Kind::Int { size, signed } => {
        checked_out_len(out.len(), usize::from(size))?;
        let raw = arg(arg_li, arg_idx)
          .to_number()
          .ok_or(Error::Runtime("number expected"))?;
        arg_idx += 1;
        if !raw.is_finite() || raw < (i64::MIN as f64) || raw >= 18_446_744_073_709_551_616.0 {
          return Err(Error::Runtime("integer overflow"));
        }
        let truncated = raw.trunc();
        let bits = if truncated >= 0.0 {
          truncated as u64
        } else {
          u64::from_ne_bytes((truncated as i64).to_ne_bytes())
        };
        write_int(&mut out, bits, size, op.endian, signed);
      }
      Kind::Float(size) => {
        checked_out_len(out.len(), usize::from(size))?;
        let raw = arg(arg_li, arg_idx)
          .to_number()
          .ok_or(Error::Runtime("number expected"))?;
        arg_idx += 1;
        if size == 4 {
          write_byte(
            &mut out,
            &(raw as f32).to_bits().to_be_bytes(),
            op.endian,
            4,
          );
        } else {
          write_byte(&mut out, &raw.to_bits().to_be_bytes(), op.endian, 8);
        }
      }
      Kind::CStr => {
        let raw = arg(arg_li, arg_idx)
          .to_bytes()
          .ok_or(Error::Runtime("string expected"))?;
        arg_idx += 1;
        checked_out_len(out.len(), raw.len().saturating_add(1))?;
        out.extend_from_slice(&raw);
        out.push(0);
      }
      Kind::Fixed(len) => {
        let raw = arg(arg_li, arg_idx)
          .to_bytes()
          .ok_or(Error::Runtime("string expected"))?;
        arg_idx += 1;
        write_fixed(&mut out, &raw, len)?;
      }
      Kind::Prefix => {
        let raw = arg(arg_li, arg_idx)
          .to_bytes()
          .ok_or(Error::Runtime("string expected"))?;
        arg_idx += 1;
        checked_out_len(out.len(), raw.len())?;
        out.extend_from_slice(&raw);
      }
    }
  }
  Ok(out)
}

fn write_fixed(out: &mut Vec<u8>, raw: &[u8], len: usize) -> Result<()> {
  let aligned = checked_out_len(out.len(), len)?;
  let take = raw.len().min(len);
  out.extend_from_slice(raw.get(..take).unwrap_or(&[]));
  out.resize(aligned, 0);
  Ok(())
}

fn write_int(out: &mut Vec<u8>, value: u64, size: u8, endian: Endian, _signed: bool) {
  let raw = value.to_be_bytes();
  write_byte(out, &raw, endian, usize::from(size));
}

fn write_byte(out: &mut Vec<u8>, be: &[u8], endian: Endian, size: usize) {
  let tail = be.get(be.len().saturating_sub(size)..).unwrap_or(be);
  match endian {
    Endian::Big => out.extend_from_slice(tail),
    Endian::Little => out.extend(tail.iter().rev()),
  }
}

fn unpack_start(pos_arg: Option<&Value>, len: usize) -> Result<usize> {
  let Some(val) = pos_arg else {
    return Ok(0);
  };
  if matches!(val, Value::Nil) {
    return Ok(0);
  }
  let pos = val.to_number().ok_or(Error::Runtime("number expected"))? as isize;
  if pos == 0 {
    return Err(Error::Runtime("invalid position"));
  }
  let start = if pos > 0 { pos - 1 } else { len as isize + pos };
  if start < 0 {
    return Err(Error::Runtime("data string too short"));
  }
  let start = start as usize;
  if start > len {
    return Err(Error::Runtime("truncated struct data"));
  }
  Ok(start)
}

#[derive(Clone, Copy)]
enum PrefixLen {
  Valid(u64),
  Negative,
}

fn unpack<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  op_li: &[Op],
  raw: &[u8],
  start: usize,
) -> Result<Vec<Value>> {
  let mut out = Vec::new();
  let mut at = start;
  let mut last_len: Option<PrefixLen> = None;
  for op in op_li {
    ctx.charge()?;
    at = align_to(at, align_step(op));
    match op.kind {
      Kind::Pad => {
        last_len = None;
        if at >= raw.len() {
          return Err(Error::Runtime("truncated struct data"));
        }
        at += 1;
      }
      Kind::Int { size, signed } => {
        let (value, raw_value) = read_int(raw, at, size, op.endian, signed)?;
        at += usize::from(size);
        // The `c0` prefix decodes its length from the previous integer. Keep
        // the unsigned representation so an `I8`/`L` with the MSB set is
        // treated as a huge length (and rejected) instead of wrapping to a
        // negative `i64` and silently decoding zero bytes.
        last_len = Some(if signed {
          if value < 0 {
            PrefixLen::Negative
          } else {
            PrefixLen::Valid(u64::from_ne_bytes(value.to_ne_bytes()))
          }
        } else {
          PrefixLen::Valid(raw_value)
        });
        out.push(Value::Number(if signed {
          value as f64
        } else {
          raw_value as f64
        }));
      }
      Kind::Float(size) => {
        last_len = None;
        let value = read_float(raw, at, size, op.endian)?;
        at += usize::from(size);
        out.push(Value::Number(value));
      }
      Kind::CStr => {
        last_len = None;
        let rest = raw
          .get(at..)
          .ok_or(Error::Runtime("truncated struct data"))?;
        let len = rest
          .iter()
          .position(|byte| *byte == 0)
          .ok_or(Error::Runtime("unterminated struct string"))?;
        out.push(string_value(rest.get(..len).unwrap_or(&[]).to_vec()));
        at += len + 1;
      }
      Kind::Fixed(len) => {
        last_len = None;
        let end = at
          .checked_add(len)
          .ok_or(Error::Runtime("truncated struct data"))?;
        let slice = raw
          .get(at..end)
          .ok_or(Error::Runtime("truncated struct data"))?;
        out.push(string_value(slice.to_vec()));
        at = end;
      }
      Kind::Prefix => {
        let Some(prefix) = last_len.take() else {
          return Err(Error::Runtime(
            "c0 requires an immediately preceding integer",
          ));
        };
        let PrefixLen::Valid(raw_len) = prefix else {
          return Err(Error::Runtime("invalid string length"));
        };
        let len = usize::try_from(raw_len).map_err(|_| Error::Runtime("truncated struct data"))?;
        let end = at
          .checked_add(len)
          .ok_or(Error::Runtime("truncated struct data"))?;
        let slice = raw
          .get(at..end)
          .ok_or(Error::Runtime("truncated struct data"))?;
        out.pop();
        out.push(string_value(slice.to_vec()));
        at = end;
      }
    }
  }
  out.push(Value::Number((at + 1) as f64));
  Ok(out)
}

fn read_int(raw: &[u8], at: usize, size: u8, endian: Endian, signed: bool) -> Result<(i64, u64)> {
  let mut value = 0u64;
  for idx in 0..usize::from(size) {
    let byte = *raw
      .get(at + idx)
      .ok_or(Error::Runtime("truncated struct data"))?;
    value = match endian {
      Endian::Big => (value << 8) | u64::from(byte),
      Endian::Little => value | (u64::from(byte) << (idx * 8)),
    };
  }
  let signed_value = if signed {
    let shift = 64u32.saturating_sub(u32::from(size) * 8);
    ((value << shift) as i64) >> shift
  } else {
    value as i64
  };
  Ok((signed_value, value))
}

fn read_float(raw: &[u8], at: usize, size: u8, endian: Endian) -> Result<f64> {
  let width = usize::from(size);
  let slice = raw
    .get(at..at + width)
    .ok_or(Error::Runtime("truncated struct data"))?;
  if width == 4 {
    let mut bytes = [0u8; 4];
    bytes.copy_from_slice(slice);
    let bits = match endian {
      Endian::Big => u32::from_be_bytes(bytes),
      Endian::Little => u32::from_le_bytes(bytes),
    };
    return Ok(f64::from(f32::from_bits(bits)));
  }
  let mut bytes = [0u8; 8];
  bytes.copy_from_slice(slice);
  let bits = match endian {
    Endian::Big => u64::from_be_bytes(bytes),
    Endian::Little => u64::from_le_bytes(bytes),
  };
  Ok(f64::from_bits(bits))
}
