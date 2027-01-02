//! 32-bit `bit` library compatible with LuaBitOp.

use std::rc::Rc;

use super::{number_arg, string_value};
use crate::{
  Error, Result,
  builtin::Native,
  rt::{Key, TableRef, Value},
};

/// `bit` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("band", Native::BitBand),
  ("bor", Native::BitBor),
  ("bxor", Native::BitBxor),
  ("bnot", Native::BitBnot),
  ("lshift", Native::BitLshift),
  ("rshift", Native::BitRshift),
  ("arshift", Native::BitArshift),
  ("rol", Native::BitRol),
  ("ror", Native::BitRor),
  ("bswap", Native::BitBswap),
  ("tobit", Native::BitTobit),
  ("tohex", Native::BitTohex),
];

/// Installs the `bit` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `bit` builtin.
pub(super) fn invoke(native: Native, arg_li: &[Value]) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::BitBand => vec![signed(fold(arg_li, u32::MAX, |acc, raw| acc & raw)?)],
    Native::BitBor => vec![signed(fold(arg_li, 0, |acc, raw| acc | raw)?)],
    Native::BitBxor => vec![signed(fold(arg_li, 0, |acc, raw| acc ^ raw)?)],
    Native::BitBnot => vec![signed(!bit_arg(arg_li, 0)?)],
    Native::BitLshift => {
      let raw = bit_arg(arg_li, 0)?;
      let shift = bit_arg(arg_li, 1)? & 31;
      vec![signed(raw << shift)]
    }
    Native::BitRshift => {
      let raw = bit_arg(arg_li, 0)?;
      let shift = bit_arg(arg_li, 1)? & 31;
      vec![signed(raw >> shift)]
    }
    Native::BitArshift => {
      let raw = i32::from_ne_bytes(bit_arg(arg_li, 0)?.to_ne_bytes());
      let shift = bit_arg(arg_li, 1)? & 31;
      vec![signed(u32::from_ne_bytes((raw >> shift).to_ne_bytes()))]
    }
    Native::BitRol => {
      let raw = bit_arg(arg_li, 0)?;
      let shift = bit_arg(arg_li, 1)? & 31;
      vec![signed(raw.rotate_left(shift))]
    }
    Native::BitRor => {
      let raw = bit_arg(arg_li, 0)?;
      let shift = bit_arg(arg_li, 1)? & 31;
      vec![signed(raw.rotate_right(shift))]
    }
    Native::BitBswap => vec![signed(bit_arg(arg_li, 0)?.swap_bytes())],
    Native::BitTobit => vec![signed(bit_arg(arg_li, 0)?)],
    Native::BitTohex => {
      let raw = bit_arg(arg_li, 0)?;
      let width = match arg_li.get(1) {
        None | Some(Value::Nil) => 8,
        Some(val) => {
          let num = val.to_number().ok_or(Error::Runtime("number expected"))?;
          if !num.is_finite() {
            return Err(Error::Runtime("number out of range"));
          }
          num.trunc().clamp(-8.0, 8.0) as i32
        }
      };
      vec![string_value(to_hex(raw, width))]
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn fold(arg_li: &[Value], init: u32, op: impl Fn(u32, u32) -> u32) -> Result<u32> {
  let mut acc = init;
  for value in arg_li {
    let num = value.to_number().ok_or(Error::Runtime("number expected"))?;
    acc = op(acc, to_bit_u32(num));
  }
  Ok(acc)
}

fn bit_arg(arg_li: &[Value], idx: usize) -> Result<u32> {
  number_arg(arg_li, idx).map(to_bit_u32)
}

fn to_bit_u32(raw: f64) -> u32 {
  if !raw.is_finite() {
    return 0;
  }
  raw.trunc().rem_euclid(4_294_967_296.0) as u32
}

fn signed(raw: u32) -> Value {
  Value::Number(f64::from(i32::from_ne_bytes(raw.to_ne_bytes())))
}

fn to_hex(raw: u32, width: i32) -> Vec<u8> {
  const UPPER: &[u8; 16] = b"0123456789ABCDEF";
  const LOWER: &[u8; 16] = b"0123456789abcdef";
  let upper = width < 0;
  let digits = width.unsigned_abs().clamp(1, 8) as usize;
  let digits_li = if upper { UPPER } else { LOWER };
  let mut out = Vec::with_capacity(digits);
  for idx in (0..digits).rev() {
    let nibble = ((raw >> (idx * 4)) & 0xf) as usize;
    out.push(digits_li[nibble]);
  }
  out
}
