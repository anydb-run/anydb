//! Comparison helpers shared by the `btree_gin` operator-class shims.

use core::{
  cmp::Ordering,
  ffi::{CStr, c_char, c_void},
  mem::size_of,
  slice::from_raw_parts,
  str::from_utf8,
};
use std::net::IpAddr;

use anydb_plugin_core::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_INVALID_TEXT_REPRESENTATION};

use crate::{
  abi_type::{FunctionCallInfoBaseData, NullableDatum, PgDatum},
  error_shim::{raise_now, raise_pg_error_owned},
  varlena::{try_bytes_to_varlena, varlena_to_bytes},
};

/// PostgreSQL microseconds per day (`USECS_PER_DAY`).
pub(super) const USECS_PER_DAY: i64 = 86_400_000_000;
/// PostgreSQL date/timestamp epoch offset in days (`POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE`).
pub(super) const INTERVAL_DAYS_PER_MONTH: i128 = 30;
/// `Numeric` header tags (`numeric.c`).
const NUMERIC_SIGN_MASK: u16 = 0xC000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_SHORT: u16 = 0x8000;
const NUMERIC_SPECIAL: u16 = 0xC000;
const NUMERIC_EXT_SIGN_MASK: u16 = 0xF000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;
const NUMERIC_SHORT_SIGN_MASK: u16 = 0x2000;
const NUMERIC_SHORT_WEIGHT_SIGN_MASK: u16 = 0x0040;
const NUMERIC_SHORT_WEIGHT_MASK: u16 = 0x003F;
/// `PGSQL_AF_INET` / `PGSQL_AF_INET6` tags.
const PGSQL_AF_INET: u8 = 2;
const PGSQL_AF_INET6: u8 = 3;

/// Reads one positional `Datum` from a V1 call frame.
///
/// # Safety
/// `fcinfo` must point to a live `FunctionCallInfoBaseData` with at least `idx + 1` arguments.
pub(super) unsafe fn arg(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> PgDatum {
  // SAFETY: Argument slots follow the fixed header inside the same call frame.
  unsafe {
    let word_ptr = fcinfo
      .cast::<u64>()
      .add(size_of::<FunctionCallInfoBaseData>() / size_of::<u64>());
    let slot = word_ptr.cast::<NullableDatum>();
    (*slot.add(idx)).value
  }
}

/// Reads one positional `i16` argument.
///
/// # Safety
/// Same contract as [`arg`].
pub(super) unsafe fn arg_i16(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i16 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 as i16 }
}

/// Reads one positional `i32` argument.
///
/// # Safety
/// Same contract as [`arg`].
pub(super) unsafe fn arg_i32(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i32 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 as i32 }
}

/// Reads one positional `i64` argument.
///
/// # Safety
/// Same contract as [`arg`].
pub(super) unsafe fn arg_i64(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i64 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 }
}

/// Reads one positional `bool` argument.
///
/// # Safety
/// Same contract as [`arg`].
pub(super) unsafe fn arg_bool(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> bool {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) != 0 }
}

/// Reads one positional pass-by-reference argument.
///
/// # Safety
/// Same contract as [`arg`]; the caller must know the pointee layout.
pub(super) unsafe fn arg_ptr(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> *const c_void {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as *const c_void }
}

/// Wraps an `i32` comparison result as a PostgreSQL `Datum`.
pub(super) const fn ret_i32(value: i32) -> PgDatum {
  value as i64 as PgDatum
}

/// Wraps an `i64` result as a PostgreSQL `Datum`.
pub(super) const fn ret_i64(value: i64) -> PgDatum {
  value as PgDatum
}

/// Normalizes an [`Ordering`] into PostgreSQL `-1`/`0`/`1`.
pub(super) const fn order_i32(order: Ordering) -> i32 {
  match order {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// IEEE-754 total order used by `btfloat*cmp` (`NaN` sorts last and equals itself).
pub(super) fn float8_cmp(a: f64, b: f64) -> i32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else if a == b {
    0
  } else if a.is_nan() {
    if b.is_nan() { 0 } else { 1 }
  } else {
    -1
  }
}

/// Detoasts a varlena argument and returns its payload bytes.
///
/// # Safety
/// `ptr` must point to a valid PostgreSQL `varlena`.
unsafe fn varlena_payload<'a>(ptr: *const c_void) -> &'a [u8] {
  // SAFETY: `varlena_to_bytes` validates short/long headers and reads the payload.
  unsafe { varlena_to_bytes(ptr) }
}

/// Compares two `text` / `bytea` / `bpchar` values byte-wise.
///
/// # Safety
/// Both pointers must be valid varlena arguments.
pub(super) unsafe fn varlena_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  order_i32(left.cmp(right))
}

/// Compares two `bpchar` values after trimming trailing spaces (`bcTruelen`).
///
/// # Safety
/// Both pointers must be valid varlena arguments.
pub(super) unsafe fn bpchar_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  let trim = |bytes: &[u8]| -> usize {
    let mut end = bytes.len();
    while end > 0 && bytes[end - 1] == b' ' {
      end -= 1;
    }
    end
  };
  order_i32(left[..trim(left)].cmp(&right[..trim(right)]))
}

/// Compares two `NameData` values as NUL-terminated C strings.
///
/// # Safety
/// Both pointers must be null or valid `NameData` buffers.
pub(super) unsafe fn name_cmp(a: *const c_void, b: *const c_void) -> i32 {
  if a.is_null() || b.is_null() {
    return 0;
  }
  // SAFETY: `NameData` is a 64-byte NUL-terminated buffer.
  let (left, right) = unsafe { (CStr::from_ptr(a.cast()), CStr::from_ptr(b.cast())) };
  order_i32(left.cmp(right))
}

/// Compares one `NameData` against a `text` varlena.
///
/// # Safety
/// `name` must be null or a NUL-terminated `NameData`; `text` must be a varlena.
pub(super) unsafe fn name_text_cmp(
  name: *const c_void,
  text: *const c_void,
  name_on_left: bool,
) -> i32 {
  if name.is_null() {
    return 0;
  }
  // SAFETY: `name` is a NUL-terminated `NameData`; `text` is a varlena.
  let name_bytes = unsafe { CStr::from_ptr(name.cast()) }.to_bytes();
  // SAFETY: `text` is a valid varlena argument.
  let text_bytes = unsafe { varlena_payload(text) };
  if name_on_left {
    order_i32(name_bytes.cmp(text_bytes))
  } else {
    order_i32(text_bytes.cmp(name_bytes))
  }
}

/// Mirrors `Interval` (`TimeOffset time; int32 day; int32 month;`).
#[repr(C)]
pub(super) struct SqlInterval {
  pub(super) time: i64,
  pub(super) day: i32,
  pub(super) month: i32,
}

/// Mirrors `TimeTzADT` (`TimeADT time; int32 zone;`).
#[repr(C)]
pub(super) struct PgTimeTz {
  pub(super) time: i64,
  pub(super) zone: i32,
}

/// Compares two fixed-size byte structs (`macaddr`, `uuid`, ...).
///
/// # Safety
/// Caller guarantees both pointers address `len` readable bytes.
pub(super) unsafe fn byte_struct_cmp(a: *const c_void, b: *const c_void, len: usize) -> i32 {
  if a.is_null() || b.is_null() {
    return 0;
  }
  // SAFETY: Caller guarantees both pointers address `len` readable bytes.
  let left = unsafe { from_raw_parts(a.cast::<u8>(), len) };
  // SAFETY: Same as above for the right operand.
  let right = unsafe { from_raw_parts(b.cast::<u8>(), len) };
  order_i32(left.cmp(right))
}

/// Reads a native-endian `u16` from a numeric header stream.
fn read_u16_ne(bytes: &[u8], offset: usize) -> u16 {
  let mut raw = [0u8; 2];
  if let Some(slice) = bytes.get(offset..offset + 2) {
    raw.copy_from_slice(slice);
  }
  u16::from_ne_bytes(raw)
}

/// Reads a native-endian `i16` from a numeric header stream.
fn read_i16_ne(bytes: &[u8], offset: usize) -> i16 {
  read_u16_ne(bytes, offset) as i16
}

/// Decoded PostgreSQL 19 on-disk `numeric` header (`numeric.c`).
struct NumericView<'a> {
  /// Sort rank: NInf, negative, zero, positive, PInf, NaN.
  rank: i32,
  /// True for a negative finite value.
  negative: bool,
  /// First significant NBASE digit weight.
  weight: i16,
  /// Digits are 16-bit values stored native-endian after `hdr_len`.
  digits: &'a [u8],
  /// Number of significant digits.
  ndigit_cnt: usize,
}

impl<'a> NumericView<'a> {
  fn parse(payload: &'a [u8]) -> Result<Self, &'static str> {
    if payload.len() < 2 {
      return Err("corrupt numeric datum: truncated header");
    }
    let hdr = read_u16_ne(payload, 0);
    match hdr & NUMERIC_SIGN_MASK {
      NUMERIC_SPECIAL => {
        let rank = match hdr & NUMERIC_EXT_SIGN_MASK {
          NUMERIC_NINF => 0,
          NUMERIC_PINF => 4,
          _ => 5,
        };
        Ok(Self {
          rank,
          negative: false,
          weight: 0,
          digits: &[],
          ndigit_cnt: 0,
        })
      }
      NUMERIC_SHORT => {
        if !(payload.len() - 2).is_multiple_of(2) {
          return Err("corrupt short numeric datum: odd digit byte count");
        }
        let negative = (hdr & NUMERIC_SHORT_SIGN_MASK) != 0;
        let weight_mag = (hdr & NUMERIC_SHORT_WEIGHT_MASK) as i16;
        let weight = if (hdr & NUMERIC_SHORT_WEIGHT_SIGN_MASK) != 0 {
          weight_mag - 64
        } else {
          weight_mag
        };
        let ndigit_cnt = (payload.len() - 2) / 2;
        Ok(Self {
          rank: if ndigit_cnt == 0 {
            2
          } else if negative {
            1
          } else {
            3
          },
          negative,
          weight,
          digits: &payload[2..],
          ndigit_cnt,
        })
      }
      _ => {
        if payload.len() < 4 || !(payload.len() - 4).is_multiple_of(2) {
          return Err("corrupt long numeric datum: truncated header or odd digit byte count");
        }
        let negative = (hdr & NUMERIC_NEG) != 0;
        let weight = read_i16_ne(payload, 2);
        let ndigit_cnt = (payload.len() - 4) / 2;
        Ok(Self {
          rank: if ndigit_cnt == 0 {
            2
          } else if negative {
            1
          } else {
            3
          },
          negative,
          weight,
          digits: &payload[4..],
          ndigit_cnt,
        })
      }
    }
  }

  fn digit(&self, index: usize) -> i16 {
    if index >= self.ndigit_cnt {
      return 0;
    }
    read_i16_ne(self.digits, index * 2)
  }
}

/// Compares two non-zero finite magnitudes of the same sign.
fn numeric_magnitude_cmp(left: &NumericView<'_>, right: &NumericView<'_>) -> i32 {
  match left.weight.cmp(&right.weight) {
    Ordering::Less => return -1,
    Ordering::Greater => return 1,
    Ordering::Equal => {}
  }
  let max_digits = left.ndigit_cnt.max(right.ndigit_cnt);
  for idx in 0..max_digits {
    match left.digit(idx).cmp(&right.digit(idx)) {
      Ordering::Less => return -1,
      Ordering::Greater => return 1,
      Ordering::Equal => {}
    }
  }
  0
}

/// Compares two PostgreSQL `numeric` values (`numeric_cmp`).
///
/// # Safety
/// Both pointers must be valid `numeric` varlena arguments.
pub(super) unsafe fn numeric_value_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid `numeric` varlena arguments.
  let (left_raw, right_raw) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  let left = match NumericView::parse(left_raw) {
    Ok(view) => view,
    Err(msg) => raise_now(SQLSTATE_DATA_EXCEPTION, msg),
  };
  let right = match NumericView::parse(right_raw) {
    Ok(view) => view,
    Err(msg) => raise_now(SQLSTATE_DATA_EXCEPTION, msg),
  };
  if left.rank != right.rank {
    return left.rank.cmp(&right.rank) as i32;
  }
  // Special values and exact zero compare equal within their rank.
  if left.rank == 0 || left.rank == 2 || left.rank == 4 || left.rank == 5 {
    return 0;
  }
  let magnitude = numeric_magnitude_cmp(&left, &right);
  if left.negative { -magnitude } else { magnitude }
}

/// Compares two `bit` / `varbit` values.
///
/// # Safety
/// Both pointers must be valid `varbit` varlena arguments.
pub(super) unsafe fn varbit_cmp(a: *const c_void, b: *const c_void) -> i32 {
  if a.is_null() || b.is_null() {
    raise_now(SQLSTATE_DATA_EXCEPTION, "null varbit argument");
  }
  // SAFETY: Both pointers are valid `varbit` varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  if left.len() < 4 || right.len() < 4 {
    raise_now(SQLSTATE_DATA_EXCEPTION, "truncated varbit varlena header");
  }
  let left_bits = u32::from_ne_bytes([left[0], left[1], left[2], left[3]]) as usize;
  let right_bits = u32::from_ne_bytes([right[0], right[1], right[2], right[3]]) as usize;
  let Some(left_need) = 4usize.checked_add(left_bits.div_ceil(8)) else {
    raise_now(SQLSTATE_DATA_EXCEPTION, "varbit length overflow");
  };
  let Some(right_need) = 4usize.checked_add(right_bits.div_ceil(8)) else {
    raise_now(SQLSTATE_DATA_EXCEPTION, "varbit length overflow");
  };
  if left.len() < left_need || right.len() < right_need {
    raise_now(SQLSTATE_DATA_EXCEPTION, "truncated varbit varlena payload");
  }
  for bit in 0..left_bits.min(right_bits) {
    let byte = 4 + bit / 8;
    let mask = 0x80u8 >> (bit % 8);
    let l = left[byte] & mask;
    let r = right[byte] & mask;
    if l != r {
      return if l == 0 { -1 } else { 1 };
    }
  }
  order_i32(left_bits.cmp(&right_bits))
}

/// Builds a `bit` / `varbit` varlena from a `'0'`/`'1'` literal.
///
/// # Safety
/// `text` must be null or a NUL-terminated C string.
pub(super) unsafe fn varbit_from_cstring(text: *const c_char) -> PgDatum {
  if text.is_null() {
    return 0;
  }
  // SAFETY: `text` is a NUL-terminated C string supplied by the caller.
  let raw = unsafe { CStr::from_ptr(text) }.to_bytes();
  let bit_li: Vec<u8> = raw
    .iter()
    .copied()
    .filter(|byte| *byte == b'0' || *byte == b'1')
    .collect();
  let byte_len = bit_li.len().div_ceil(8);
  let mut payload_li = Vec::with_capacity(4 + byte_len);
  payload_li.extend_from_slice(&(bit_li.len() as u32).to_ne_bytes());
  payload_li.resize(4 + byte_len, 0);
  for (idx, bit) in bit_li.iter().enumerate() {
    if *bit == b'1' {
      payload_li[4 + idx / 8] |= 0x80 >> (idx % 8);
    }
  }
  let result = try_bytes_to_varlena(&payload_li);
  drop(bit_li);
  drop(payload_li);
  match result {
    Ok(ptr) => ptr as PgDatum,
    Err(err) => err.raise(),
  }
}

fn parse_inet_payload(text: &str) -> Result<[u8; 18], String> {
  let (addr_part, bits_part) = match text.split_once('/') {
    Some((addr, bits)) => (addr, Some(bits)),
    None => (text, None),
  };
  let addr = addr_part
    .parse::<IpAddr>()
    .map_err(|_| format!("invalid input syntax for type inet: {text:?}"))?;
  // PostgreSQL's `inet` payload is family, prefix bits, then 16 address bytes.
  let mut payload = [0u8; 18];
  let (family, max_bits) = match addr {
    IpAddr::V4(v4) => {
      payload[2..6].copy_from_slice(&v4.octets());
      (PGSQL_AF_INET, 32u8)
    }
    IpAddr::V6(v6) => {
      payload[2..18].copy_from_slice(&v6.octets());
      (PGSQL_AF_INET6, 128u8)
    }
  };
  let bits = match bits_part {
    Some(raw_bits) => {
      if raw_bits.is_empty() || !raw_bits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid input syntax for type inet: {text:?}"));
      }
      raw_bits
        .parse::<u8>()
        .ok()
        .filter(|bits| *bits <= max_bits)
        .ok_or_else(|| format!("invalid input syntax for type inet: {text:?}"))?
    }
    None => max_bits,
  };
  payload[0] = family;
  payload[1] = bits;
  Ok(payload)
}

/// Parses an `inet` literal (address plus optional `/prefix`).
///
/// # Safety
/// `text` must be null or a NUL-terminated C string.
pub(super) unsafe fn inet_from_cstring(text: *const c_char) -> PgDatum {
  if text.is_null() {
    raise_now(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "null input syntax for type inet",
    );
  }
  // Drop any owned diagnostic string only after leaving the inner block via `raise_pg_error_owned`.
  let parsed = {
    // SAFETY: `text` is a NUL-terminated C string supplied by the caller.
    let raw = unsafe { CStr::from_ptr(text) }.to_bytes();
    match from_utf8(raw) {
      Ok(text_str) => parse_inet_payload(text_str.trim()),
      Err(_) => Err(String::from("invalid UTF-8 input syntax for type inet")),
    }
  };
  let payload = match parsed {
    Ok(payload) => payload,
    Err(msg) => {
      // SAFETY: Runs inside the active trampoline frame with no live `Drop` locals.
      unsafe { raise_pg_error_owned(SQLSTATE_INVALID_TEXT_REPRESENTATION, msg) };
    }
  };
  match try_bytes_to_varlena(&payload) {
    Ok(ptr) => ptr as PgDatum,
    Err(err) => err.raise(),
  }
}

/// Compares the first `bits` bits of two equal-length network addresses (`bitncmp`).
fn bitncmp(left: &[u8], right: &[u8], bits: usize) -> i32 {
  for bit in 0..bits {
    let byte = bit >> 3;
    let mask = 0x80u8 >> (bit & 7);
    let l = left[byte] & mask;
    let r = right[byte] & mask;
    if l != r {
      return if l < r { -1 } else { 1 };
    }
  }
  0
}

fn decode_inet_payload(raw: &[u8]) -> Option<(u8, usize, usize, &[u8])> {
  if raw.len() < 2 {
    return None;
  }
  let family = raw[0];
  let (addr_len, max_bits) = match family {
    PGSQL_AF_INET => (4usize, 32usize),
    PGSQL_AF_INET6 => (16usize, 128usize),
    _ => return None,
  };
  if raw.len() < 2 + addr_len {
    return None;
  }
  let bits = usize::from(raw[1]);
  if bits > max_bits {
    return None;
  }
  Some((family, bits, max_bits, &raw[2..2 + addr_len]))
}

/// Compares two `inet` values following `network_cmp_internal` ordering.
///
/// # Safety
/// Both pointers must be valid `inet` varlena arguments.
pub(super) unsafe fn inet_cmp(a: *const c_void, b: *const c_void) -> i32 {
  if a.is_null() || b.is_null() {
    raise_now(SQLSTATE_DATA_EXCEPTION, "null inet argument");
  }
  // SAFETY: Both pointers are valid `inet` varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  let (
    Some((left_fam, left_bits, max_bits, left_addr)),
    Some((right_fam, right_bits, _, right_addr)),
  ) = (decode_inet_payload(left), decode_inet_payload(right))
  else {
    raise_now(SQLSTATE_DATA_EXCEPTION, "corrupt inet varlena payload");
  };
  if left_fam != right_fam {
    return order_i32(left_fam.cmp(&right_fam));
  }
  let order = bitncmp(left_addr, right_addr, left_bits.min(right_bits));
  if order != 0 {
    return order;
  }
  let order = left_bits as i32 - right_bits as i32;
  if order != 0 {
    return order;
  }
  bitncmp(left_addr, right_addr, max_bits)
}
