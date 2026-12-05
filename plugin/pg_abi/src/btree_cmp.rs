//! PostgreSQL core comparison/conversion shims referenced by `btree_gin` operator classes.
//!
//! `btree_gin` keeps static `PGFunction` tables of core comparison functions, so loading the
//! upstream module resolves these symbols eagerly even though the AnyDB host never executes
//! the GIN operator classes itself. Each shim follows the upstream semantics closely enough
//! to be safely callable: signed integer, IEEE-754 total order, byte-wise text/name, PG epoch
//! date/timestamp arithmetic, and the finite `numeric` comparison.

use core::{
  cmp::Ordering,
  ffi::{CStr, c_char, c_int, c_void},
  hint::black_box,
  mem::size_of,
  slice::from_raw_parts,
  str::from_utf8,
};
use std::net::IpAddr;

use crate::{
  abi_type::{
    CallInfoFrame, FmgrInfo, FunctionCallInfoBaseData, NullableDatum, PgDatum, PgOid, PgV1Fn,
  },
  error_shim::raise_pg_error,
  varlena::{bytes_to_varlena, varlena_to_bytes},
};

/// PostgreSQL microseconds per day (`USECS_PER_DAY`).
const USECS_PER_DAY: i64 = 86_400_000_000;
/// PostgreSQL date/timestamp epoch offset in days (`POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE`).
const INTERVAL_DAYS_PER_MONTH: i128 = 30;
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
unsafe fn arg(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> PgDatum {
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
unsafe fn arg_i16(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i16 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 as i16 }
}

/// Reads one positional `i32` argument.
///
/// # Safety
/// Same contract as [`arg`].
unsafe fn arg_i32(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i32 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 as i32 }
}

/// Reads one positional `i64` argument.
///
/// # Safety
/// Same contract as [`arg`].
unsafe fn arg_i64(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> i64 {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as i64 }
}

/// Reads one positional `bool` argument.
///
/// # Safety
/// Same contract as [`arg`].
unsafe fn arg_bool(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> bool {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) != 0 }
}

/// Reads one positional pass-by-reference argument.
///
/// # Safety
/// Same contract as [`arg`]; the caller must know the pointee layout.
unsafe fn arg_ptr(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> *const c_void {
  // SAFETY: Delegates to `arg`.
  unsafe { arg(fcinfo, idx) as *const c_void }
}

/// Wraps an `i32` comparison result as a PostgreSQL `Datum`.
const fn ret_i32(value: i32) -> PgDatum {
  value as i64 as PgDatum
}

/// Wraps an `i64` result as a PostgreSQL `Datum`.
const fn ret_i64(value: i64) -> PgDatum {
  value as PgDatum
}

/// Normalizes an [`Ordering`] into PostgreSQL `-1`/`0`/`1`.
const fn order_i32(order: Ordering) -> i32 {
  match order {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// IEEE-754 total order used by `btfloat*cmp` (`NaN` sorts last and equals itself).
fn float8_cmp(a: f64, b: f64) -> i32 {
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
unsafe fn varlena_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  order_i32(left.cmp(right))
}

/// Compares two `bpchar` values after trimming trailing spaces (`bcTruelen`).
unsafe fn bpchar_cmp(a: *const c_void, b: *const c_void) -> i32 {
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
unsafe fn name_cmp(a: *const c_void, b: *const c_void) -> i32 {
  if a.is_null() || b.is_null() {
    return 0;
  }
  // SAFETY: `NameData` is a 64-byte NUL-terminated buffer.
  let (left, right) = unsafe { (CStr::from_ptr(a.cast()), CStr::from_ptr(b.cast())) };
  order_i32(left.cmp(right))
}

/// Compares one `NameData` against a `text` varlena.
unsafe fn name_text_cmp(name: *const c_void, text: *const c_void, name_on_left: bool) -> i32 {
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
struct SqlInterval {
  time: i64,
  day: i32,
  month: i32,
}

/// Mirrors `TimeTzADT` (`TimeADT time; int32 zone;`).
#[repr(C)]
struct PgTimeTz {
  time: i64,
  zone: i32,
}

/// Mirrors `MacAddr` (six bytes) / `MacAddr8` (eight bytes).
unsafe fn byte_struct_cmp(a: *const c_void, b: *const c_void, len: usize) -> i32 {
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
  fn parse(payload: &'a [u8]) -> Self {
    let zero = Self {
      rank: 2,
      negative: false,
      weight: 0,
      digits: &[],
      ndigit_cnt: 0,
    };
    if payload.len() < 2 {
      return zero;
    }
    let hdr = read_u16_ne(payload, 0);
    match hdr & NUMERIC_SIGN_MASK {
      NUMERIC_SPECIAL => {
        let rank = match hdr & NUMERIC_EXT_SIGN_MASK {
          NUMERIC_NINF => 0,
          NUMERIC_PINF => 4,
          _ => 5,
        };
        Self { rank, ..zero }
      }
      NUMERIC_SHORT => {
        let negative = (hdr & NUMERIC_SHORT_SIGN_MASK) != 0;
        let weight_mag = (hdr & NUMERIC_SHORT_WEIGHT_MASK) as i16;
        let weight = if (hdr & NUMERIC_SHORT_WEIGHT_SIGN_MASK) != 0 {
          weight_mag - 64
        } else {
          weight_mag
        };
        let ndigit_cnt = payload.len().saturating_sub(2) / 2;
        Self {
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
        }
      }
      _ => {
        let negative = (hdr & NUMERIC_NEG) != 0;
        let weight = read_i16_ne(payload, 2);
        let ndigit_cnt = payload.len().saturating_sub(4) / 2;
        Self {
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
        }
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
unsafe fn numeric_value_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid `numeric` varlena arguments.
  let (left_raw, right_raw) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  let left = NumericView::parse(left_raw);
  let right = NumericView::parse(right_raw);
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

/// Mirrors `VarBit` (`int32 bit_len` followed by MSB-first bits).
unsafe fn varbit_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid `varbit` varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  if left.len() < 4 || right.len() < 4 {
    return 0;
  }
  let left_bits = u32::from_ne_bytes([left[0], left[1], left[2], left[3]]) as usize;
  let right_bits = u32::from_ne_bytes([right[0], right[1], right[2], right[3]]) as usize;
  for bit in 0..left_bits.min(right_bits) {
    let byte = 4 + bit / 8;
    let mask = 0x80u8 >> (bit % 8);
    let l = left.get(byte).copied().unwrap_or(0) & mask;
    let r = right.get(byte).copied().unwrap_or(0) & mask;
    if l != r {
      return if l == 0 { -1 } else { 1 };
    }
  }
  order_i32(left_bits.cmp(&right_bits))
}

/// Builds a `bit` / `varbit` varlena from a `'0'`/`'1'` literal.
unsafe fn varbit_from_cstring(text: *const c_char) -> PgDatum {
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
  bytes_to_varlena(&payload_li) as PgDatum
}

/// Parses an `inet` literal (address plus optional `/prefix`).
unsafe fn inet_from_cstring(text: *const c_char) -> PgDatum {
  if text.is_null() {
    return 0;
  }
  // SAFETY: `text` is a NUL-terminated C string supplied by the caller.
  let raw = unsafe { CStr::from_ptr(text) }.to_bytes();
  let Ok(text) = from_utf8(raw) else {
    return 0;
  };
  let (addr_part, bits_part) = match text.split_once('/') {
    Some((addr, bits)) => (addr, Some(bits)),
    None => (text, None),
  };
  let Ok(addr) = addr_part.parse::<IpAddr>() else {
    return 0;
  };
  let (family, ip_byte_li, max_bits) = match addr {
    IpAddr::V4(v4) => (PGSQL_AF_INET, v4.octets().to_vec(), 32u8),
    IpAddr::V6(v6) => (PGSQL_AF_INET6, v6.octets().to_vec(), 128u8),
  };
  let bits = bits_part
    .and_then(|bits| bits.parse::<u8>().ok())
    .filter(|bits| *bits <= max_bits)
    .unwrap_or(max_bits);
  let mut payload_li = Vec::with_capacity(18);
  payload_li.push(family);
  payload_li.push(bits);
  payload_li.resize(18, 0);
  payload_li[2..2 + ip_byte_li.len()].copy_from_slice(&ip_byte_li);
  bytes_to_varlena(&payload_li) as PgDatum
}

/// Compares the first `bits` bits of two equal-length network addresses (`bitncmp`).
fn bitncmp(left: &[u8], right: &[u8], bits: usize) -> i32 {
  for bit in 0..bits {
    let byte = bit >> 3;
    let mask = 0x80u8 >> (bit & 7);
    let l = left.get(byte).copied().unwrap_or(0) & mask;
    let r = right.get(byte).copied().unwrap_or(0) & mask;
    if l != r {
      return if l < r { -1 } else { 1 };
    }
  }
  0
}

/// Compares two `inet` values following `network_cmp_internal` ordering.
unsafe fn inet_cmp(a: *const c_void, b: *const c_void) -> i32 {
  // SAFETY: Both pointers are valid `inet` varlena arguments.
  let (left, right) = unsafe { (varlena_payload(a), varlena_payload(b)) };
  if left.len() < 2 || right.len() < 2 {
    return 0;
  }
  if left[0] != right[0] {
    return order_i32(left[0].cmp(&right[0]));
  }
  let (addr_len, max_bits) = match left[0] {
    PGSQL_AF_INET => (4usize, 32usize),
    PGSQL_AF_INET6 => (16usize, 128usize),
    _ => return 0,
  };
  if left.len() < 2 + addr_len || right.len() < 2 + addr_len {
    return 0;
  }
  let left_addr = &left[2..2 + addr_len];
  let right_addr = &right[2..2 + addr_len];
  let left_bits = usize::from(left[1]).min(max_bits);
  let right_bits = usize::from(right[1]).min(max_bits);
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

/// Generates one exported PostgreSQL V1 shim.
macro_rules! v1_shim {
  ($rust_name:ident, $c_name:literal, |$fc:ident| $body:expr) => {
    /// PostgreSQL V1 compatibility shim.
    ///
    /// # Safety
    /// `fcinfo` must point to a live PostgreSQL V1 call frame.
    #[unsafe(export_name = $c_name)]
    pub unsafe extern "C" fn $rust_name(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
      if fcinfo.is_null() {
        return 0;
      }
      let $fc = fcinfo;
      // SAFETY: Caller guarantees a valid call frame with the expected argument count.
      unsafe { $body }
    }
  };
}

v1_shim!(btint2cmp, "btint2cmp", |fc| {
  ret_i32(arg_i16(fc, 0).cmp(&arg_i16(fc, 1)) as i32)
});
v1_shim!(btint4cmp, "btint4cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(btint8cmp, "btint8cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint24cmp, "btint24cmp", |fc| {
  ret_i32((arg_i16(fc, 0) as i32).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(btint42cmp, "btint42cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&(arg_i16(fc, 1) as i32)) as i32)
});
v1_shim!(btint28cmp, "btint28cmp", |fc| {
  ret_i32((arg_i16(fc, 0) as i64).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint82cmp, "btint82cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&(arg_i16(fc, 1) as i64)) as i32)
});
v1_shim!(btint48cmp, "btint48cmp", |fc| {
  ret_i32((arg_i32(fc, 0) as i64).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint84cmp, "btint84cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&(arg_i32(fc, 1) as i64)) as i32)
});
v1_shim!(btboolcmp, "btboolcmp", |fc| {
  ret_i32(arg_bool(fc, 0).cmp(&arg_bool(fc, 1)) as i32)
});
v1_shim!(btcharcmp, "btcharcmp", |fc| {
  // `char` ("char") comparison is unsigned in PostgreSQL (`nbtcompare.c`).
  ret_i32((arg(fc, 0) as u8).cmp(&(arg(fc, 1) as u8)) as i32)
});
v1_shim!(btoidcmp, "btoidcmp", |fc| {
  ret_i32((arg(fc, 0) as u32).cmp(&(arg(fc, 1) as u32)) as i32)
});
v1_shim!(cash_cmp, "cash_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(date_cmp, "date_cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(time_cmp, "time_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamp_cmp, "timestamp_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamptz_cmp, "timestamptz_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timetz_cmp, "timetz_cmp", |fc| {
  let left = arg_ptr(fc, 0).cast::<PgTimeTz>();
  let right = arg_ptr(fc, 1).cast::<PgTimeTz>();
  if left.is_null() || right.is_null() {
    return 0;
  }
  let (left, right) = (&*left, &*right);
  // Primary sort is by true (GMT-equivalent) time, then by zone offset.
  let left_gmt = left.time.saturating_add(i64::from(left.zone) * 1_000_000);
  let right_gmt = right.time.saturating_add(i64::from(right.zone) * 1_000_000);
  let order = left_gmt.cmp(&right_gmt).then(left.zone.cmp(&right.zone));
  ret_i32(order as i32)
});
v1_shim!(interval_cmp, "interval_cmp", |fc| {
  let left = arg_ptr(fc, 0).cast::<SqlInterval>();
  let right = arg_ptr(fc, 1).cast::<SqlInterval>();
  if left.is_null() || right.is_null() {
    return 0;
  }
  let span = |value: &SqlInterval| -> i128 {
    value.time as i128
      + value.day as i128 * USECS_PER_DAY as i128
      + value.month as i128 * INTERVAL_DAYS_PER_MONTH * USECS_PER_DAY as i128
  };
  ret_i32(span(&*left).cmp(&span(&*right)) as i32)
});
v1_shim!(date_cmp_timestamp, "date_cmp_timestamp", |fc| {
  let date_usecs = (arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(date_usecs.cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(date_cmp_timestamptz, "date_cmp_timestamptz", |fc| {
  let date_usecs = (arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(date_usecs.cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamp_cmp_date, "timestamp_cmp_date", |fc| {
  let date_usecs = (arg_i32(fc, 1) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(arg_i64(fc, 0).cmp(&date_usecs) as i32)
});
v1_shim!(timestamptz_cmp_date, "timestamptz_cmp_date", |fc| {
  let date_usecs = (arg_i32(fc, 1) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(arg_i64(fc, 0).cmp(&date_usecs) as i32)
});
v1_shim!(
  timestamp_cmp_timestamptz,
  "timestamp_cmp_timestamptz",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(
  timestamp_cmp_timestamptz_internal,
  "timestamp_cmp_timestamptz_internal",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(
  timestamptz_cmp_timestamp,
  "timestamptz_cmp_timestamp",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(date2timestamp_safe, "date2timestamp_safe", |fc| {
  ret_i64((arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY))
});
v1_shim!(date2timestamptz_safe, "date2timestamptz_safe", |fc| {
  ret_i64((arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY))
});
v1_shim!(timestamp2date_safe, "timestamp2date_safe", |fc| {
  ret_i32((arg_i64(fc, 0).div_euclid(USECS_PER_DAY)) as i32)
});
v1_shim!(
  timestamp2timestamptz_safe,
  "timestamp2timestamptz_safe",
  |fc| ret_i64(arg_i64(fc, 0))
);
v1_shim!(timestamptz2date_safe, "timestamptz2date_safe", |fc| {
  ret_i32((arg_i64(fc, 0).div_euclid(USECS_PER_DAY)) as i32)
});
v1_shim!(
  timestamptz2timestamp_safe,
  "timestamptz2timestamp_safe",
  |fc| ret_i64(arg_i64(fc, 0))
);
v1_shim!(btfloat4cmp, "btfloat4cmp", |fc| {
  let left = f32::from_bits(arg(fc, 0) as u32);
  let right = f32::from_bits(arg(fc, 1) as u32);
  ret_i32(float8_cmp(f64::from(left), f64::from(right)))
});
v1_shim!(btfloat8cmp, "btfloat8cmp", |fc| {
  let left = f64::from_bits(arg(fc, 0) as u64);
  let right = f64::from_bits(arg(fc, 1) as u64);
  ret_i32(float8_cmp(left, right))
});
v1_shim!(btfloat48cmp, "btfloat48cmp", |fc| {
  let left = f64::from(f32::from_bits(arg(fc, 0) as u32));
  let right = f64::from_bits(arg(fc, 1) as u64);
  ret_i32(float8_cmp(left, right))
});
v1_shim!(btfloat84cmp, "btfloat84cmp", |fc| {
  let left = f64::from_bits(arg(fc, 0) as u64);
  let right = f64::from(f32::from_bits(arg(fc, 1) as u32));
  ret_i32(float8_cmp(left, right))
});
v1_shim!(bttextcmp, "bttextcmp", |fc| {
  ret_i32(varlena_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bpcharcmp, "bpcharcmp", |fc| {
  ret_i32(bpchar_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(byteacmp, "byteacmp", |fc| {
  ret_i32(varlena_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(btnamecmp, "btnamecmp", |fc| {
  ret_i32(name_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(btnametextcmp, "btnametextcmp", |fc| {
  ret_i32(name_text_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), true))
});
v1_shim!(bttextnamecmp, "bttextnamecmp", |fc| {
  ret_i32(name_text_cmp(arg_ptr(fc, 1), arg_ptr(fc, 0), false))
});
v1_shim!(uuid_cmp, "uuid_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 16))
});
v1_shim!(macaddr_cmp, "macaddr_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 6))
});
v1_shim!(macaddr8_cmp, "macaddr8_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 8))
});
v1_shim!(network_cmp, "network_cmp", |fc| {
  ret_i32(inet_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(enum_cmp, "enum_cmp", |fc| {
  ret_i32((arg(fc, 0) as u32).cmp(&(arg(fc, 1) as u32)) as i32)
});
v1_shim!(numeric_cmp, "numeric_cmp", |fc| {
  ret_i32(numeric_value_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bitcmp, "bitcmp", |fc| {
  ret_i32(varbit_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bit_in, "bit_in", |fc| {
  varbit_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});
v1_shim!(varbit_in, "varbit_in", |fc| {
  varbit_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});
v1_shim!(inet_in, "inet_in", |fc| {
  inet_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});

/// Exported PostgreSQL `pg_mbcliplen`: largest UTF-8-safe prefix length within `limit`.
///
/// # Safety
/// `str` must point to `len` readable bytes.
#[unsafe(export_name = "pg_mbcliplen")]
pub unsafe extern "C" fn pg_mbcliplen(str: *const c_char, len: c_int, limit: c_int) -> c_int {
  if str.is_null() || len <= 0 || limit <= 0 {
    return 0;
  }
  let Ok(len) = usize::try_from(len) else {
    return 0;
  };
  let Ok(mut clip) = usize::try_from(limit) else {
    return 0;
  };
  if clip > len {
    clip = len;
  }
  // SAFETY: `str` points to `len` readable bytes; stop at NUL and back off to a UTF-8 boundary.
  let bytes = unsafe { from_raw_parts(str.cast::<u8>(), len) };
  if let Some(nul) = bytes[..clip.min(len)].iter().position(|&byte| byte == 0) {
    return c_int::try_from(nul).unwrap_or(0);
  }
  while clip > 0 && bytes.get(clip).is_some_and(|byte| byte & 0xC0 == 0x80) {
    clip -= 1;
  }
  c_int::try_from(clip).unwrap_or(0)
}

/// Exported PostgreSQL 19 `CallerFInfoFunctionCall2`.
///
/// PG 19 declares `(PGFunction func, FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2)`;
/// the callee is invoked directly through `func`, never through the bytes of `flinfo`.
///
/// # Safety
/// `func` must be a valid V1 function taking two datums; `flinfo` must be valid or null.
#[unsafe(export_name = "CallerFInfoFunctionCall2")]
pub unsafe extern "C" fn caller_finfo_function_call_2(
  func: PgV1Fn,
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
) -> PgDatum {
  let mut local_finfo = if flinfo.is_null() {
    FmgrInfo::default()
  } else {
    // SAFETY: Caller guarantees a readable `FmgrInfo` when non-null.
    unsafe { *flinfo }
  };
  let Some(mut frame) = CallInfoFrame::new(&mut local_finfo, 2, collation) else {
    // SAFETY: Raised inside the enclosing C trampoline frame.
    unsafe { raise_pg_error("XX000", "CallerFInfoFunctionCall2 argument overflow") };
  };
  frame.base.flinfo = flinfo;
  frame.set_arg(0, arg1, false);
  frame.set_arg(1, arg2, false);
  // SAFETY: Calls `func` directly with a valid two-argument frame.
  let result = unsafe { func(frame.as_fcinfo_ptr()) };
  if frame.base.isnull {
    // SAFETY: PostgreSQL fmgr raises when a non-void function returns NULL.
    unsafe { raise_pg_error("XX000", "function returned NULL result") };
  }
  result
}

/// Anchors every exported `btree_gin` comparison symbol against `--gc-sections`.
pub fn ensure_symbol_link() {
  let addr_li = [
    btint2cmp as *const () as usize,
    btint4cmp as *const () as usize,
    btint8cmp as *const () as usize,
    btint24cmp as *const () as usize,
    btint42cmp as *const () as usize,
    btint28cmp as *const () as usize,
    btint82cmp as *const () as usize,
    btint48cmp as *const () as usize,
    btint84cmp as *const () as usize,
    btboolcmp as *const () as usize,
    btcharcmp as *const () as usize,
    btoidcmp as *const () as usize,
    cash_cmp as *const () as usize,
    date_cmp as *const () as usize,
    time_cmp as *const () as usize,
    timestamp_cmp as *const () as usize,
    timestamptz_cmp as *const () as usize,
    timetz_cmp as *const () as usize,
    interval_cmp as *const () as usize,
    date_cmp_timestamp as *const () as usize,
    date_cmp_timestamptz as *const () as usize,
    timestamp_cmp_date as *const () as usize,
    timestamptz_cmp_date as *const () as usize,
    timestamp_cmp_timestamptz as *const () as usize,
    timestamp_cmp_timestamptz_internal as *const () as usize,
    timestamptz_cmp_timestamp as *const () as usize,
    date2timestamp_safe as *const () as usize,
    date2timestamptz_safe as *const () as usize,
    timestamp2date_safe as *const () as usize,
    timestamp2timestamptz_safe as *const () as usize,
    timestamptz2date_safe as *const () as usize,
    timestamptz2timestamp_safe as *const () as usize,
    btfloat4cmp as *const () as usize,
    btfloat8cmp as *const () as usize,
    btfloat48cmp as *const () as usize,
    btfloat84cmp as *const () as usize,
    bttextcmp as *const () as usize,
    bpcharcmp as *const () as usize,
    byteacmp as *const () as usize,
    btnamecmp as *const () as usize,
    btnametextcmp as *const () as usize,
    bttextnamecmp as *const () as usize,
    uuid_cmp as *const () as usize,
    macaddr_cmp as *const () as usize,
    macaddr8_cmp as *const () as usize,
    network_cmp as *const () as usize,
    enum_cmp as *const () as usize,
    numeric_cmp as *const () as usize,
    bitcmp as *const () as usize,
    bit_in as *const () as usize,
    varbit_in as *const () as usize,
    inet_in as *const () as usize,
    pg_mbcliplen as *const () as usize,
    caller_finfo_function_call_2 as *const () as usize,
  ];
  let _ = black_box(addr_li);
}
