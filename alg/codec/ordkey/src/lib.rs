//! Mathematically bijective, prefix-free, order-preserving tuple key codec.
//!
//! Guarantees three algebraic invariants across all encoded tuples:
//! 1. Injectivity: distinct logical values map to distinct byte slices.
//! 2. Prefix-freeness: no encoded field is a prefix of another, so tuple
//!    concatenation decodes uniquely without ambiguity or heuristic framing.
//! 3. Order isomorphism: `a < b` if and only if `encode(a) < encode(b)` under
//!    unsigned lexicographical byte order (with `*_desc` reversing order).

#![no_std]

extern crate alloc;

mod bytes;
mod cursor;
mod decimal;
mod error;
mod grouped;
mod prefix;
mod prim;
mod simd;
mod sink;

pub use bytes::{
  BytesFrame, decode_bytes, decode_bytes_cow, decode_bytes_desc, decode_bytes_desc_into,
  decode_bytes_into, encode_bytes, encode_bytes_desc, encode_bytes_desc_prefix,
  encode_bytes_prefix, encode_bytes_term, encoded_bytes_len, encoded_bytes_prefix_len,
  scan_bytes_len,
};
pub use cursor::KeyCursor;
pub use decimal::{
  NUMERIC_KEY_INFINITY, NUMERIC_KEY_NAN, NUMERIC_KEY_NEG_INFINITY, NUMERIC_KEY_NEGATIVE,
  NUMERIC_KEY_POSITIVE, NUMERIC_KEY_ZERO, emit_base100_pairs, encode_decimal_ascii_base100,
  encode_decimal_i128_base100,
};
pub use error::Error;
pub use grouped::{
  GroupedBytesEncoder, decode_bytes_grouped, decode_bytes_grouped_desc,
  decode_bytes_grouped_desc_into, decode_bytes_grouped_into, encode_bytes_grouped,
  encode_bytes_grouped_desc, encoded_bytes_grouped_len, scan_bytes_grouped_len,
};
pub use prefix::{bytes_prefix_bounds, next_key, prefix_end, prefix_end_in_place, prefix_end_into};
pub use prim::{
  decode_f32_arr, decode_f32_desc_arr, decode_f64_arr, decode_f64_desc_arr, decode_i8_arr,
  decode_i8_desc_arr, decode_i16_arr, decode_i16_desc_arr, decode_i32_arr, decode_i32_desc_arr,
  decode_i64_arr, decode_i64_desc_arr, decode_i128_arr, decode_i128_desc_arr, decode_u8_arr,
  decode_u8_desc_arr, decode_u16_arr, decode_u16_desc_arr, decode_u32_arr, decode_u32_desc_arr,
  decode_u64_arr, decode_u64_desc_arr, decode_u128_arr, decode_u128_desc_arr, encode_f32_arr,
  encode_f32_desc_arr, encode_f64_arr, encode_f64_desc_arr, encode_i8_arr, encode_i8_desc_arr,
  encode_i16_arr, encode_i16_desc_arr, encode_i32_arr, encode_i32_desc_arr, encode_i64_arr,
  encode_i64_desc_arr, encode_i128_arr, encode_i128_desc_arr, encode_u8_arr, encode_u8_desc_arr,
  encode_u16_arr, encode_u16_desc_arr, encode_u32_arr, encode_u32_desc_arr, encode_u64_arr,
  encode_u64_desc_arr, encode_u128_arr, encode_u128_desc_arr,
};
pub use simd::{
  first_byte, first_byte_scalar, first_zero, invert_copy, invert_copy_scalar, last_non_byte,
  last_non_byte_scalar,
};
pub use sink::{KeyEncoder, KeySink};
