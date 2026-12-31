// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I128, U8, U16, U32, U64, U128};

define_int_type!(
  mode = value,
  sign = signed,
  ty = I8,
  core = anydb_int::Int8,
  raw = i8,
  sql = "i8",
  sum_ty = I128,
  sum_raw = i128,
  num_as = i16,
  type_sql = "\nCREATE TYPE i8;\nCREATE FUNCTION i8_in(cstring) RETURNS i8 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_in_wrapper';\nCREATE FUNCTION i8_out(i8) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_out_wrapper';\nCREATE FUNCTION i8_recv(internal) RETURNS i8 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_recv_wrapper';\nCREATE FUNCTION i8_send(i8) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_send_wrapper';\nCREATE TYPE i8 (\n  INPUT = i8_in,\n  OUTPUT = i8_out,\n  RECEIVE = i8_recv,\n  SEND = i8_send,\n  INTERNALLENGTH = 1,\n  PASSEDBYVALUE,\n  ALIGNMENT = char,\n  CATEGORY = 'N'\n);\n",
  recv = i8_recv,
  send = i8_send,
  smaller = i8_smaller,
  larger = i8_larger,
  hash = i8_hash,
  neg = i8_neg,
  not = i8_not,
  shl = i8_shl,
  shr = i8_shr,
  sum = i8_sum,
  avg = i8_avg_accum,
  to_f4 = i8_to_float4,
  to_f8 = i8_to_float8,
  to_num = i8_to_numeric,
  f4_to = float4_to_i8,
  f8_to = float8_to_i8,
);

define_int_pair!(
  same I8, i8,
  i8_i8_lt, i8_i8_le, i8_i8_eq, i8_i8_ne, i8_i8_ge, i8_i8_gt, i8_i8_cmp,
  i8_i8_pl, i8_i8_mi, i8_i8_mul, i8_i8_div, i8_i8_mod,
  i8_i8_and, i8_i8_or, i8_i8_xor
);

define_int_pair!(
  mixed_i128 I8, U8 => I128,
  i8_u8_lt, i8_u8_le, i8_u8_eq, i8_u8_ne, i8_u8_ge, i8_u8_gt, i8_u8_cmp,
  i8_u8_pl, i8_u8_mi, i8_u8_mul, i8_u8_div, i8_u8_mod,
  i8_u8_and, i8_u8_or, i8_u8_xor
);

define_int_pair!(
  mixed_i128 I8, U16 => I128,
  i8_u16_lt, i8_u16_le, i8_u16_eq, i8_u16_ne, i8_u16_ge, i8_u16_gt, i8_u16_cmp,
  i8_u16_pl, i8_u16_mi, i8_u16_mul, i8_u16_div, i8_u16_mod,
  i8_u16_and, i8_u16_or, i8_u16_xor
);

define_int_pair!(
  mixed_i128 I8, U32 => I128,
  i8_u32_lt, i8_u32_le, i8_u32_eq, i8_u32_ne, i8_u32_ge, i8_u32_gt, i8_u32_cmp,
  i8_u32_pl, i8_u32_mi, i8_u32_mul, i8_u32_div, i8_u32_mod,
  i8_u32_and, i8_u32_or, i8_u32_xor
);

define_int_pair!(
  mixed_i128 I8, U64 => I128,
  i8_u64_lt, i8_u64_le, i8_u64_eq, i8_u64_ne, i8_u64_ge, i8_u64_gt, i8_u64_cmp,
  i8_u64_pl, i8_u64_mi, i8_u64_mul, i8_u64_div, i8_u64_mod,
  i8_u64_and, i8_u64_or, i8_u64_xor
);

define_int_pair!(
  wide I8, I128 => I128, i128,
  i8_i128_lt, i8_i128_le, i8_i128_eq, i8_i128_ne, i8_i128_ge, i8_i128_gt, i8_i128_cmp,
  i8_i128_pl, i8_i128_mi, i8_i128_mul, i8_i128_div, i8_i128_mod,
  i8_i128_and, i8_i128_or, i8_i128_xor
);

define_int_pair!(
  u128_r I8, U128 => U128,
  i8_u128_lt, i8_u128_le, i8_u128_eq, i8_u128_ne, i8_u128_ge, i8_u128_gt, i8_u128_cmp,
  i8_u128_pl, i8_u128_mi, i8_u128_mul, i8_u128_div, i8_u128_mod,
  i8_u128_and, i8_u128_or, i8_u128_xor
);

define_int_pair!(
  wide I8, i16 => i16, i16,
  i8_int2_lt, i8_int2_le, i8_int2_eq, i8_int2_ne, i8_int2_ge, i8_int2_gt, i8_int2_cmp,
  i8_int2_pl, i8_int2_mi, i8_int2_mul, i8_int2_div, i8_int2_mod,
  i8_int2_and, i8_int2_or, i8_int2_xor
);

define_int_pair!(
  wide I8, i32 => i32, i32,
  i8_int4_lt, i8_int4_le, i8_int4_eq, i8_int4_ne, i8_int4_ge, i8_int4_gt, i8_int4_cmp,
  i8_int4_pl, i8_int4_mi, i8_int4_mul, i8_int4_div, i8_int4_mod,
  i8_int4_and, i8_int4_or, i8_int4_xor
);

define_int_pair!(
  wide I8, i64 => i64, i64,
  i8_int8_lt, i8_int8_le, i8_int8_eq, i8_int8_ne, i8_int8_ge, i8_int8_gt, i8_int8_cmp,
  i8_int8_pl, i8_int8_mi, i8_int8_mul, i8_int8_div, i8_int8_mod,
  i8_int8_and, i8_int8_or, i8_int8_xor
);

define_int_pair!(
  wide i16, I8 => i16, i16,
  int2_i8_lt, int2_i8_le, int2_i8_eq, int2_i8_ne, int2_i8_ge, int2_i8_gt, int2_i8_cmp,
  int2_i8_pl, int2_i8_mi, int2_i8_mul, int2_i8_div, int2_i8_mod,
  int2_i8_and, int2_i8_or, int2_i8_xor
);

define_int_pair!(
  wide i32, I8 => i32, i32,
  int4_i8_lt, int4_i8_le, int4_i8_eq, int4_i8_ne, int4_i8_ge, int4_i8_gt, int4_i8_cmp,
  int4_i8_pl, int4_i8_mi, int4_i8_mul, int4_i8_div, int4_i8_mod,
  int4_i8_and, int4_i8_or, int4_i8_xor
);

define_int_pair!(
  wide i64, I8 => i64, i64,
  int8_i8_lt, int8_i8_le, int8_i8_eq, int8_i8_ne, int8_i8_ge, int8_i8_gt, int8_i8_cmp,
  int8_i8_pl, int8_i8_mi, int8_i8_mul, int8_i8_div, int8_i8_mod,
  int8_i8_and, int8_i8_or, int8_i8_xor
);

define_int_cast!(explicit checked i8_to_u8, I8 => U8);
define_int_cast!(explicit checked i8_to_u16, I8 => U16);
define_int_cast!(explicit checked i8_to_u32, I8 => U32);
define_int_cast!(explicit checked i8_to_u64, I8 => U64);
define_int_cast!(implicit widen i8_to_i128, I8 => I128);
define_int_cast!(explicit checked i8_to_u128, I8 => U128);
define_int_cast!(implicit widen i8_to_int2, I8 => i16);
define_int_cast!(implicit widen i8_to_int4, I8 => i32);
define_int_cast!(implicit widen i8_to_int8, I8 => i64);
define_int_cast!(assignment checked int2_to_i8, i16 => I8);
define_int_cast!(assignment checked int4_to_i8, i32 => I8);
define_int_cast!(assignment checked int8_to_i8, i64 => I8);
