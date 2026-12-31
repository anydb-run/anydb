// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, U8, U16, U32, U64, U128};

define_int_type!(
  mode = ref,
  sign = signed,
  ty = I128,
  core = anydb_int::Int128,
  raw = i128,
  sql = "i128",
  sum_ty = I128,
  sum_raw = i128,
  num_as = i128,
  type_sql = "\nCREATE TYPE i128;\nCREATE FUNCTION i128_in(cstring) RETURNS i128 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_in_wrapper';\nCREATE FUNCTION i128_out(i128) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_out_wrapper';\nCREATE FUNCTION i128_recv(internal) RETURNS i128 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_recv_wrapper';\nCREATE FUNCTION i128_send(i128) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_send_wrapper';\nCREATE TYPE i128 (\n  INPUT = i128_in,\n  OUTPUT = i128_out,\n  RECEIVE = i128_recv,\n  SEND = i128_send,\n  INTERNALLENGTH = 16,\n  ALIGNMENT = double,\n  CATEGORY = 'N'\n);\n",
  recv = i128_recv,
  send = i128_send,
  smaller = i128_smaller,
  larger = i128_larger,
  hash = i128_hash,
  neg = i128_neg,
  not = i128_not,
  shl = i128_shl,
  shr = i128_shr,
  sum = i128_sum,
  avg = i128_avg_accum,
  to_f4 = i128_to_float4,
  to_f8 = i128_to_float8,
  to_num = i128_to_numeric,
  f4_to = float4_to_i128,
  f8_to = float8_to_i128,
);

define_int_pair!(
  wide I128, I8 => I128, i128,
  i128_i8_lt, i128_i8_le, i128_i8_eq, i128_i8_ne, i128_i8_ge, i128_i8_gt, i128_i8_cmp,
  i128_i8_pl, i128_i8_mi, i128_i8_mul, i128_i8_div, i128_i8_mod,
  i128_i8_and, i128_i8_or, i128_i8_xor
);

define_int_pair!(
  mixed_i128 I128, U8 => I128,
  i128_u8_lt, i128_u8_le, i128_u8_eq, i128_u8_ne, i128_u8_ge, i128_u8_gt, i128_u8_cmp,
  i128_u8_pl, i128_u8_mi, i128_u8_mul, i128_u8_div, i128_u8_mod,
  i128_u8_and, i128_u8_or, i128_u8_xor
);

define_int_pair!(
  mixed_i128 I128, U16 => I128,
  i128_u16_lt, i128_u16_le, i128_u16_eq, i128_u16_ne, i128_u16_ge, i128_u16_gt, i128_u16_cmp,
  i128_u16_pl, i128_u16_mi, i128_u16_mul, i128_u16_div, i128_u16_mod,
  i128_u16_and, i128_u16_or, i128_u16_xor
);

define_int_pair!(
  mixed_i128 I128, U32 => I128,
  i128_u32_lt, i128_u32_le, i128_u32_eq, i128_u32_ne, i128_u32_ge, i128_u32_gt, i128_u32_cmp,
  i128_u32_pl, i128_u32_mi, i128_u32_mul, i128_u32_div, i128_u32_mod,
  i128_u32_and, i128_u32_or, i128_u32_xor
);

define_int_pair!(
  mixed_i128 I128, U64 => I128,
  i128_u64_lt, i128_u64_le, i128_u64_eq, i128_u64_ne, i128_u64_ge, i128_u64_gt, i128_u64_cmp,
  i128_u64_pl, i128_u64_mi, i128_u64_mul, i128_u64_div, i128_u64_mod,
  i128_u64_and, i128_u64_or, i128_u64_xor
);

define_int_pair!(
  same I128, i128,
  i128_i128_lt, i128_i128_le, i128_i128_eq, i128_i128_ne, i128_i128_ge, i128_i128_gt, i128_i128_cmp,
  i128_i128_pl, i128_i128_mi, i128_i128_mul, i128_i128_div, i128_i128_mod,
  i128_i128_and, i128_i128_or, i128_i128_xor
);

define_int_pair!(
  u128_r I128, U128 => U128,
  i128_u128_lt, i128_u128_le, i128_u128_eq, i128_u128_ne, i128_u128_ge, i128_u128_gt, i128_u128_cmp,
  i128_u128_pl, i128_u128_mi, i128_u128_mul, i128_u128_div, i128_u128_mod,
  i128_u128_and, i128_u128_or, i128_u128_xor
);

define_int_pair!(
  wide I128, i16 => I128, i128,
  i128_int2_lt, i128_int2_le, i128_int2_eq, i128_int2_ne, i128_int2_ge, i128_int2_gt, i128_int2_cmp,
  i128_int2_pl, i128_int2_mi, i128_int2_mul, i128_int2_div, i128_int2_mod,
  i128_int2_and, i128_int2_or, i128_int2_xor
);

define_int_pair!(
  wide I128, i32 => I128, i128,
  i128_int4_lt, i128_int4_le, i128_int4_eq, i128_int4_ne, i128_int4_ge, i128_int4_gt, i128_int4_cmp,
  i128_int4_pl, i128_int4_mi, i128_int4_mul, i128_int4_div, i128_int4_mod,
  i128_int4_and, i128_int4_or, i128_int4_xor
);

define_int_pair!(
  wide I128, i64 => I128, i128,
  i128_int8_lt, i128_int8_le, i128_int8_eq, i128_int8_ne, i128_int8_ge, i128_int8_gt, i128_int8_cmp,
  i128_int8_pl, i128_int8_mi, i128_int8_mul, i128_int8_div, i128_int8_mod,
  i128_int8_and, i128_int8_or, i128_int8_xor
);

define_int_pair!(
  wide i16, I128 => I128, i128,
  int2_i128_lt, int2_i128_le, int2_i128_eq, int2_i128_ne, int2_i128_ge, int2_i128_gt, int2_i128_cmp,
  int2_i128_pl, int2_i128_mi, int2_i128_mul, int2_i128_div, int2_i128_mod,
  int2_i128_and, int2_i128_or, int2_i128_xor
);

define_int_pair!(
  wide i32, I128 => I128, i128,
  int4_i128_lt, int4_i128_le, int4_i128_eq, int4_i128_ne, int4_i128_ge, int4_i128_gt, int4_i128_cmp,
  int4_i128_pl, int4_i128_mi, int4_i128_mul, int4_i128_div, int4_i128_mod,
  int4_i128_and, int4_i128_or, int4_i128_xor
);

define_int_pair!(
  wide i64, I128 => I128, i128,
  int8_i128_lt, int8_i128_le, int8_i128_eq, int8_i128_ne, int8_i128_ge, int8_i128_gt, int8_i128_cmp,
  int8_i128_pl, int8_i128_mi, int8_i128_mul, int8_i128_div, int8_i128_mod,
  int8_i128_and, int8_i128_or, int8_i128_xor
);

define_int_cast!(assignment checked i128_to_i8, I128 => I8);
define_int_cast!(explicit checked i128_to_u8, I128 => U8);
define_int_cast!(explicit checked i128_to_u16, I128 => U16);
define_int_cast!(explicit checked i128_to_u32, I128 => U32);
define_int_cast!(explicit checked i128_to_u64, I128 => U64);
define_int_cast!(explicit checked i128_to_u128, I128 => U128);
define_int_cast!(assignment checked i128_to_int2, I128 => i16);
define_int_cast!(assignment checked i128_to_int4, I128 => i32);
define_int_cast!(assignment checked i128_to_int8, I128 => i64);
define_int_cast!(implicit widen int2_to_i128, i16 => I128);
define_int_cast!(implicit widen int4_to_i128, i32 => I128);
define_int_cast!(implicit widen int8_to_i128, i64 => I128);
