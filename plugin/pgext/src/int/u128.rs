// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, I128, U8, U16, U32, U64};

define_int_type!(
  mode = ref,
  sign = unsigned,
  ty = U128,
  core = anydb_int::Uint128,
  raw = u128,
  sql = "u128",
  sum_ty = U128,
  sum_raw = u128,
  num_as = u128,
  type_sql = "\nCREATE TYPE u128;\nCREATE FUNCTION u128_in(cstring) RETURNS u128 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_in_wrapper';\nCREATE FUNCTION u128_out(u128) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_out_wrapper';\nCREATE FUNCTION u128_recv(internal) RETURNS u128 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_recv_wrapper';\nCREATE FUNCTION u128_send(u128) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_send_wrapper';\nCREATE TYPE u128 (\n  INPUT = u128_in,\n  OUTPUT = u128_out,\n  RECEIVE = u128_recv,\n  SEND = u128_send,\n  INTERNALLENGTH = 16,\n  ALIGNMENT = double,\n  CATEGORY = 'N'\n);\n",
  recv = u128_recv,
  send = u128_send,
  smaller = u128_smaller,
  larger = u128_larger,
  hash = u128_hash,
  neg = u128_neg,
  not = u128_not,
  shl = u128_shl,
  shr = u128_shr,
  sum = u128_sum,
  avg = u128_avg_accum,
  to_f4 = u128_to_float4,
  to_f8 = u128_to_float8,
  to_num = u128_to_numeric,
  f4_to = float4_to_u128,
  f8_to = float8_to_u128,
);

define_int_pair!(
  u128_l U128, I8 => U128,
  u128_i8_lt, u128_i8_le, u128_i8_eq, u128_i8_ne, u128_i8_ge, u128_i8_gt, u128_i8_cmp,
  u128_i8_pl, u128_i8_mi, u128_i8_mul, u128_i8_div, u128_i8_mod,
  u128_i8_and, u128_i8_or, u128_i8_xor
);

define_int_pair!(
  wide U128, U8 => U128, u128,
  u128_u8_lt, u128_u8_le, u128_u8_eq, u128_u8_ne, u128_u8_ge, u128_u8_gt, u128_u8_cmp,
  u128_u8_pl, u128_u8_mi, u128_u8_mul, u128_u8_div, u128_u8_mod,
  u128_u8_and, u128_u8_or, u128_u8_xor
);

define_int_pair!(
  wide U128, U16 => U128, u128,
  u128_u16_lt, u128_u16_le, u128_u16_eq, u128_u16_ne, u128_u16_ge, u128_u16_gt, u128_u16_cmp,
  u128_u16_pl, u128_u16_mi, u128_u16_mul, u128_u16_div, u128_u16_mod,
  u128_u16_and, u128_u16_or, u128_u16_xor
);

define_int_pair!(
  wide U128, U32 => U128, u128,
  u128_u32_lt, u128_u32_le, u128_u32_eq, u128_u32_ne, u128_u32_ge, u128_u32_gt, u128_u32_cmp,
  u128_u32_pl, u128_u32_mi, u128_u32_mul, u128_u32_div, u128_u32_mod,
  u128_u32_and, u128_u32_or, u128_u32_xor
);

define_int_pair!(
  wide U128, U64 => U128, u128,
  u128_u64_lt, u128_u64_le, u128_u64_eq, u128_u64_ne, u128_u64_ge, u128_u64_gt, u128_u64_cmp,
  u128_u64_pl, u128_u64_mi, u128_u64_mul, u128_u64_div, u128_u64_mod,
  u128_u64_and, u128_u64_or, u128_u64_xor
);

define_int_pair!(
  u128_l U128, I128 => U128,
  u128_i128_lt, u128_i128_le, u128_i128_eq, u128_i128_ne, u128_i128_ge, u128_i128_gt, u128_i128_cmp,
  u128_i128_pl, u128_i128_mi, u128_i128_mul, u128_i128_div, u128_i128_mod,
  u128_i128_and, u128_i128_or, u128_i128_xor
);

define_int_pair!(
  same U128, u128,
  u128_u128_lt, u128_u128_le, u128_u128_eq, u128_u128_ne, u128_u128_ge, u128_u128_gt, u128_u128_cmp,
  u128_u128_pl, u128_u128_mi, u128_u128_mul, u128_u128_div, u128_u128_mod,
  u128_u128_and, u128_u128_or, u128_u128_xor
);

define_int_pair!(
  u128_l U128, i16 => U128,
  u128_int2_lt, u128_int2_le, u128_int2_eq, u128_int2_ne, u128_int2_ge, u128_int2_gt, u128_int2_cmp,
  u128_int2_pl, u128_int2_mi, u128_int2_mul, u128_int2_div, u128_int2_mod,
  u128_int2_and, u128_int2_or, u128_int2_xor
);

define_int_pair!(
  u128_l U128, i32 => U128,
  u128_int4_lt, u128_int4_le, u128_int4_eq, u128_int4_ne, u128_int4_ge, u128_int4_gt, u128_int4_cmp,
  u128_int4_pl, u128_int4_mi, u128_int4_mul, u128_int4_div, u128_int4_mod,
  u128_int4_and, u128_int4_or, u128_int4_xor
);

define_int_pair!(
  u128_l U128, i64 => U128,
  u128_int8_lt, u128_int8_le, u128_int8_eq, u128_int8_ne, u128_int8_ge, u128_int8_gt, u128_int8_cmp,
  u128_int8_pl, u128_int8_mi, u128_int8_mul, u128_int8_div, u128_int8_mod,
  u128_int8_and, u128_int8_or, u128_int8_xor
);

define_int_pair!(
  u128_r i16, U128 => U128,
  int2_u128_lt, int2_u128_le, int2_u128_eq, int2_u128_ne, int2_u128_ge, int2_u128_gt, int2_u128_cmp,
  int2_u128_pl, int2_u128_mi, int2_u128_mul, int2_u128_div, int2_u128_mod,
  int2_u128_and, int2_u128_or, int2_u128_xor
);

define_int_pair!(
  u128_r i32, U128 => U128,
  int4_u128_lt, int4_u128_le, int4_u128_eq, int4_u128_ne, int4_u128_ge, int4_u128_gt, int4_u128_cmp,
  int4_u128_pl, int4_u128_mi, int4_u128_mul, int4_u128_div, int4_u128_mod,
  int4_u128_and, int4_u128_or, int4_u128_xor
);

define_int_pair!(
  u128_r i64, U128 => U128,
  int8_u128_lt, int8_u128_le, int8_u128_eq, int8_u128_ne, int8_u128_ge, int8_u128_gt, int8_u128_cmp,
  int8_u128_pl, int8_u128_mi, int8_u128_mul, int8_u128_div, int8_u128_mod,
  int8_u128_and, int8_u128_or, int8_u128_xor
);

define_int_cast!(explicit checked u128_to_i8, U128 => I8);
define_int_cast!(assignment checked u128_to_u8, U128 => U8);
define_int_cast!(assignment checked u128_to_u16, U128 => U16);
define_int_cast!(assignment checked u128_to_u32, U128 => U32);
define_int_cast!(assignment checked u128_to_u64, U128 => U64);
define_int_cast!(explicit checked u128_to_i128, U128 => I128);
define_int_cast!(explicit checked u128_to_int2, U128 => i16);
define_int_cast!(explicit checked u128_to_int4, U128 => i32);
define_int_cast!(explicit checked u128_to_int8, U128 => i64);
define_int_cast!(explicit checked int2_to_u128, i16 => U128);
define_int_cast!(explicit checked int4_to_u128, i32 => U128);
define_int_cast!(explicit checked int8_to_u128, i64 => U128);
