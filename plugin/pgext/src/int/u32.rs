// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, I128, U8, U16, U64, U128};

define_int_type!(
  mode = value,
  sign = unsigned,
  ty = U32,
  core = anydb_int::Uint32,
  raw = u32,
  sql = "u32",
  sum_ty = U128,
  sum_raw = u128,
  num_as = i64,
  type_sql = "\nCREATE TYPE u32;\nCREATE FUNCTION u32_in(cstring) RETURNS u32 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_in_wrapper';\nCREATE FUNCTION u32_out(u32) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_out_wrapper';\nCREATE FUNCTION u32_recv(internal) RETURNS u32 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_recv_wrapper';\nCREATE FUNCTION u32_send(u32) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_send_wrapper';\nCREATE TYPE u32 (\n  INPUT = u32_in,\n  OUTPUT = u32_out,\n  RECEIVE = u32_recv,\n  SEND = u32_send,\n  INTERNALLENGTH = 4,\n  PASSEDBYVALUE,\n  ALIGNMENT = int4,\n  CATEGORY = 'N'\n);\n",
  recv = u32_recv,
  send = u32_send,
  smaller = u32_smaller,
  larger = u32_larger,
  hash = u32_hash,
  neg = u32_neg,
  not = u32_not,
  shl = u32_shl,
  shr = u32_shr,
  sum = u32_sum,
  avg = u32_avg_accum,
  to_f4 = u32_to_float4,
  to_f8 = u32_to_float8,
  to_num = u32_to_numeric,
  f4_to = float4_to_u32,
  f8_to = float8_to_u32,
);

define_int_pair!(
  mixed_i128 U32, I8 => I128,
  u32_i8_lt, u32_i8_le, u32_i8_eq, u32_i8_ne, u32_i8_ge, u32_i8_gt, u32_i8_cmp,
  u32_i8_pl, u32_i8_mi, u32_i8_mul, u32_i8_div, u32_i8_mod,
  u32_i8_and, u32_i8_or, u32_i8_xor
);

define_int_pair!(
  wide U32, U8 => U32, u32,
  u32_u8_lt, u32_u8_le, u32_u8_eq, u32_u8_ne, u32_u8_ge, u32_u8_gt, u32_u8_cmp,
  u32_u8_pl, u32_u8_mi, u32_u8_mul, u32_u8_div, u32_u8_mod,
  u32_u8_and, u32_u8_or, u32_u8_xor
);

define_int_pair!(
  wide U32, U16 => U32, u32,
  u32_u16_lt, u32_u16_le, u32_u16_eq, u32_u16_ne, u32_u16_ge, u32_u16_gt, u32_u16_cmp,
  u32_u16_pl, u32_u16_mi, u32_u16_mul, u32_u16_div, u32_u16_mod,
  u32_u16_and, u32_u16_or, u32_u16_xor
);

define_int_pair!(
  same U32, u32,
  u32_u32_lt, u32_u32_le, u32_u32_eq, u32_u32_ne, u32_u32_ge, u32_u32_gt, u32_u32_cmp,
  u32_u32_pl, u32_u32_mi, u32_u32_mul, u32_u32_div, u32_u32_mod,
  u32_u32_and, u32_u32_or, u32_u32_xor
);

define_int_pair!(
  wide U32, U64 => U64, u64,
  u32_u64_lt, u32_u64_le, u32_u64_eq, u32_u64_ne, u32_u64_ge, u32_u64_gt, u32_u64_cmp,
  u32_u64_pl, u32_u64_mi, u32_u64_mul, u32_u64_div, u32_u64_mod,
  u32_u64_and, u32_u64_or, u32_u64_xor
);

define_int_pair!(
  mixed_i128 U32, I128 => I128,
  u32_i128_lt, u32_i128_le, u32_i128_eq, u32_i128_ne, u32_i128_ge, u32_i128_gt, u32_i128_cmp,
  u32_i128_pl, u32_i128_mi, u32_i128_mul, u32_i128_div, u32_i128_mod,
  u32_i128_and, u32_i128_or, u32_i128_xor
);

define_int_pair!(
  wide U32, U128 => U128, u128,
  u32_u128_lt, u32_u128_le, u32_u128_eq, u32_u128_ne, u32_u128_ge, u32_u128_gt, u32_u128_cmp,
  u32_u128_pl, u32_u128_mi, u32_u128_mul, u32_u128_div, u32_u128_mod,
  u32_u128_and, u32_u128_or, u32_u128_xor
);

define_int_pair!(
  mixed_i128 U32, i16 => I128,
  u32_int2_lt, u32_int2_le, u32_int2_eq, u32_int2_ne, u32_int2_ge, u32_int2_gt, u32_int2_cmp,
  u32_int2_pl, u32_int2_mi, u32_int2_mul, u32_int2_div, u32_int2_mod,
  u32_int2_and, u32_int2_or, u32_int2_xor
);

define_int_pair!(
  mixed_i128 U32, i32 => I128,
  u32_int4_lt, u32_int4_le, u32_int4_eq, u32_int4_ne, u32_int4_ge, u32_int4_gt, u32_int4_cmp,
  u32_int4_pl, u32_int4_mi, u32_int4_mul, u32_int4_div, u32_int4_mod,
  u32_int4_and, u32_int4_or, u32_int4_xor
);

define_int_pair!(
  mixed_i128 U32, i64 => I128,
  u32_int8_lt, u32_int8_le, u32_int8_eq, u32_int8_ne, u32_int8_ge, u32_int8_gt, u32_int8_cmp,
  u32_int8_pl, u32_int8_mi, u32_int8_mul, u32_int8_div, u32_int8_mod,
  u32_int8_and, u32_int8_or, u32_int8_xor
);

define_int_pair!(
  mixed_i128 i16, U32 => I128,
  int2_u32_lt, int2_u32_le, int2_u32_eq, int2_u32_ne, int2_u32_ge, int2_u32_gt, int2_u32_cmp,
  int2_u32_pl, int2_u32_mi, int2_u32_mul, int2_u32_div, int2_u32_mod,
  int2_u32_and, int2_u32_or, int2_u32_xor
);

define_int_pair!(
  mixed_i128 i32, U32 => I128,
  int4_u32_lt, int4_u32_le, int4_u32_eq, int4_u32_ne, int4_u32_ge, int4_u32_gt, int4_u32_cmp,
  int4_u32_pl, int4_u32_mi, int4_u32_mul, int4_u32_div, int4_u32_mod,
  int4_u32_and, int4_u32_or, int4_u32_xor
);

define_int_pair!(
  mixed_i128 i64, U32 => I128,
  int8_u32_lt, int8_u32_le, int8_u32_eq, int8_u32_ne, int8_u32_ge, int8_u32_gt, int8_u32_cmp,
  int8_u32_pl, int8_u32_mi, int8_u32_mul, int8_u32_div, int8_u32_mod,
  int8_u32_and, int8_u32_or, int8_u32_xor
);

define_int_cast!(explicit checked u32_to_i8, U32 => I8);
define_int_cast!(assignment checked u32_to_u8, U32 => U8);
define_int_cast!(assignment checked u32_to_u16, U32 => U16);
define_int_cast!(implicit widen u32_to_u64, U32 => U64);
define_int_cast!(implicit widen u32_to_i128, U32 => I128);
define_int_cast!(implicit widen u32_to_u128, U32 => U128);
define_int_cast!(explicit checked u32_to_int2, U32 => i16);
define_int_cast!(explicit checked u32_to_int4, U32 => i32);
define_int_cast!(implicit widen u32_to_int8, U32 => i64);
define_int_cast!(explicit checked int2_to_u32, i16 => U32);
define_int_cast!(explicit checked int4_to_u32, i32 => U32);
define_int_cast!(explicit checked int8_to_u32, i64 => U32);
