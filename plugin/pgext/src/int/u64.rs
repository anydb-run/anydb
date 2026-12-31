// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, I128, U8, U16, U32, U128};

define_int_type!(
  mode = value,
  sign = unsigned,
  ty = U64,
  core = anydb_int::Uint64,
  raw = u64,
  sql = "u64",
  sum_ty = U128,
  sum_raw = u128,
  num_as = i128,
  type_sql = "\nCREATE TYPE u64;\nCREATE FUNCTION u64_in(cstring) RETURNS u64 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_in_wrapper';\nCREATE FUNCTION u64_out(u64) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_out_wrapper';\nCREATE FUNCTION u64_recv(internal) RETURNS u64 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_recv_wrapper';\nCREATE FUNCTION u64_send(u64) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_send_wrapper';\nCREATE TYPE u64 (\n  INPUT = u64_in,\n  OUTPUT = u64_out,\n  RECEIVE = u64_recv,\n  SEND = u64_send,\n  INTERNALLENGTH = 8,\n  PASSEDBYVALUE,\n  ALIGNMENT = double,\n  CATEGORY = 'N'\n);\n",
  recv = u64_recv,
  send = u64_send,
  smaller = u64_smaller,
  larger = u64_larger,
  hash = u64_hash,
  neg = u64_neg,
  not = u64_not,
  shl = u64_shl,
  shr = u64_shr,
  sum = u64_sum,
  avg = u64_avg_accum,
  to_f4 = u64_to_float4,
  to_f8 = u64_to_float8,
  to_num = u64_to_numeric,
  f4_to = float4_to_u64,
  f8_to = float8_to_u64,
);

define_int_pair!(
  mixed_i128 U64, I8 => I128,
  u64_i8_lt, u64_i8_le, u64_i8_eq, u64_i8_ne, u64_i8_ge, u64_i8_gt, u64_i8_cmp,
  u64_i8_pl, u64_i8_mi, u64_i8_mul, u64_i8_div, u64_i8_mod,
  u64_i8_and, u64_i8_or, u64_i8_xor
);

define_int_pair!(
  wide U64, U8 => U64, u64,
  u64_u8_lt, u64_u8_le, u64_u8_eq, u64_u8_ne, u64_u8_ge, u64_u8_gt, u64_u8_cmp,
  u64_u8_pl, u64_u8_mi, u64_u8_mul, u64_u8_div, u64_u8_mod,
  u64_u8_and, u64_u8_or, u64_u8_xor
);

define_int_pair!(
  wide U64, U16 => U64, u64,
  u64_u16_lt, u64_u16_le, u64_u16_eq, u64_u16_ne, u64_u16_ge, u64_u16_gt, u64_u16_cmp,
  u64_u16_pl, u64_u16_mi, u64_u16_mul, u64_u16_div, u64_u16_mod,
  u64_u16_and, u64_u16_or, u64_u16_xor
);

define_int_pair!(
  wide U64, U32 => U64, u64,
  u64_u32_lt, u64_u32_le, u64_u32_eq, u64_u32_ne, u64_u32_ge, u64_u32_gt, u64_u32_cmp,
  u64_u32_pl, u64_u32_mi, u64_u32_mul, u64_u32_div, u64_u32_mod,
  u64_u32_and, u64_u32_or, u64_u32_xor
);

define_int_pair!(
  same U64, u64,
  u64_u64_lt, u64_u64_le, u64_u64_eq, u64_u64_ne, u64_u64_ge, u64_u64_gt, u64_u64_cmp,
  u64_u64_pl, u64_u64_mi, u64_u64_mul, u64_u64_div, u64_u64_mod,
  u64_u64_and, u64_u64_or, u64_u64_xor
);

define_int_pair!(
  mixed_i128 U64, I128 => I128,
  u64_i128_lt, u64_i128_le, u64_i128_eq, u64_i128_ne, u64_i128_ge, u64_i128_gt, u64_i128_cmp,
  u64_i128_pl, u64_i128_mi, u64_i128_mul, u64_i128_div, u64_i128_mod,
  u64_i128_and, u64_i128_or, u64_i128_xor
);

define_int_pair!(
  wide U64, U128 => U128, u128,
  u64_u128_lt, u64_u128_le, u64_u128_eq, u64_u128_ne, u64_u128_ge, u64_u128_gt, u64_u128_cmp,
  u64_u128_pl, u64_u128_mi, u64_u128_mul, u64_u128_div, u64_u128_mod,
  u64_u128_and, u64_u128_or, u64_u128_xor
);

define_int_pair!(
  mixed_i128 U64, i16 => I128,
  u64_int2_lt, u64_int2_le, u64_int2_eq, u64_int2_ne, u64_int2_ge, u64_int2_gt, u64_int2_cmp,
  u64_int2_pl, u64_int2_mi, u64_int2_mul, u64_int2_div, u64_int2_mod,
  u64_int2_and, u64_int2_or, u64_int2_xor
);

define_int_pair!(
  mixed_i128 U64, i32 => I128,
  u64_int4_lt, u64_int4_le, u64_int4_eq, u64_int4_ne, u64_int4_ge, u64_int4_gt, u64_int4_cmp,
  u64_int4_pl, u64_int4_mi, u64_int4_mul, u64_int4_div, u64_int4_mod,
  u64_int4_and, u64_int4_or, u64_int4_xor
);

define_int_pair!(
  mixed_i128 U64, i64 => I128,
  u64_int8_lt, u64_int8_le, u64_int8_eq, u64_int8_ne, u64_int8_ge, u64_int8_gt, u64_int8_cmp,
  u64_int8_pl, u64_int8_mi, u64_int8_mul, u64_int8_div, u64_int8_mod,
  u64_int8_and, u64_int8_or, u64_int8_xor
);

define_int_pair!(
  mixed_i128 i16, U64 => I128,
  int2_u64_lt, int2_u64_le, int2_u64_eq, int2_u64_ne, int2_u64_ge, int2_u64_gt, int2_u64_cmp,
  int2_u64_pl, int2_u64_mi, int2_u64_mul, int2_u64_div, int2_u64_mod,
  int2_u64_and, int2_u64_or, int2_u64_xor
);

define_int_pair!(
  mixed_i128 i32, U64 => I128,
  int4_u64_lt, int4_u64_le, int4_u64_eq, int4_u64_ne, int4_u64_ge, int4_u64_gt, int4_u64_cmp,
  int4_u64_pl, int4_u64_mi, int4_u64_mul, int4_u64_div, int4_u64_mod,
  int4_u64_and, int4_u64_or, int4_u64_xor
);

define_int_pair!(
  mixed_i128 i64, U64 => I128,
  int8_u64_lt, int8_u64_le, int8_u64_eq, int8_u64_ne, int8_u64_ge, int8_u64_gt, int8_u64_cmp,
  int8_u64_pl, int8_u64_mi, int8_u64_mul, int8_u64_div, int8_u64_mod,
  int8_u64_and, int8_u64_or, int8_u64_xor
);

define_int_cast!(explicit checked u64_to_i8, U64 => I8);
define_int_cast!(assignment checked u64_to_u8, U64 => U8);
define_int_cast!(assignment checked u64_to_u16, U64 => U16);
define_int_cast!(assignment checked u64_to_u32, U64 => U32);
define_int_cast!(implicit widen u64_to_i128, U64 => I128);
define_int_cast!(implicit widen u64_to_u128, U64 => U128);
define_int_cast!(explicit checked u64_to_int2, U64 => i16);
define_int_cast!(explicit checked u64_to_int4, U64 => i32);
define_int_cast!(explicit checked u64_to_int8, U64 => i64);
define_int_cast!(explicit checked int2_to_u64, i16 => U64);
define_int_cast!(explicit checked int4_to_u64, i32 => U64);
define_int_cast!(explicit checked int8_to_u64, i64 => U64);
