// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, I128, U16, U32, U64, U128};

define_int_type!(
  mode = value,
  sign = unsigned,
  ty = U8,
  core = anydb_int::Uint8,
  raw = u8,
  sql = "u8",
  sum_ty = U128,
  sum_raw = u128,
  num_as = i16,
  type_sql = "\nCREATE TYPE u8;\nCREATE FUNCTION u8_in(cstring) RETURNS u8 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_in_wrapper';\nCREATE FUNCTION u8_out(u8) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_out_wrapper';\nCREATE FUNCTION u8_recv(internal) RETURNS u8 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_recv_wrapper';\nCREATE FUNCTION u8_send(u8) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_send_wrapper';\nCREATE TYPE u8 (\n  INPUT = u8_in,\n  OUTPUT = u8_out,\n  RECEIVE = u8_recv,\n  SEND = u8_send,\n  INTERNALLENGTH = 1,\n  PASSEDBYVALUE,\n  ALIGNMENT = char,\n  CATEGORY = 'N'\n);\n",
  recv = u8_recv,
  send = u8_send,
  smaller = u8_smaller,
  larger = u8_larger,
  hash = u8_hash,
  neg = u8_neg,
  not = u8_not,
  shl = u8_shl,
  shr = u8_shr,
  sum = u8_sum,
  avg = u8_avg_accum,
  to_f4 = u8_to_float4,
  to_f8 = u8_to_float8,
  to_num = u8_to_numeric,
  f4_to = float4_to_u8,
  f8_to = float8_to_u8,
);

define_int_pair!(
  mixed_i128 U8, I8 => I128,
  u8_i8_lt, u8_i8_le, u8_i8_eq, u8_i8_ne, u8_i8_ge, u8_i8_gt, u8_i8_cmp,
  u8_i8_pl, u8_i8_mi, u8_i8_mul, u8_i8_div, u8_i8_mod,
  u8_i8_and, u8_i8_or, u8_i8_xor
);

define_int_pair!(
  same U8, u8,
  u8_u8_lt, u8_u8_le, u8_u8_eq, u8_u8_ne, u8_u8_ge, u8_u8_gt, u8_u8_cmp,
  u8_u8_pl, u8_u8_mi, u8_u8_mul, u8_u8_div, u8_u8_mod,
  u8_u8_and, u8_u8_or, u8_u8_xor
);

define_int_pair!(
  wide U8, U16 => U16, u16,
  u8_u16_lt, u8_u16_le, u8_u16_eq, u8_u16_ne, u8_u16_ge, u8_u16_gt, u8_u16_cmp,
  u8_u16_pl, u8_u16_mi, u8_u16_mul, u8_u16_div, u8_u16_mod,
  u8_u16_and, u8_u16_or, u8_u16_xor
);

define_int_pair!(
  wide U8, U32 => U32, u32,
  u8_u32_lt, u8_u32_le, u8_u32_eq, u8_u32_ne, u8_u32_ge, u8_u32_gt, u8_u32_cmp,
  u8_u32_pl, u8_u32_mi, u8_u32_mul, u8_u32_div, u8_u32_mod,
  u8_u32_and, u8_u32_or, u8_u32_xor
);

define_int_pair!(
  wide U8, U64 => U64, u64,
  u8_u64_lt, u8_u64_le, u8_u64_eq, u8_u64_ne, u8_u64_ge, u8_u64_gt, u8_u64_cmp,
  u8_u64_pl, u8_u64_mi, u8_u64_mul, u8_u64_div, u8_u64_mod,
  u8_u64_and, u8_u64_or, u8_u64_xor
);

define_int_pair!(
  mixed_i128 U8, I128 => I128,
  u8_i128_lt, u8_i128_le, u8_i128_eq, u8_i128_ne, u8_i128_ge, u8_i128_gt, u8_i128_cmp,
  u8_i128_pl, u8_i128_mi, u8_i128_mul, u8_i128_div, u8_i128_mod,
  u8_i128_and, u8_i128_or, u8_i128_xor
);

define_int_pair!(
  wide U8, U128 => U128, u128,
  u8_u128_lt, u8_u128_le, u8_u128_eq, u8_u128_ne, u8_u128_ge, u8_u128_gt, u8_u128_cmp,
  u8_u128_pl, u8_u128_mi, u8_u128_mul, u8_u128_div, u8_u128_mod,
  u8_u128_and, u8_u128_or, u8_u128_xor
);

define_int_pair!(
  mixed_i128 U8, i16 => I128,
  u8_int2_lt, u8_int2_le, u8_int2_eq, u8_int2_ne, u8_int2_ge, u8_int2_gt, u8_int2_cmp,
  u8_int2_pl, u8_int2_mi, u8_int2_mul, u8_int2_div, u8_int2_mod,
  u8_int2_and, u8_int2_or, u8_int2_xor
);

define_int_pair!(
  mixed_i128 U8, i32 => I128,
  u8_int4_lt, u8_int4_le, u8_int4_eq, u8_int4_ne, u8_int4_ge, u8_int4_gt, u8_int4_cmp,
  u8_int4_pl, u8_int4_mi, u8_int4_mul, u8_int4_div, u8_int4_mod,
  u8_int4_and, u8_int4_or, u8_int4_xor
);

define_int_pair!(
  mixed_i128 U8, i64 => I128,
  u8_int8_lt, u8_int8_le, u8_int8_eq, u8_int8_ne, u8_int8_ge, u8_int8_gt, u8_int8_cmp,
  u8_int8_pl, u8_int8_mi, u8_int8_mul, u8_int8_div, u8_int8_mod,
  u8_int8_and, u8_int8_or, u8_int8_xor
);

define_int_pair!(
  mixed_i128 i16, U8 => I128,
  int2_u8_lt, int2_u8_le, int2_u8_eq, int2_u8_ne, int2_u8_ge, int2_u8_gt, int2_u8_cmp,
  int2_u8_pl, int2_u8_mi, int2_u8_mul, int2_u8_div, int2_u8_mod,
  int2_u8_and, int2_u8_or, int2_u8_xor
);

define_int_pair!(
  mixed_i128 i32, U8 => I128,
  int4_u8_lt, int4_u8_le, int4_u8_eq, int4_u8_ne, int4_u8_ge, int4_u8_gt, int4_u8_cmp,
  int4_u8_pl, int4_u8_mi, int4_u8_mul, int4_u8_div, int4_u8_mod,
  int4_u8_and, int4_u8_or, int4_u8_xor
);

define_int_pair!(
  mixed_i128 i64, U8 => I128,
  int8_u8_lt, int8_u8_le, int8_u8_eq, int8_u8_ne, int8_u8_ge, int8_u8_gt, int8_u8_cmp,
  int8_u8_pl, int8_u8_mi, int8_u8_mul, int8_u8_div, int8_u8_mod,
  int8_u8_and, int8_u8_or, int8_u8_xor
);

define_int_cast!(explicit checked u8_to_i8, U8 => I8);
define_int_cast!(implicit widen u8_to_u16, U8 => U16);
define_int_cast!(implicit widen u8_to_u32, U8 => U32);
define_int_cast!(implicit widen u8_to_u64, U8 => U64);
define_int_cast!(implicit widen u8_to_i128, U8 => I128);
define_int_cast!(implicit widen u8_to_u128, U8 => U128);
define_int_cast!(implicit widen u8_to_int2, U8 => i16);
define_int_cast!(implicit widen u8_to_int4, U8 => i32);
define_int_cast!(implicit widen u8_to_int8, U8 => i64);
define_int_cast!(explicit checked int2_to_u8, i16 => U8);
define_int_cast!(explicit checked int4_to_u8, i32 => U8);
define_int_cast!(explicit checked int8_to_u8, i64 => U8);
