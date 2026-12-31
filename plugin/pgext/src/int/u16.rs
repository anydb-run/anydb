// DON'T EDIT , GEN BY tool/gen.js

use pgrx::{AnyNumeric, PostgresType};

use crate::int::{I8, I128, U8, U32, U64, U128};

define_int_type!(
  mode = value,
  sign = unsigned,
  ty = U16,
  core = anydb_int::Uint16,
  raw = u16,
  sql = "u16",
  sum_ty = U128,
  sum_raw = u128,
  num_as = i32,
  type_sql = "\nCREATE TYPE u16;\nCREATE FUNCTION u16_in(cstring) RETURNS u16 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_in_wrapper';\nCREATE FUNCTION u16_out(u16) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_out_wrapper';\nCREATE FUNCTION u16_recv(internal) RETURNS u16 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_recv_wrapper';\nCREATE FUNCTION u16_send(u16) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_send_wrapper';\nCREATE TYPE u16 (\n  INPUT = u16_in,\n  OUTPUT = u16_out,\n  RECEIVE = u16_recv,\n  SEND = u16_send,\n  INTERNALLENGTH = 2,\n  PASSEDBYVALUE,\n  ALIGNMENT = int2,\n  CATEGORY = 'N'\n);\n",
  recv = u16_recv,
  send = u16_send,
  smaller = u16_smaller,
  larger = u16_larger,
  hash = u16_hash,
  neg = u16_neg,
  not = u16_not,
  shl = u16_shl,
  shr = u16_shr,
  sum = u16_sum,
  avg = u16_avg_accum,
  to_f4 = u16_to_float4,
  to_f8 = u16_to_float8,
  to_num = u16_to_numeric,
  f4_to = float4_to_u16,
  f8_to = float8_to_u16,
);

define_int_pair!(
  mixed_i128 U16, I8 => I128,
  u16_i8_lt, u16_i8_le, u16_i8_eq, u16_i8_ne, u16_i8_ge, u16_i8_gt, u16_i8_cmp,
  u16_i8_pl, u16_i8_mi, u16_i8_mul, u16_i8_div, u16_i8_mod,
  u16_i8_and, u16_i8_or, u16_i8_xor
);

define_int_pair!(
  wide U16, U8 => U16, u16,
  u16_u8_lt, u16_u8_le, u16_u8_eq, u16_u8_ne, u16_u8_ge, u16_u8_gt, u16_u8_cmp,
  u16_u8_pl, u16_u8_mi, u16_u8_mul, u16_u8_div, u16_u8_mod,
  u16_u8_and, u16_u8_or, u16_u8_xor
);

define_int_pair!(
  same U16, u16,
  u16_u16_lt, u16_u16_le, u16_u16_eq, u16_u16_ne, u16_u16_ge, u16_u16_gt, u16_u16_cmp,
  u16_u16_pl, u16_u16_mi, u16_u16_mul, u16_u16_div, u16_u16_mod,
  u16_u16_and, u16_u16_or, u16_u16_xor
);

define_int_pair!(
  wide U16, U32 => U32, u32,
  u16_u32_lt, u16_u32_le, u16_u32_eq, u16_u32_ne, u16_u32_ge, u16_u32_gt, u16_u32_cmp,
  u16_u32_pl, u16_u32_mi, u16_u32_mul, u16_u32_div, u16_u32_mod,
  u16_u32_and, u16_u32_or, u16_u32_xor
);

define_int_pair!(
  wide U16, U64 => U64, u64,
  u16_u64_lt, u16_u64_le, u16_u64_eq, u16_u64_ne, u16_u64_ge, u16_u64_gt, u16_u64_cmp,
  u16_u64_pl, u16_u64_mi, u16_u64_mul, u16_u64_div, u16_u64_mod,
  u16_u64_and, u16_u64_or, u16_u64_xor
);

define_int_pair!(
  mixed_i128 U16, I128 => I128,
  u16_i128_lt, u16_i128_le, u16_i128_eq, u16_i128_ne, u16_i128_ge, u16_i128_gt, u16_i128_cmp,
  u16_i128_pl, u16_i128_mi, u16_i128_mul, u16_i128_div, u16_i128_mod,
  u16_i128_and, u16_i128_or, u16_i128_xor
);

define_int_pair!(
  wide U16, U128 => U128, u128,
  u16_u128_lt, u16_u128_le, u16_u128_eq, u16_u128_ne, u16_u128_ge, u16_u128_gt, u16_u128_cmp,
  u16_u128_pl, u16_u128_mi, u16_u128_mul, u16_u128_div, u16_u128_mod,
  u16_u128_and, u16_u128_or, u16_u128_xor
);

define_int_pair!(
  mixed_i128 U16, i16 => I128,
  u16_int2_lt, u16_int2_le, u16_int2_eq, u16_int2_ne, u16_int2_ge, u16_int2_gt, u16_int2_cmp,
  u16_int2_pl, u16_int2_mi, u16_int2_mul, u16_int2_div, u16_int2_mod,
  u16_int2_and, u16_int2_or, u16_int2_xor
);

define_int_pair!(
  mixed_i128 U16, i32 => I128,
  u16_int4_lt, u16_int4_le, u16_int4_eq, u16_int4_ne, u16_int4_ge, u16_int4_gt, u16_int4_cmp,
  u16_int4_pl, u16_int4_mi, u16_int4_mul, u16_int4_div, u16_int4_mod,
  u16_int4_and, u16_int4_or, u16_int4_xor
);

define_int_pair!(
  mixed_i128 U16, i64 => I128,
  u16_int8_lt, u16_int8_le, u16_int8_eq, u16_int8_ne, u16_int8_ge, u16_int8_gt, u16_int8_cmp,
  u16_int8_pl, u16_int8_mi, u16_int8_mul, u16_int8_div, u16_int8_mod,
  u16_int8_and, u16_int8_or, u16_int8_xor
);

define_int_pair!(
  mixed_i128 i16, U16 => I128,
  int2_u16_lt, int2_u16_le, int2_u16_eq, int2_u16_ne, int2_u16_ge, int2_u16_gt, int2_u16_cmp,
  int2_u16_pl, int2_u16_mi, int2_u16_mul, int2_u16_div, int2_u16_mod,
  int2_u16_and, int2_u16_or, int2_u16_xor
);

define_int_pair!(
  mixed_i128 i32, U16 => I128,
  int4_u16_lt, int4_u16_le, int4_u16_eq, int4_u16_ne, int4_u16_ge, int4_u16_gt, int4_u16_cmp,
  int4_u16_pl, int4_u16_mi, int4_u16_mul, int4_u16_div, int4_u16_mod,
  int4_u16_and, int4_u16_or, int4_u16_xor
);

define_int_pair!(
  mixed_i128 i64, U16 => I128,
  int8_u16_lt, int8_u16_le, int8_u16_eq, int8_u16_ne, int8_u16_ge, int8_u16_gt, int8_u16_cmp,
  int8_u16_pl, int8_u16_mi, int8_u16_mul, int8_u16_div, int8_u16_mod,
  int8_u16_and, int8_u16_or, int8_u16_xor
);

define_int_cast!(explicit checked u16_to_i8, U16 => I8);
define_int_cast!(assignment checked u16_to_u8, U16 => U8);
define_int_cast!(implicit widen u16_to_u32, U16 => U32);
define_int_cast!(implicit widen u16_to_u64, U16 => U64);
define_int_cast!(implicit widen u16_to_i128, U16 => I128);
define_int_cast!(implicit widen u16_to_u128, U16 => U128);
define_int_cast!(explicit checked u16_to_int2, U16 => i16);
define_int_cast!(implicit widen u16_to_int4, U16 => i32);
define_int_cast!(implicit widen u16_to_int8, U16 => i64);
define_int_cast!(explicit checked int2_to_u16, i16 => U16);
define_int_cast!(explicit checked int4_to_u16, i32 => U16);
define_int_cast!(explicit checked int8_to_u16, i64 => U16);
