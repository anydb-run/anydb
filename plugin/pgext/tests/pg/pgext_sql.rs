// In-process PostgreSQL tests for the seven integer types and `vector`.

use std::{
  env::temp_dir,
  fs::{remove_file, write},
  process::id,
};

use anydb_int::{Int128, Uint8, Uint128};
use pgrx::prelude::*;

use crate::{common::HashFold as _, vector::MAX_DIM};

fn text_of(sql: &str) -> String {
  Spi::get_one::<String>(sql)
    .expect("query failed")
    .expect("query returned null")
}

#[pg_test]
fn text_roundtrip() {
  assert_eq!(text_of("SELECT '-128'::i8::text"), "-128");
  assert_eq!(text_of("SELECT '255'::u8::text"), "255");
  assert_eq!(text_of("SELECT '65535'::u16::text"), "65535");
  assert_eq!(text_of("SELECT '4294967295'::u32::text"), "4294967295");
  assert_eq!(
    text_of("SELECT '18446744073709551615'::u64::text"),
    "18446744073709551615"
  );
  assert_eq!(
    text_of("SELECT '-170141183460469231731687303715884105728'::i128::text"),
    "-170141183460469231731687303715884105728"
  );
  assert_eq!(
    text_of("SELECT '340282366920938463463374607431768211455'::u128::text"),
    "340282366920938463463374607431768211455"
  );
}

#[pg_test]
fn arithmetic_and_bitwise() {
  assert_eq!(
    text_of("SELECT ('18446744073709551615'::u64 + '1'::u128)::text"),
    "18446744073709551616"
  );
  assert_eq!(
    text_of("SELECT ('170141183460469231731687303715884105727'::i128 - '1'::i128)::text"),
    "170141183460469231731687303715884105726"
  );
  assert_eq!(text_of("SELECT ('300'::u16 * '2'::u16)::text"), "600");
  assert_eq!(text_of("SELECT ('7'::i8 % '3'::i8)::text"), "1");
  assert_eq!(text_of("SELECT ('255'::u8 + '1'::i8)::text"), "256");
  assert_eq!(
    text_of("SELECT ('1'::u64 << 63)::text"),
    "9223372036854775808"
  );
  assert_eq!(text_of("SELECT ('-1'::i8 & '255'::u8)::text"), "255");
  assert_eq!(text_of("SELECT ('255'::u128 & '-1'::int2)::text"), "255");
  assert_eq!(text_of("SELECT ('1'::u8 # '3'::u8)::text"), "2");
  assert_eq!(
    text_of("SELECT ('1'::u128 << 127)::text"),
    "170141183460469231731687303715884105728"
  );
  assert_eq!(text_of("SELECT (~'1'::u8)::text"), "254");
  assert_eq!(text_of("SELECT (-'5'::i8)::text"), "-5");
}

#[pg_test]
fn mixed_scalar_domain() {
  assert_eq!(text_of("SELECT ('5'::u8 + '1'::int2)::text"), "6");
  assert_eq!(text_of("SELECT ('5'::u8 + 0.5)::text"), "5.5");
  assert_eq!(text_of("SELECT ('5'::u64 + '1.5'::float8)::text"), "6.5");
  assert_eq!(
    text_of("SELECT ('340282366920938463463374607431768211455'::u128 > '1'::u128)::text"),
    "true"
  );
}

#[pg_test]
fn cast_check_range() {
  assert_eq!(text_of("SELECT '255'::u8::int4::text"), "255");
  assert_eq!(text_of("SELECT '65535'::u32::u16::text"), "65535");
  assert_eq!(text_of("SELECT '42'::u8::i128::text"), "42");
  Spi::run("CREATE TEMP TABLE cast_probe (small int4, wide u16)").expect("create table");
  Spi::run("INSERT INTO cast_probe VALUES ('255'::u8, '65535'::u32)").expect("insert");
  assert_eq!(text_of("SELECT small::text FROM cast_probe"), "255");
  assert_eq!(text_of("SELECT wide::text FROM cast_probe"), "65535");
}

#[pg_test(error = "value \"256\" is out of range for type u8")]
fn cast_narrowing_raises() {
  Spi::run("SELECT '256'::u8").expect("cast must fail");
}

#[pg_test(error = "integer out of range")]
fn signed_unsigned_cast_raises() {
  Spi::run("SELECT '200'::u8::i8").expect("cast must fail");
}

#[pg_test(error = "integer out of range")]
fn u64_add_overflow_raises() {
  Spi::run("SELECT '18446744073709551615'::u64 + '1'::u64").expect("addition must fail");
}

#[pg_test(error = "integer out of range")]
fn i128_add_overflow_raises() {
  Spi::run("SELECT '170141183460469231731687303715884105727'::i128 + '1'::i128")
    .expect("addition must fail");
}

#[pg_test(error = "integer out of range")]
fn u128_add_overflow_raises() {
  Spi::run("SELECT '340282366920938463463374607431768211455'::u128 + '1'::u128")
    .expect("addition must fail");
}

#[pg_test(error = "integer out of range")]
fn u128_mul_overflow_raises() {
  Spi::run("SELECT '340282366920938463463374607431768211455'::u128 * '2'::u128")
    .expect("multiplication must fail");
}

#[pg_test(error = "integer out of range")]
fn u128_to_i128_cast_raises() {
  Spi::run("SELECT '170141183460469231731687303715884105728'::u128::i128").expect("cast must fail");
}

#[pg_test(error = "division by zero")]
fn division_by_zero_raises() {
  Spi::run("SELECT '1'::u64 / '0'::u64").expect("division must fail");
}

#[pg_test(error = "division by zero")]
fn i128_division_by_zero_raises() {
  Spi::run("SELECT '1'::i128 / '0'::i128").expect("division must fail");
}

#[pg_test(error = "division by zero")]
fn u128_division_by_zero_raises() {
  Spi::run("SELECT '1'::u128 / '0'::u128").expect("division must fail");
}

#[pg_test(error = "invalid input syntax for type u8: \"-1\"")]
fn unsigned_negative_text_raises() {
  Spi::run("SELECT '-1'::u8").expect("parse must fail");
}

#[pg_test(error = "invalid shift count")]
fn oversized_shift_raises() {
  Spi::run("SELECT '1'::u8 << 8").expect("shift must fail");
}

#[pg_test]
fn binary_send_format() {
  assert_eq!(
    text_of("SELECT encode(u64_send('1'::u64), 'hex')"),
    "0000000000000001"
  );
  assert_eq!(
    text_of("SELECT encode(i128_send('-1'::i128), 'hex')"),
    "ffffffffffffffffffffffffffffffff"
  );
  assert_eq!(text_of("SELECT encode(u8_send('255'::u8), 'hex')"), "ff");
}

#[pg_test]
fn array_roundtrip() {
  assert_eq!(
    text_of("SELECT ARRAY['1'::u64, '18446744073709551615'::u64]::text"),
    "{1,18446744073709551615}"
  );
  assert_eq!(
    text_of("SELECT (ARRAY['1'::i128, '-2'::i128])[2]::text"),
    "-2"
  );
  assert_eq!(text_of("SELECT (ARRAY['9'::u128])[1]::text"), "9");
}

#[pg_test]
fn btree_and_hash_index() {
  Spi::run("CREATE TEMP TABLE btree_probe (k u64 PRIMARY KEY, v u8)").expect("create btree table");
  Spi::run(
    "INSERT INTO btree_probe VALUES ('2'::u64, '20'::u8), ('1'::u64, '10'::u8), ('18446744073709551615'::u64, '30'::u8)",
  )
  .expect("insert btree rows");
  assert_eq!(
    text_of("SELECT string_agg(k::text, ',' ORDER BY k) FROM btree_probe"),
    "1,2,18446744073709551615"
  );

  Spi::run("CREATE TEMP TABLE hash_probe (k u8, v int4)").expect("create hash table");
  Spi::run("CREATE INDEX hash_probe_k ON hash_probe USING hash (k)").expect("create hash index");
  Spi::run("INSERT INTO hash_probe VALUES ('7'::u8, 70), ('9'::u8, 90)").expect("insert hash rows");
  Spi::run("SET enable_seqscan = off").expect("disable seqscan");
  assert_eq!(
    text_of("SELECT v::text FROM hash_probe WHERE k = '7'::u8"),
    "70"
  );

  Spi::run("CREATE TEMP TABLE u128_probe (k u128 PRIMARY KEY)").expect("create u128 table");
  Spi::run("CREATE INDEX u128_probe_hash ON u128_probe USING hash (k)").expect("create u128 hash");
  Spi::run(
    "INSERT INTO u128_probe VALUES ('340282366920938463463374607431768211455'::u128), ('1'::u128)",
  )
  .expect("insert u128 rows");
  assert_eq!(
    text_of("SELECT k::text FROM u128_probe ORDER BY k LIMIT 1"),
    "1"
  );
  assert_eq!(
    text_of(
      "SELECT count(*)::text FROM u128_probe WHERE k = '340282366920938463463374607431768211455'::u128"
    ),
    "1"
  );
}

#[pg_test]
fn hash_fold_matches_pg_integer_hash() {
  assert_eq!(Uint8::new(0x12).hash_fold(), 0x12);
  assert_eq!(Uint128::new((1_u128 << 32) | 1).hash_fold(), 0);
  // `hashint8(-1)` is `0xFFFF_FFFF`; the sign-aware fold must agree.
  assert_eq!(Int128::new(-1).hash_fold(), 0xFFFF_FFFF);
  // `hashint8(-(1 << 40))` XORs the low word with the inverted high word.
  assert_eq!(Int128::new(-(1_i128 << 40)).hash_fold(), 0x0000_00FF);
}

#[pg_test]
fn cross_type_hash_join() {
  Spi::run("CREATE TEMP TABLE i128_probe (k i128)").expect("create i128 table");
  Spi::run("CREATE TEMP TABLE i64_probe (k int8)").expect("create i64 table");
  Spi::run(
    "INSERT INTO i128_probe VALUES ('-1'::i128), ('9223372036854775807'::i128), ('-1099511627776'::i128)",
  )
  .expect("insert i128 rows");
  Spi::run("INSERT INTO i64_probe VALUES (-1), (9223372036854775807), (-1099511627776)")
    .expect("insert i64 rows");
  Spi::run("SET enable_mergejoin = off").expect("disable merge join");
  Spi::run("SET enable_nestloop = off").expect("disable nested loop");
  assert_eq!(
    text_of("SELECT count(*)::text FROM i128_probe a JOIN i64_probe b ON a.k = b.k"),
    "3"
  );

  // The hash index path hashes the int8 probe with hashint8 and the stored
  // keys with the i128 function, so negative values only match after both
  // functions agree.
  Spi::run("CREATE INDEX i128_probe_hash ON i128_probe USING hash (k)").expect("create i128 hash");
  Spi::run("SET enable_seqscan = off").expect("disable seqscan");
  assert_eq!(
    text_of("SELECT count(*)::text FROM i128_probe WHERE k = '-1'::int8"),
    "1"
  );
  // -(1 << 40) exercises a negative value whose low word is zero, which the
  // old low-word-only hash collapsed to a different bucket than `hashint8`.
  assert_eq!(
    text_of("SELECT count(*)::text FROM i128_probe WHERE k = '-1099511627776'::int8"),
    "1"
  );
}

#[pg_test]
fn float_arithmetic_checks_domain() {
  assert_eq!(text_of("SELECT ('7'::i128 / '2.0'::float8)::text"), "3.5");
  assert_eq!(text_of("SELECT ('9'::u64 * '1.5'::float4)::text"), "13.5");
}

#[pg_test(error = "division by zero")]
fn float_division_by_zero_raises() {
  Spi::run("SELECT '1'::i128 / '0.0'::float8").expect("float division must fail");
}

#[pg_test(error = "division by zero")]
fn numeric_mod_by_zero_raises() {
  Spi::run("SELECT '1'::i128 % 0.0").expect("numeric remainder must fail");
}

#[pg_test(error = "value out of range: overflow")]
fn float_overflow_raises() {
  Spi::run("SELECT '170141183460469231731687303715884105727'::i128 * '1e300'::float8")
    .expect("float multiplication must fail");
}

#[pg_test]
fn numeric_int_operator_unambiguous() {
  assert_eq!(
    text_of("SELECT (1.5::numeric * 1000::int4)::text"),
    "1500.0"
  );
  assert_eq!(
    text_of("SELECT (1000::int4 * 1.5::numeric)::text"),
    "1500.0"
  );
  assert_eq!(
    text_of("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000 > 0)::text"),
    "true"
  );
  assert_eq!(text_of("SELECT COALESCE('1'::u8, 2)::text"), "1");
  assert_eq!(
    text_of(
      "SELECT string_agg(v::text, ',' ORDER BY v) FROM (SELECT '1'::u8 AS v UNION SELECT 2) t"
    ),
    "1,2"
  );
}

#[pg_test]
fn direct_float_and_numeric_cast() {
  assert_eq!(text_of("SELECT '42.6'::float8::u8::text"), "43");
  assert_eq!(text_of("SELECT '42.4'::float4::u8::text"), "42");
  assert_eq!(
    text_of("SELECT '18446744073709551615'::u64::numeric::text"),
    "18446744073709551615"
  );
  assert_eq!(
    text_of("SELECT '340282366920938463463374607431768211455'::u128::numeric::text"),
    "340282366920938463463374607431768211455"
  );
}

#[pg_test(error = "integer out of range")]
fn float8_to_u8_overflow_raises() {
  Spi::run("SELECT '255.6'::float8::u8").expect("float cast overflow must fail");
}

#[pg_test(error = "integer out of range")]
fn float8_nan_to_u64_raises() {
  Spi::run("SELECT 'NaN'::float8::u64").expect("NaN cast must fail");
}

#[pg_test]
fn int_binary_copy_roundtrip() {
  let path = temp_dir().join(format!("anydb_pgext_int_copy_{}.bin", id()));
  Spi::run("CREATE TEMP TABLE int_copy_src (a u64, b i128, c u128)").expect("create src");
  Spi::run(
    "INSERT INTO int_copy_src VALUES ('18446744073709551615'::u64, '-170141183460469231731687303715884105728'::i128, '340282366920938463463374607431768211455'::u128)",
  )
  .expect("insert src");
  Spi::run(&format!(
    "COPY int_copy_src TO '{}' (FORMAT binary)",
    path.display()
  ))
  .expect("copy out");
  Spi::run("CREATE TEMP TABLE int_copy_dst (a u64, b i128, c u128)").expect("create dst");
  Spi::run(&format!(
    "COPY int_copy_dst FROM '{}' (FORMAT binary)",
    path.display()
  ))
  .expect("copy in");
  remove_file(&path).expect("remove copy file");
  assert_eq!(
    text_of("SELECT a::text || '|' || b::text || '|' || c::text FROM int_copy_dst"),
    "18446744073709551615|-170141183460469231731687303715884105728|340282366920938463463374607431768211455"
  );
}

#[pg_test]
fn aggregate_fn() {
  assert_eq!(
    text_of("SELECT sum(v)::text FROM (VALUES ('1'::u64), ('2'::u64), ('3'::u64)) AS t(v)"),
    "6"
  );
  assert_eq!(
    text_of(
      "SELECT round(avg(v), 1)::text FROM (VALUES ('1'::u64), ('2'::u64), ('3'::u64)) AS t(v)"
    ),
    "2.0"
  );
  assert_eq!(
    text_of("SELECT min(v)::text FROM (VALUES ('1'::u64), ('2'::u64)) AS t(v)"),
    "1"
  );
  assert_eq!(
    text_of("SELECT max(v)::text FROM (VALUES ('1'::u64), ('2'::u64)) AS t(v)"),
    "2"
  );
  assert_eq!(
    text_of("SELECT bit_and(v)::text FROM (VALUES ('1'::u8), ('2'::u8), ('3'::u8)) AS t(v)"),
    "0"
  );
  assert_eq!(
    text_of("SELECT bit_or(v)::text FROM (VALUES ('1'::u8), ('2'::u8), ('3'::u8)) AS t(v)"),
    "3"
  );
  assert_eq!(
    text_of("SELECT bit_xor(v)::text FROM (VALUES ('1'::u8), ('2'::u8), ('3'::u8)) AS t(v)"),
    "0"
  );
  assert_eq!(
    text_of("SELECT sum(v)::text FROM (VALUES ('18446744073709551615'::u64), ('1'::u64)) AS t(v)"),
    "18446744073709551616"
  );
  assert_eq!(
    text_of(
      "SELECT round(avg(v), 1)::text FROM (VALUES ('18446744073709551615'::u64), ('1'::u64)) AS t(v)"
    ),
    "9223372036854775808.0"
  );
}

#[pg_test(error = "integer out of range")]
fn aggregate_sum_overflow_raises() {
  Spi::run(
    "SELECT sum(v) FROM (VALUES ('170141183460469231731687303715884105727'::i128), ('1'::i128)) AS t(v)",
  )
  .expect("sum must fail");
}

#[pg_test(error = "integer out of range")]
fn u128_sum_overflow_raises() {
  Spi::run(
    "SELECT sum(v) FROM (VALUES ('340282366920938463463374607431768211455'::u128), ('1'::u128)) AS t(v)",
  )
  .expect("sum must fail");
}

#[pg_test]
fn vector_text_roundtrip() {
  assert_eq!(
    text_of("SELECT '[1.0, 2.5, -3]'::vector::text"),
    "[1,2.5,-3]"
  );
  assert_eq!(text_of("SELECT ' [ 1 , 2 ] '::vector::text"), "[1,2]");
  assert_eq!(text_of("SELECT vector_dims('[1,2,3]'::vector)::text"), "3");
  // `-0.0` normalizes so text, equality and hashing agree.
  assert_eq!(text_of("SELECT '[-0.0, 0.0]'::vector::text"), "[0,0]");
}

#[pg_test(error = "vector must have at least 1 dimension")]
fn vector_rejects_empty_text() {
  Spi::run("SELECT '[]'::vector").expect("empty vector must fail");
}

#[pg_test(error = "vector cannot have more than 16000 dimensions")]
fn vector_rejects_oversized_text() {
  let mut text = String::from("[");
  for index in 0..=MAX_DIM {
    if index != 0 {
      text.push(',');
    }
    text.push('1');
  }
  text.push(']');
  Spi::run(&format!("SELECT '{text}'::vector")).expect("oversized vector must fail");
}

#[pg_test(error = "NaN not allowed in vector")]
fn vector_rejects_nan() {
  Spi::run("SELECT '[1,NaN]'::vector").expect("NaN must fail");
}

#[pg_test(error = "infinite value not allowed in vector")]
fn vector_rejects_infinity() {
  Spi::run("SELECT '[1,Infinity]'::vector").expect("infinity must fail");
}

#[pg_test(error = "invalid input syntax for type vector: \"[1,,2]\"")]
fn vector_rejects_bad_text() {
  Spi::run("SELECT '[1,,2]'::vector").expect("bad text must fail");
}

#[pg_test]
fn vector_binary_send_format() {
  // pgvector's `vector_send`: `i16_be(dim)` + `i16_be(0)` + `f32_be[]`.
  assert_eq!(
    text_of("SELECT encode(vector_send('[1,2.5,-3]'::vector), 'hex')"),
    "000300003f80000040200000c0400000"
  );
}

/// Builds a one-column binary `COPY` file and loads it into `table`.
fn copy_vector_payload(table: &str, payload: &[u8]) {
  let path = temp_dir().join(format!("anydb_pgext_{table}_{}.bin", id()));
  let mut file_byte_li = Vec::new();
  file_byte_li.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
  file_byte_li.extend_from_slice(&0_i32.to_be_bytes()); // flags
  file_byte_li.extend_from_slice(&0_i32.to_be_bytes()); // extension length
  file_byte_li.extend_from_slice(&1_i16.to_be_bytes()); // field count
  file_byte_li.extend_from_slice(&(payload.len() as i32).to_be_bytes());
  file_byte_li.extend_from_slice(payload);
  file_byte_li.extend_from_slice(&(-1_i16).to_be_bytes()); // trailer
  write(&path, &file_byte_li).expect("write binary copy file");
  Spi::run(&format!("CREATE TEMP TABLE {table} (v vector)")).expect("create table");
  Spi::run(&format!(
    "COPY {table} FROM '{}' (FORMAT binary)",
    path.display()
  ))
  .expect("copy binary vector");
  remove_file(&path).expect("remove binary copy file");
}

#[pg_test]
fn vector_binary_copy_receives_pgvector_wire() {
  // `[1,2]`: dim 2, reserved 0, then 1.0 and 2.0 as big-endian floats.
  copy_vector_payload(
    "vector_copy_probe",
    &[
      0x00, 0x02, 0x00, 0x00, 0x3f, 0x80, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00,
    ],
  );
  assert_eq!(text_of("SELECT v::text FROM vector_copy_probe"), "[1,2]");
}

#[pg_test(error = "vector must have at least 1 dimension")]
fn vector_binary_copy_rejects_empty_dim() {
  copy_vector_payload("vector_copy_empty", &[0x00, 0x00, 0x00, 0x00]);
}

#[pg_test(error = "expected unused to be 0, not 1")]
fn vector_binary_copy_rejects_reserved() {
  copy_vector_payload(
    "vector_copy_reserved",
    &[0x00, 0x01, 0x00, 0x01, 0x3f, 0x80, 0x00, 0x00],
  );
}

#[pg_test(error = "NaN not allowed in vector")]
fn vector_binary_copy_rejects_nan() {
  copy_vector_payload(
    "vector_copy_nan",
    &[0x00, 0x01, 0x00, 0x00, 0x7f, 0xc0, 0x00, 0x00],
  );
}

#[pg_test(error = "invalid message format")]
fn vector_binary_copy_rejects_trailing_byte() {
  copy_vector_payload(
    "vector_copy_trailing",
    &[0x00, 0x01, 0x00, 0x00, 0x3f, 0x80, 0x00, 0x00, 0xff],
  );
}

#[pg_test]
fn vector_distance_function() {
  assert_eq!(
    text_of("SELECT l2_distance('[1,2]'::vector, '[4,6]'::vector)::text"),
    "5"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector <-> '[4,6]'::vector)::text"),
    "5"
  );
  assert_eq!(
    text_of("SELECT l1_distance('[1,2]'::vector, '[4,6]'::vector)::text"),
    "7"
  );
  assert_eq!(
    text_of("SELECT inner_product('[1,2]'::vector, '[4,6]'::vector)::text"),
    "16"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector <#> '[4,6]'::vector)::text"),
    "-16"
  );
  assert_eq!(
    text_of("SELECT cosine_distance('[1,0]'::vector, '[0,1]'::vector)::text"),
    "1"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector <=> '[1,2]'::vector)::text"),
    "0"
  );
  // A zero vector makes the cosine undefined, matching pgvector and vec_dist.
  assert_eq!(
    text_of("SELECT cosine_distance('[0,0]'::vector, '[1,1]'::vector)::text"),
    "NaN"
  );
  // The root runs in `f64` after `f32` accumulation, matching pgvector and vec_dist.
  assert_eq!(
    text_of("SELECT l2_distance('[1,1]'::vector, '[0,0]'::vector)::text"),
    "1.4142135623730951"
  );
}

#[pg_test(error = "different vector dimensions 2 and 3")]
fn vector_dimension_mismatch_raises() {
  Spi::run("SELECT l2_distance('[1,2]'::vector, '[1,2,3]'::vector)")
    .expect("dimension mismatch must fail");
}

#[pg_test]
fn vector_comparison_and_index() {
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector = '[1,2]'::vector)::text"),
    "true"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector <> '[1,3]'::vector)::text"),
    "true"
  );
  // Elements compare first, then the dimension, like PostgreSQL arrays.
  assert_eq!(
    text_of("SELECT ('[1,3]'::vector > '[1,2,0]'::vector)::text"),
    "true"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector <= '[1,2]'::vector)::text"),
    "true"
  );
  assert_eq!(
    text_of("SELECT ('[1,2]'::vector >= '[1,2,0]'::vector)::text"),
    "false"
  );
  // `-0.0` and `0.0` are the same value for equality and hashing.
  assert_eq!(
    text_of("SELECT ('[-0.0]'::vector = '[0.0]'::vector)::text"),
    "true"
  );

  Spi::run("CREATE TEMP TABLE vector_btree_probe (k vector PRIMARY KEY)")
    .expect("create btree table");
  Spi::run("INSERT INTO vector_btree_probe VALUES ('[1,3]'::vector), ('[1,2]'::vector), ('[1,2,0]'::vector)")
    .expect("insert btree rows");
  assert_eq!(
    text_of("SELECT string_agg(k::text, ',' ORDER BY k) FROM vector_btree_probe"),
    "[1,2],[1,2,0],[1,3]"
  );

  Spi::run("CREATE TEMP TABLE vector_hash_probe (k vector, v int4)").expect("create hash table");
  Spi::run("CREATE INDEX vector_hash_probe_k ON vector_hash_probe USING hash (k)")
    .expect("create hash index");
  Spi::run(
    "INSERT INTO vector_hash_probe VALUES ('[1,2]'::vector, 12), ('[3,4]'::vector, 34), ('[-0.0]'::vector, 0)",
  )
  .expect("insert hash rows");
  Spi::run("SET enable_seqscan = off").expect("disable seqscan");
  assert_eq!(
    text_of("SELECT v::text FROM vector_hash_probe WHERE k = '[3,4]'::vector"),
    "34"
  );
  assert_eq!(
    text_of("SELECT v::text FROM vector_hash_probe WHERE k = '[0]'::vector"),
    "0"
  );
}

#[pg_test]
fn vector_array_and_text_cast() {
  assert_eq!(
    text_of("SELECT (ARRAY[1.0, 2.5]::real[]::vector)::text"),
    "[1,2.5]"
  );
  assert_eq!(
    text_of("SELECT ('[1,2.5]'::vector::real[])[2]::text"),
    "2.5"
  );
  assert_eq!(text_of("SELECT ('[1,2]'::text::vector)::text"), "[1,2]");

  // Assignment casts fire without an explicit `::`.
  Spi::run("CREATE TEMP TABLE vector_cast_probe (v vector)").expect("create vector table");
  Spi::run("INSERT INTO vector_cast_probe SELECT ARRAY[1.0, 2.0]::real[]")
    .expect("insert from array");
  Spi::run("INSERT INTO vector_cast_probe SELECT '[3,4]'::text").expect("insert from text");
  assert_eq!(
    text_of("SELECT string_agg(v::text, ',') FROM vector_cast_probe"),
    "[1,2],[3,4]"
  );

  // The reverse cast is implicit, matching pgvector.
  Spi::run("CREATE TEMP TABLE vector_array_probe (v real[])").expect("create array table");
  Spi::run("INSERT INTO vector_array_probe SELECT '[1,2.5]'::vector").expect("insert into array");
  assert_eq!(
    text_of("SELECT array_length(v, 1)::text FROM vector_array_probe"),
    "2"
  );
}

#[pg_test(error = "array must not contain nulls")]
fn vector_array_null_raises() {
  Spi::run("SELECT array_to_vector(ARRAY[1.0, NULL]::real[])").expect("null element must fail");
}

#[pg_test(error = "array must be 1-D")]
fn vector_array_multidim_raises() {
  Spi::run("SELECT ARRAY[[1.0, 2.0], [3.0, 4.0]]::real[]::vector")
    .expect("multidimensional array must fail");
}

#[pg_test(error = "vector must have at least 1 dimension")]
fn vector_empty_array_raises() {
  Spi::run("SELECT ARRAY[]::real[]::vector").expect("empty array must fail");
}

#[pg_test]
fn vector_logical_replication_alignment() {
  // A varlena with binary send/recv is what logical replication and binary
  // `COPY` require from a replicated column type.
  assert_eq!(
    text_of("SELECT typlen::text FROM pg_type WHERE typname = 'vector'"),
    "-1"
  );
  assert_eq!(
    text_of("SELECT typbyval::text FROM pg_type WHERE typname = 'vector'"),
    "false"
  );
  assert_eq!(
    text_of("SELECT typalign::text FROM pg_type WHERE typname = 'vector'"),
    "i"
  );
  assert_eq!(
    text_of("SELECT typstorage::text FROM pg_type WHERE typname = 'vector'"),
    "e"
  );
  assert_eq!(
    text_of(
      "SELECT (typsend <> 0 AND typreceive <> 0 AND typinput <> 0 AND typoutput <> 0)::text \
       FROM pg_type WHERE typname = 'vector'"
    ),
    "true"
  );
  assert_eq!(text_of("SELECT pg_typeof('[1,2]'::vector)::text"), "vector");
}

#[pg_test]
fn vector_catalog_object() {
  assert_eq!(
    text_of(
      "SELECT count(*)::text FROM pg_operator \
       WHERE oprleft = 'vector'::regtype AND oprright = 'vector'::regtype"
    ),
    "9"
  );
  assert_eq!(
    text_of(
      "SELECT string_agg(amname, ',' ORDER BY amname) FROM pg_opclass c \
       JOIN pg_am a ON a.oid = c.opcmethod \
       WHERE c.opcintype = 'vector'::regtype AND c.opcdefault"
    ),
    "btree,hash"
  );
}

include!("pgext_hash_sql.rs");
