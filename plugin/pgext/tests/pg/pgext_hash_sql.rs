// In-process PostgreSQL tests for `hash16` and `hash32`.

#[pg_test]
fn hash_type_metadata_and_storage() {
  assert_eq!(
    text_of(
      "SELECT typlen::text || ',' || typalign || ',' || typbyval::text || ',' || typstorage \
       FROM pg_type WHERE typname = 'hash16'"
    ),
    "16,c,false,p"
  );
  assert_eq!(
    text_of(
      "SELECT typlen::text || ',' || typalign || ',' || typbyval::text || ',' || typstorage \
       FROM pg_type WHERE typname = 'hash32'"
    ),
    "32,c,false,p"
  );
  Spi::run("CREATE TEMP TABLE hash_storage (a i8, h16 hash16, h32 hash32)").expect("create table");
  Spi::run(
    "INSERT INTO hash_storage VALUES \
     ('1'::i8, '\\x00112233445566778899aabbccddeeff'::hash16, \
      '\\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f'::hash32)",
  )
  .expect("insert row");
  assert_eq!(
    text_of(
      "SELECT pg_column_size(h16)::text || ',' || pg_column_size(h32)::text FROM hash_storage"
    ),
    "16,32"
  );
  assert_eq!(
    text_of(
      "SELECT octet_length(h16)::text || ',' || length(h16)::text || ',' || \
              octet_length(h32)::text || ',' || length(h32)::text FROM hash_storage"
    ),
    "16,16,32,32"
  );
}

#[pg_test]
fn hash_text_and_cast_roundtrip() {
  assert_eq!(
    text_of("SELECT '00112233445566778899AABBCCDDEEFF'::hash16::text"),
    "\\x00112233445566778899aabbccddeeff"
  );
  assert_eq!(
    text_of("SELECT '  \\X00112233445566778899aabbccddeeff  '::hash16::text"),
    "\\x00112233445566778899aabbccddeeff"
  );
  assert_eq!(
    text_of("SELECT encode(('\\x00112233445566778899aabbccddeeff'::bytea)::hash16::bytea, 'hex')"),
    "00112233445566778899aabbccddeeff"
  );
  assert_eq!(
    text_of(
      "SELECT encode(('\\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f'::bytea)::hash32::bytea, 'hex')"
    ),
    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
  );
  assert_eq!(
    text_of("SELECT ('00112233-4455-6677-8899-aabbccddeeff'::uuid)::hash16::uuid::text"),
    "00112233-4455-6677-8899-aabbccddeeff"
  );
  assert_eq!(
    text_of("SELECT ('\\x00112233445566778899aabbccddeeff'::text::hash16)::text"),
    "\\x00112233445566778899aabbccddeeff"
  );
}

#[pg_test(error = "invalid input syntax for type hash16")]
fn hash16_rejects_short_text() {
  Spi::run("SELECT '\\x0011'::hash16").expect("short hash16 must fail");
}

#[pg_test(error = "invalid input syntax for type hash32")]
fn hash32_rejects_bad_hex() {
  Spi::run("SELECT '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1ezz'::hash32")
    .expect("invalid hex hash32 must fail");
}

#[pg_test(error = "invalid byte length for type hash16: expected 16, got 15")]
fn hash16_bytea_cast_rejects_wrong_len() {
  Spi::run("SELECT '\\x000102030405060708090a0b0c0d0e'::bytea::hash16")
    .expect("wrong bytea length must fail");
}

#[pg_test(error = "invalid byte length for type hash32: expected 32, got 16")]
fn hash32_bytea_cast_rejects_wrong_len() {
  Spi::run("SELECT '\\x00112233445566778899aabbccddeeff'::bytea::hash32")
    .expect("wrong bytea length must fail");
}

#[pg_test]
fn hash_index_agg_partition_and_copy() {
  Spi::run("CREATE TEMP TABLE hash16_probe (k hash16 PRIMARY KEY)").expect("create hash16 pk");
  Spi::run("CREATE INDEX hash16_probe_h ON hash16_probe USING hash (k)").expect("create hash idx");
  Spi::run(
    "INSERT INTO hash16_probe VALUES \
     ('ffffffffffffffffffffffffffffffff'::hash16), \
     ('00000000000000000000000000000002'::hash16), \
     ('00000000000000000000000000000001'::hash16)",
  )
  .expect("insert hash16 rows");
  assert_eq!(
    text_of("SELECT min(k)::text || '|' || max(k)::text FROM hash16_probe"),
    "\\x00000000000000000000000000000001|\\xffffffffffffffffffffffffffffffff"
  );
  Spi::run("SET enable_seqscan = off").expect("disable seqscan");
  assert_eq!(
    text_of(
      "SELECT count(*)::text FROM hash16_probe WHERE k = '00000000000000000000000000000002'::hash16"
    ),
    "1"
  );
  Spi::run("SET enable_seqscan = on").expect("enable seqscan");

  // Hash partitioning exercises `FUNCTION 2 hash32_hash_extended`.
  Spi::run("CREATE TEMP TABLE hash32_part (k hash32) PARTITION BY HASH (k)")
    .expect("create partitioned table");
  Spi::run("CREATE TEMP TABLE hash32_part_0 PARTITION OF hash32_part FOR VALUES WITH (MODULUS 2, REMAINDER 0)")
    .expect("create part 0");
  Spi::run("CREATE TEMP TABLE hash32_part_1 PARTITION OF hash32_part FOR VALUES WITH (MODULUS 2, REMAINDER 1)")
    .expect("create part 1");
  Spi::run(
    "INSERT INTO hash32_part VALUES \
     ('0000000000000000000000000000000000000000000000000000000000000001'::hash32), \
     ('ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::hash32)",
  )
  .expect("insert partitioned rows");
  assert_eq!(text_of("SELECT count(*)::text FROM hash32_part"), "2");

  // Binary send/recv and COPY roundtrip.
  let path = temp_dir().join(format!("anydb_pgext_hash_copy_{}.bin", id()));
  Spi::run("CREATE TEMP TABLE hash_copy_src (a hash16, b hash32)").expect("create src");
  Spi::run(
    "INSERT INTO hash_copy_src VALUES \
     ('00112233445566778899aabbccddeeff'::hash16, \
      '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f'::hash32)",
  )
  .expect("insert src");
  Spi::run(&format!(
    "COPY hash_copy_src TO '{}' (FORMAT binary)",
    path.display()
  ))
  .expect("copy out");
  Spi::run("CREATE TEMP TABLE hash_copy_dst (a hash16, b hash32)").expect("create dst");
  Spi::run(&format!(
    "COPY hash_copy_dst FROM '{}' (FORMAT binary)",
    path.display()
  ))
  .expect("copy in");
  remove_file(&path).expect("remove copy file");
  assert_eq!(
    text_of("SELECT a::text || '|' || b::text FROM hash_copy_dst"),
    "\\x00112233445566778899aabbccddeeff|\\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
  );
  assert_eq!(
    text_of("SELECT ARRAY['00112233445566778899aabbccddeeff'::hash16]::text"),
    "{\"\\\\x00112233445566778899aabbccddeeff\"}"
  );
}
