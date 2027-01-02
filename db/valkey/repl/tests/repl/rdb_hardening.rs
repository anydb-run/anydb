//! Regression tests for `FD2_45`, `GV7_45`, `GV7_03`, `GV7_16`, `GV7_17`, `GV7_18`, `GV7_19`, and `GV7_44`.

use anydb_valkey_repl::{
  Crc64, DUMP_VERSION, DumpError, Error, HashField, PathHashPath, RDB_OPCODE_AUX,
  RDB_OPCODE_EXPIRETIME, RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_IDLE, RDB_OPCODE_MODULE_AUX,
  RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB, RDB_OPCODE_SLOT_INFO, RDB_TYPE_HASH_2,
  RDB_TYPE_PATH_HASH, RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK,
  RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2, RdbVersion, ReplPos,
  SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack,
  StreamPending, StreamRecord, ZSetItem, crc64, decode_dump_value, decode_snapshot,
  decode_stream_listpack, encode_dump_value, encode_snapshot, verify_dump_trailer, write_rdb_len,
};

fn rdb_string(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  write_rdb_len(&mut out, raw.len() as u64);
  out.extend_from_slice(raw);
  out
}

fn framed_with_magic(magic: &[u8; 9], body: &[u8]) -> Vec<u8> {
  let mut raw = magic.to_vec();
  raw.extend_from_slice(body);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  raw
}

fn listpack(item_li: &[&[u8]]) -> Vec<u8> {
  let mut body = Vec::new();
  for item in item_li {
    body.push(0x80 | (item.len() as u8));
    body.extend_from_slice(item);
    body.push(1 + item.len() as u8);
  }
  let mut out = Vec::new();
  out.extend_from_slice(&((6 + body.len() + 1) as u32).to_le_bytes());
  out.extend_from_slice(&(item_li.len() as u16).to_le_bytes());
  out.extend_from_slice(&body);
  out.push(0xFF);
  out
}

fn seal_dump_with_version(mut body: Vec<u8>, version: u16) -> Vec<u8> {
  body.extend_from_slice(&version.to_le_bytes());
  let checksum = crc64(&body);
  body.extend_from_slice(&checksum.to_le_bytes());
  body
}

#[test]
fn slice_by_8_crc64_matches_standard_vector_across_alignments() {
  assert_eq!(crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
  assert_eq!(crc64(b""), 0);
  let mut buf = Vec::new();
  for i in 0..131_u8 {
    buf.push(i.wrapping_mul(37).wrapping_add(11));
  }
  let full = crc64(&buf);
  let mut state = Crc64::new();
  for chunk in buf.chunks(7) {
    state.update(chunk);
  }
  assert_eq!(state.digest(), full);
}

#[test]
fn path_hash_and_lzf_compression_round_trip_and_reject_old_dialects() {
  let big_text = b"valkey-9-2-lzf-compression-test-payload-".repeat(12);
  let entries = vec![
    SnapshotEntry {
      db_id: 0,
      key: b"42".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(big_text.clone()),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"ph".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::PathHash(vec![
        PathHashPath {
          path: b"/api/v1".to_vec(),
          field_li: vec![
            (b"status".to_vec(), b"200".to_vec()),
            (b"body".to_vec(), big_text.clone()),
          ],
        },
        PathHashPath {
          path: b"/api/v2".to_vec(),
          field_li: vec![(b"ok".to_vec(), b"true".to_vec())],
        },
      ]),
    },
  ];
  let encoded = encode_snapshot(&entries, RdbVersion::V81, 2, 0).unwrap();
  // LZF + int encoding must make the snapshot materially smaller than raw payload sum.
  assert!(encoded.len() < big_text.len() + 120);
  let decoded = decode_snapshot(&encoded).unwrap();
  assert_eq!(decoded, entries);

  // V80 rejects PATH_HASH on both encode and decode.
  assert!(matches!(
    encode_snapshot(&entries[1..], RdbVersion::V80, 1, 0),
    Err(Error::Rdb(_))
  ));
  let mut bad_ph = vec![RDB_TYPE_PATH_HASH];
  bad_ph.extend_from_slice(&rdb_string(b"ph"));
  write_rdb_len(&mut bad_ph, 1);
  bad_ph.extend_from_slice(&rdb_string(b"/a"));
  write_rdb_len(&mut bad_ph, 1);
  bad_ph.extend_from_slice(&rdb_string(b"f"));
  bad_ph.extend_from_slice(&rdb_string(b"v"));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY080", &bad_ph)),
    Err(Error::Corrupt)
  ));

  // Reserved MODULE_AUX header fails explicitly instead of misreading as a key entry.
  let mut mod_aux = vec![RDB_OPCODE_MODULE_AUX];
  write_rdb_len(&mut mod_aux, 12345);
  write_rdb_len(&mut mod_aux, 2);
  write_rdb_len(&mut mod_aux, 0);
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &mod_aux)),
    Err(Error::Link("module aux data is not supported"))
  ));
}

#[test]
fn lzf_decompression_bomb_and_invalid_lengths_fail_closed() {
  // 16 elements each expanding 10 MiB total to 160 MiB (> 128 MiB budget) with tiny input.
  let mut compressed = vec![0_u8, b'a'];
  for _ in 0..40_000 {
    compressed.push(0xE0);
    compressed.push(255);
    compressed.push(0);
  }
  let mut body = vec![1_u8];
  body.extend_from_slice(&rdb_string(b"bomb"));
  write_rdb_len(&mut body, 16);
  let plain_len = 40_000 * 264 + 1;
  for _ in 0..16 {
    body.push(0xC3);
    write_rdb_len(&mut body, compressed.len() as u64);
    write_rdb_len(&mut body, plain_len as u64);
    body.extend_from_slice(&compressed);
  }
  let raw = framed_with_magic(b"VALKEY081", &body);
  assert!(matches!(decode_snapshot(&raw), Err(Error::Corrupt)));

  // Zero plain_len or zero compressed_len is rejected.
  let mut zero_plain = vec![RDB_TYPE_STRING];
  zero_plain.extend_from_slice(&rdb_string(b"k"));
  zero_plain.push(0xC3);
  write_rdb_len(&mut zero_plain, 2);
  write_rdb_len(&mut zero_plain, 0);
  zero_plain.extend_from_slice(&[0, b'x']);
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &zero_plain)),
    Err(Error::Corrupt)
  ));
}

#[test]
fn listpack_backlen_stream_lp_cnt_and_intset_order_are_strict() {
  // Corrupt 1-byte backlen (0xFF instead of 0x02) must be rejected.
  let mut lp = listpack(&[b"a"]);
  let back_idx = lp.len() - 2;
  lp[back_idx] = 0xFF;
  let mut body = vec![RDB_TYPE_SET_LISTPACK];
  body.extend_from_slice(&rdb_string(b"s"));
  body.extend_from_slice(&rdb_string(&lp));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &body)),
    Err(Error::Corrupt)
  ));

  // Stream listpack with bogus lp-count (999 instead of 4) must be rejected.
  let bad_stream_lp = listpack(&[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v", b"999"]);
  assert!(matches!(
    decode_stream_listpack(&StreamId::new(1, 0).to_wire(), &bad_stream_lp),
    Err(Error::Corrupt)
  ));

  // Stream listpack with non-increasing entry IDs must be rejected.
  let dup_id_lp = listpack(&[
    b"2", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v1", b"4", b"2", b"0", b"0", b"v2", b"4",
  ]);
  assert!(matches!(
    decode_stream_listpack(&StreamId::new(1, 0).to_wire(), &dup_id_lp),
    Err(Error::Corrupt)
  ));

  // Unsorted or duplicate intset entries must be rejected.
  for pair in [[10_i64, 5], [7, 7]] {
    let mut iset = Vec::new();
    iset.extend_from_slice(&8_u32.to_le_bytes());
    iset.extend_from_slice(&2_u32.to_le_bytes());
    for v in pair {
      iset.extend_from_slice(&v.to_le_bytes());
    }
    let mut ibody = vec![RDB_TYPE_SET_INTSET];
    ibody.extend_from_slice(&rdb_string(b"i"));
    ibody.extend_from_slice(&rdb_string(&iset));
    assert!(matches!(
      decode_snapshot(&framed_with_magic(b"VALKEY081", &ibody)),
      Err(Error::Corrupt)
    ));
  }
}

#[test]
fn expire_dangling_version_matrix_and_slot_bounds_are_enforced() {
  // Negative second expiry (-1 -> 0xFFFFFFFF) must be rejected, not promoted to year 2106.
  let mut neg_sec = vec![RDB_OPCODE_EXPIRETIME];
  neg_sec.extend_from_slice(&(-1_i32).to_le_bytes());
  neg_sec.push(RDB_TYPE_STRING);
  neg_sec.extend_from_slice(&rdb_string(b"k"));
  neg_sec.extend_from_slice(&rdb_string(b"v"));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &neg_sec)),
    Err(Error::Corrupt)
  ));

  // Ms expiry > i64::MAX must be rejected.
  let mut big_ms = vec![RDB_OPCODE_EXPIRETIME_MS];
  big_ms.extend_from_slice(&u64::MAX.to_le_bytes());
  big_ms.push(RDB_TYPE_STRING);
  big_ms.extend_from_slice(&rdb_string(b"k"));
  big_ms.extend_from_slice(&rdb_string(b"v"));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &big_ms)),
    Err(Error::Corrupt)
  ));

  // Dangling expiry or idle/freq before SELECTDB / AUX / RESIZEDB / EOF must fail.
  for tail in [
    vec![RDB_OPCODE_SELECTDB, 1],
    vec![RDB_OPCODE_RESIZEDB, 1, 0],
    [vec![RDB_OPCODE_AUX], rdb_string(b"a"), rdb_string(b"b")].concat(),
    Vec::new(),
  ] {
    let mut with_exp = vec![RDB_OPCODE_EXPIRETIME_MS];
    with_exp.extend_from_slice(&1_700_000_000_000_u64.to_le_bytes());
    with_exp.extend_from_slice(&tail);
    assert!(matches!(
      decode_snapshot(&framed_with_magic(b"VALKEY081", &with_exp)),
      Err(Error::Corrupt)
    ));

    let mut with_idle = vec![RDB_OPCODE_IDLE, 5];
    with_idle.extend_from_slice(&tail);
    assert!(matches!(
      decode_snapshot(&framed_with_magic(b"VALKEY081", &with_idle)),
      Err(Error::Corrupt)
    ));
  }

  // V10 rejects RDB_TYPE_SET_LISTPACK and RDB_TYPE_STREAM_LISTPACKS_3.
  let mut slp = vec![RDB_TYPE_SET_LISTPACK];
  slp.extend_from_slice(&rdb_string(b"s"));
  slp.extend_from_slice(&rdb_string(&listpack(&[b"a"])));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"REDIS0010", &slp)),
    Err(Error::Corrupt)
  ));
  let mut st3 = vec![RDB_TYPE_STREAM_LISTPACKS_3];
  st3.extend_from_slice(&rdb_string(b"st"));
  st3.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"REDIS0010", &st3)),
    Err(Error::Corrupt)
  ));

  // SLOT_INFO >= 16384 or RESIZEDB expires > db_size must fail.
  let mut bad_slot = vec![RDB_OPCODE_SLOT_INFO];
  write_rdb_len(&mut bad_slot, 16_384);
  write_rdb_len(&mut bad_slot, 1);
  write_rdb_len(&mut bad_slot, 0);
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &bad_slot)),
    Err(Error::Corrupt)
  ));
  let bad_resize = vec![RDB_OPCODE_RESIZEDB, 1, 2];
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &bad_resize)),
    Err(Error::Corrupt)
  ));
}

#[test]
fn container_dedup_and_stream_pel_bijection_are_enforced() {
  // Duplicate hash fields (including HASH_2 phantom TTL overwrite) must be rejected.
  let mut dup_hash2 = vec![RDB_TYPE_HASH_2];
  dup_hash2.extend_from_slice(&rdb_string(b"h"));
  write_rdb_len(&mut dup_hash2, 2);
  dup_hash2.extend_from_slice(&rdb_string(b"f"));
  dup_hash2.extend_from_slice(&rdb_string(b"v1"));
  dup_hash2.extend_from_slice(&1_700_000_000_000_u64.to_le_bytes());
  dup_hash2.extend_from_slice(&rdb_string(b"f"));
  dup_hash2.extend_from_slice(&rdb_string(b"v2"));
  dup_hash2.extend_from_slice(&u64::MAX.to_le_bytes());
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &dup_hash2)),
    Err(Error::Corrupt)
  ));

  // Duplicate ZSet members must be rejected.
  let mut dup_zset = vec![RDB_TYPE_ZSET_2];
  dup_zset.extend_from_slice(&rdb_string(b"z"));
  write_rdb_len(&mut dup_zset, 2);
  for s in [1.0_f64, 2.0_f64] {
    dup_zset.extend_from_slice(&rdb_string(b"m"));
    dup_zset.extend_from_slice(&s.to_bits().to_le_bytes());
  }
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &dup_zset)),
    Err(Error::Corrupt)
  ));

  // Duplicate Set members must be rejected.
  let mut dup_set = vec![RDB_TYPE_SET];
  dup_set.extend_from_slice(&rdb_string(b"s"));
  write_rdb_len(&mut dup_set, 2);
  dup_set.extend_from_slice(&rdb_string(b"x"));
  dup_set.extend_from_slice(&rdb_string(b"x"));
  assert!(matches!(
    decode_snapshot(&framed_with_magic(b"VALKEY081", &dup_set)),
    Err(Error::Corrupt)
  ));

  // Stream with orphan PEL entry (in group.pending_li but not owned by any consumer) must fail.
  let base_stream = StreamRecord {
    listpack_li: vec![StreamListpack {
      id: StreamId::new(1, 0).to_wire(),
      body: listpack(&[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v", b"4"]),
    }],
    length: 1,
    last_id: StreamId::new(1, 0),
    first_id: StreamId::new(1, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 1,
    group_li: vec![StreamGroup {
      name: b"g".to_vec(),
      last_id: StreamId::new(1, 0),
      entries_read: 1,
      pending_li: vec![StreamPending {
        id: StreamId::new(1, 0),
        delivery_time_ms: 100,
        delivery_count: 1,
      }],
      consumer_li: vec![StreamConsumer {
        name: b"c".to_vec(),
        seen_time_ms: 100,
        active_time_ms: 100,
        pel_id_li: Vec::new(),
      }],
    }],
  };
  let encoded = encode_snapshot(
    &[SnapshotEntry {
      db_id: 0,
      key: b"st".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Stream(Box::new(base_stream)),
    }],
    RdbVersion::V81,
    1,
    0,
  )
  .unwrap();
  assert!(matches!(decode_snapshot(&encoded), Err(Error::Corrupt)));
}

#[test]
fn dump_trailer_rejects_zero_and_foreign_versions_and_validates_body_version() {
  let valid = encode_dump_value(&SnapshotValue::String(b"a".to_vec())).unwrap();
  let body = valid[..valid.len() - 10].to_vec();
  assert_eq!(
    decode_dump_value(&seal_dump_with_version(body.clone(), 0)),
    Err(DumpError::Format)
  );
  for foreign in [12_u16, 50, 79] {
    assert_eq!(
      verify_dump_trailer(&seal_dump_with_version(body.clone(), foreign)),
      Err(DumpError::Format)
    );
    assert_eq!(
      decode_dump_value(&seal_dump_with_version(body.clone(), foreign)),
      Err(DumpError::Format)
    );
  }
  assert_eq!(
    decode_dump_value(&seal_dump_with_version(body, DUMP_VERSION + 1)),
    Err(DumpError::Check)
  );

  // V10 DUMP payload declaring HASH_2 must be rejected directly inside decode_dump_value.
  let mut proper_hash2 = vec![RDB_TYPE_HASH_2, 1];
  proper_hash2.extend_from_slice(&rdb_string(b"f"));
  proper_hash2.extend_from_slice(&rdb_string(b"v"));
  proper_hash2.extend_from_slice(&u64::MAX.to_le_bytes());
  assert_eq!(
    decode_dump_value(&seal_dump_with_version(proper_hash2, 10)),
    Err(DumpError::Format)
  );

  // RDB_TYPE_HASH, RDB_TYPE_SET, RDB_TYPE_ZSET_2, and RDB_TYPE_STRING stay valid in DUMP.
  for val in [
    SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: None,
    }]),
    SnapshotValue::Set(vec![b"m".to_vec()]),
    SnapshotValue::ZSet(vec![ZSetItem {
      member: b"m".to_vec(),
      score: 1.0,
    }]),
  ] {
    let encoded = encode_dump_value(&val).unwrap();
    assert_eq!(decode_dump_value(&encoded).unwrap(), val);
  }
}

#[test]
fn lzf_rejects_non_shrinking_lengths_and_repl_pos_rejects_uppercase_hex() {
  // Encoded RDB string with RDB_ENCVAL (0xC0 | 3 = LZF): compressed_len == plain_len == 4.
  let mut body = vec![RDB_OPCODE_SELECTDB, 0, RDB_TYPE_STRING];
  body.extend_from_slice(&rdb_string(b"k"));
  body.push(0xC3);
  write_rdb_len(&mut body, 4);
  write_rdb_len(&mut body, 4);
  body.extend_from_slice(&[3, b'a', b'b', b'c']);
  let raw = framed_with_magic(b"REDIS0012", &body);
  assert!(matches!(decode_snapshot(&raw), Err(Error::Corrupt)));

  let upper = [b'A'; 40];
  assert!(matches!(ReplPos::parse(&upper, 0), Err(Error::ReplId)));
  let lower = [b'a'; 40];
  assert!(ReplPos::parse(&lower, 0).is_ok());
}
