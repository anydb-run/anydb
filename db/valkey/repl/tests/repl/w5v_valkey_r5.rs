//! Regression tests for `w5v-valkey-r5`: `GV11_01`, `GV11_02`, `GV11_30`, and `GV11_31`.

use anydb_valkey_repl::{
  Error, RDB_TYPE_HASH, RDB_TYPE_HASH_LISTPACK, RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST_2,
  RDB_TYPE_PATH_HASH, RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK,
  RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2, RDB_TYPE_ZSET_LISTPACK,
  RdbDecoder, RdbEntry, RdbLimit, RdbParser, RdbVersion, SnapshotEntry, SnapshotValue, StreamId,
  crc64, decode_snapshot, encode_snapshot, encode_snapshot_single_db_stream,
  encode_snapshot_stream, write_rdb_len,
};

const RDB_IDLE_CAP: usize = 64 * 1024;

fn rdb_string(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  write_rdb_len(&mut out, raw.len() as u64);
  out.extend_from_slice(raw);
  out
}

fn framed_valkey(body: &[u8]) -> Vec<u8> {
  let mut raw = b"VALKEY081".to_vec();
  raw.extend_from_slice(body);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  raw
}

fn listpack_raw(item_li: &[&[u8]], declared_cnt: u16) -> Vec<u8> {
  let mut body = Vec::new();
  for item in item_li {
    assert!(item.len() < 64);
    body.push(0x80 | (item.len() as u8));
    body.extend_from_slice(item);
    body.push(1 + item.len() as u8);
  }
  let mut out = Vec::new();
  out.extend_from_slice(&((6 + body.len() + 1) as u32).to_le_bytes());
  out.extend_from_slice(&declared_cnt.to_le_bytes());
  out.extend_from_slice(&body);
  out.push(0xFF);
  out
}

#[test]
fn gv11_01_stream_empty_groups_and_listpacks_charge_decode_budget() {
  // 200 empty groups with 3-byte unique names: only 600 bytes of string data,
  // but StreamGroup + Vec<usize> structs exceed a 4 KiB DecodeBudget.
  let mut body = vec![RDB_TYPE_STREAM_LISTPACKS_3];
  body.extend_from_slice(&rdb_string(b"st"));
  // listpack_cnt = 0
  write_rdb_len(&mut body, 0);
  // length = 0, last/first/max_deleted IDs = 0-0, entries_added = 0
  for _ in 0..8 {
    write_rdb_len(&mut body, 0);
  }
  let group_cnt = 200_u64;
  write_rdb_len(&mut body, group_cnt);
  for i in 0..group_cnt {
    let name = format!("g{i:02}");
    let gname = &name.as_bytes()[..3];
    body.extend_from_slice(&rdb_string(gname));
    // last_id = 0-0, entries_read = 0, pending_cnt = 0, consumer_cnt = 0
    for _ in 0..5 {
      write_rdb_len(&mut body, 0);
    }
  }
  let framed = framed_valkey(&body);
  let mut dec = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec.feed(&framed).unwrap();
  assert!(matches!(dec.next_entry(), Err(Error::Corrupt)));

  // Many empty/small StreamListpack headers also charge StreamListpack budget.
  let lp = listpack_raw(
    &[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v", b"4"],
    10,
  );
  let mut lp_body = vec![RDB_TYPE_STREAM_LISTPACKS_3];
  lp_body.extend_from_slice(&rdb_string(b"s2"));
  let lp_cnt = 120_u64;
  write_rdb_len(&mut lp_body, lp_cnt);
  for i in 0..lp_cnt {
    lp_body.extend_from_slice(&rdb_string(&StreamId::new(i + 1, 0).to_wire()));
    lp_body.extend_from_slice(&rdb_string(&lp));
  }
  write_rdb_len(&mut lp_body, lp_cnt);
  for _ in 0..8 {
    write_rdb_len(&mut lp_body, 0);
  }
  let mut lp_dec = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 8000,
    ..RdbLimit::default()
  });
  lp_dec.feed(&framed_valkey(&lp_body)).unwrap();
  assert!(matches!(lp_dec.next_entry(), Err(Error::Corrupt)));
}

#[test]
fn gv11_30_container_decoders_and_intset_listpack_charge_decode_budget() {
  // 1. Short 3-byte unique field hash exceeds budget via HashField + index structs.
  let mut hash_body = vec![RDB_TYPE_HASH];
  hash_body.extend_from_slice(&rdb_string(b"hk"));
  let cnt = 200_u64;
  write_rdb_len(&mut hash_body, cnt);
  for i in 0..cnt {
    let field = format!("f{i:02}");
    hash_body.extend_from_slice(&rdb_string(&field.as_bytes()[..3]));
    hash_body.extend_from_slice(&rdb_string(b""));
  }
  let mut dec_hash = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_hash.feed(&framed_valkey(&hash_body)).unwrap();
  assert!(matches!(dec_hash.next_entry(), Err(Error::Corrupt)));

  // 2. Short 2-byte i16 intset expands to Vec<Vec<u8>> + decimal strings and fails budget.
  let int_cnt = 400_u32;
  let mut intset = Vec::new();
  intset.extend_from_slice(&2_u32.to_le_bytes());
  intset.extend_from_slice(&int_cnt.to_le_bytes());
  for i in 0..int_cnt {
    intset.extend_from_slice(&(i as i16).to_le_bytes());
  }
  let mut intset_body = vec![RDB_TYPE_SET_INTSET];
  intset_body.extend_from_slice(&rdb_string(b"is"));
  intset_body.extend_from_slice(&rdb_string(&intset));
  let mut dec_intset = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_intset.feed(&framed_valkey(&intset_body)).unwrap();
  assert!(matches!(dec_intset.next_entry(), Err(Error::Corrupt)));

  // 3. Empty-string plain list charges Vec<u8> struct bytes per element.
  let mut list_body = vec![RDB_TYPE_LIST];
  list_body.extend_from_slice(&rdb_string(b"ls"));
  write_rdb_len(&mut list_body, 300);
  for _ in 0..300 {
    list_body.extend_from_slice(&rdb_string(b""));
  }
  let mut dec_list = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_list.feed(&framed_valkey(&list_body)).unwrap();
  assert!(matches!(dec_list.next_entry(), Err(Error::Corrupt)));

  // 4. Plain Set, ZSet, PathHash, SetListpack, HashListpack, ZSetListpack, and Quicklist2
  // all enforce DecodeBudget on expanded element structs and indices.
  let mut set_body = vec![RDB_TYPE_SET];
  set_body.extend_from_slice(&rdb_string(b"st"));
  write_rdb_len(&mut set_body, 250);
  for i in 0..250_u64 {
    set_body.extend_from_slice(&rdb_string(format!("m{i:02}").as_bytes()));
  }
  let mut dec_set = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_set.feed(&framed_valkey(&set_body)).unwrap();
  assert!(matches!(dec_set.next_entry(), Err(Error::Corrupt)));

  let mut zset_body = vec![RDB_TYPE_ZSET_2];
  zset_body.extend_from_slice(&rdb_string(b"zs"));
  write_rdb_len(&mut zset_body, 200);
  for i in 0..200_u64 {
    zset_body.extend_from_slice(&rdb_string(format!("z{i:02}").as_bytes()));
    zset_body.extend_from_slice(&(i as f64).to_le_bytes());
  }
  let mut dec_zset = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_zset.feed(&framed_valkey(&zset_body)).unwrap();
  assert!(matches!(dec_zset.next_entry(), Err(Error::Corrupt)));

  let mut ph_body = vec![RDB_TYPE_PATH_HASH];
  ph_body.extend_from_slice(&rdb_string(b"ph"));
  write_rdb_len(&mut ph_body, 150);
  for i in 0..150_u64 {
    ph_body.extend_from_slice(&rdb_string(format!("/{i:02}").as_bytes()));
    write_rdb_len(&mut ph_body, 1);
    ph_body.extend_from_slice(&rdb_string(b"k"));
    ph_body.extend_from_slice(&rdb_string(b"v"));
  }
  let mut dec_ph = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_ph.feed(&framed_valkey(&ph_body)).unwrap();
  assert!(matches!(dec_ph.next_entry(), Err(Error::Corrupt)));

  // Listpack containers with u16::MAX unknown count sentinel also enforce DecodeBudget.
  let lp_items: Vec<String> = (0..220).map(|i| format!("i{i:03}")).collect();
  let lp_refs: Vec<&[u8]> = lp_items.iter().map(String::as_bytes).collect();
  let big_lp = listpack_raw(&lp_refs, u16::MAX);
  for (rtype, extra_lp) in [
    (RDB_TYPE_SET_LISTPACK, big_lp.clone()),
    (RDB_TYPE_HASH_LISTPACK, big_lp.clone()),
  ] {
    let mut b = vec![rtype];
    b.extend_from_slice(&rdb_string(b"lp"));
    b.extend_from_slice(&rdb_string(&extra_lp));
    let mut d = RdbDecoder::with_limit(RdbLimit {
      decompressed_bytes: 4096,
      ..RdbLimit::default()
    });
    d.feed(&framed_valkey(&b)).unwrap();
    assert!(matches!(d.next_entry(), Err(Error::Corrupt)));
  }

  let mut zlp_items = Vec::new();
  for i in 0..110 {
    zlp_items.push(format!("m{i:03}"));
    zlp_items.push("1".to_owned());
  }
  let zlp_refs: Vec<&[u8]> = zlp_items.iter().map(String::as_bytes).collect();
  let zlp_raw = listpack_raw(&zlp_refs, u16::MAX);
  let mut zlp_body = vec![RDB_TYPE_ZSET_LISTPACK];
  zlp_body.extend_from_slice(&rdb_string(b"zl"));
  zlp_body.extend_from_slice(&rdb_string(&zlp_raw));
  let mut dec_zlp = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_zlp.feed(&framed_valkey(&zlp_body)).unwrap();
  assert!(matches!(dec_zlp.next_entry(), Err(Error::Corrupt)));

  let mut ql_body = vec![RDB_TYPE_LIST_QUICKLIST_2];
  ql_body.extend_from_slice(&rdb_string(b"ql"));
  write_rdb_len(&mut ql_body, 1);
  write_rdb_len(&mut ql_body, 2);
  ql_body.extend_from_slice(&rdb_string(&big_lp));
  let mut dec_ql = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 4096,
    ..RdbLimit::default()
  });
  dec_ql.feed(&framed_valkey(&ql_body)).unwrap();
  assert!(matches!(dec_ql.next_entry(), Err(Error::Corrupt)));
}

#[test]
fn gv11_02_multi_db_snapshot_per_db_resize_and_stream_omits_misleading_global_hint() {
  let entries = vec![
    SnapshotEntry {
      db_id: 0,
      key: b"k0".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"v0".to_vec()),
    },
    SnapshotEntry {
      db_id: 1,
      key: b"k1".to_vec(),
      expire_at_ms: Some(1_700_000_000_000),
      value: SnapshotValue::String(b"v1".to_vec()),
    },
    SnapshotEntry {
      db_id: 1,
      key: b"k2".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"v2".to_vec()),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"k3".to_vec(),
      expire_at_ms: Some(1_700_000_000_500),
      value: SnapshotValue::String(b"v3".to_vec()),
    },
  ];
  let encoded = encode_snapshot(&entries, RdbVersion::V81, 4, 2).unwrap();
  let mut dec = RdbDecoder::new();
  dec.feed(&encoded).unwrap();
  while dec.next_entry().unwrap().is_some() {}
  dec.finish().unwrap();
  // DB 0 has 2 keys (1 expiring); DB 1 has 2 keys (1 expiring).
  assert_eq!(dec.resize_li().len(), 2);
  assert_eq!(
    (dec.resize_li()[0].db_size, dec.resize_li()[0].expires_size),
    (2, 1)
  );
  assert_eq!(
    (dec.resize_li()[1].db_size, dec.resize_li()[1].expires_size),
    (2, 1)
  );

  // Single-pass stream omits global RESIZEDB so DB 0 is not over-allocated.
  let mut streamed = Vec::new();
  encode_snapshot_stream(&entries, RdbVersion::V81, 4, 2, 64, |chunk| {
    streamed.extend_from_slice(&chunk);
    Ok(())
  })
  .unwrap();
  let mut stream_dec = RdbDecoder::new();
  stream_dec.feed(&streamed).unwrap();
  while stream_dec.next_entry().unwrap().is_some() {}
  stream_dec.finish().unwrap();
  assert!(stream_dec.resize_li().is_empty());
  assert_eq!(decode_snapshot(&streamed).unwrap(), entries);

  // Single-DB stream rejects multi-DB input cleanly.
  assert!(
    encode_snapshot_single_db_stream(&entries, RdbVersion::V81, 4, 2, 64, |_| Ok(())).is_err()
  );
}

#[test]
fn gv11_31_rdb_parser_shrinks_oversized_buffer_with_residual_byte() {
  let large_val = vec![b'x'; 256 * 1024];
  let mut body = Vec::new();
  body.push(RDB_TYPE_STRING);
  body.extend_from_slice(&rdb_string(b"big"));
  body.extend_from_slice(&rdb_string(&large_val));
  body.push(RDB_TYPE_STRING);
  body.extend_from_slice(&rdb_string(b"s"));
  body.extend_from_slice(&rdb_string(b"1"));
  let raw = framed_valkey(&body);

  // Feed the header + large record + exactly 1 byte of the next record (`RDB_TYPE_STRING`).
  let split_at = 9 + 1 + rdb_string(b"big").len() + rdb_string(&large_val).len() + 1;
  let mut parser = RdbParser::new();
  parser.feed(&raw[..split_at]).unwrap();
  assert!(parser.buffer_capacity() > RDB_IDLE_CAP);

  let first = parser.next_item().unwrap().expect("large entry");
  assert!(matches!(first, anydb_valkey_repl::RdbItem::Entry { .. }));
  assert_eq!(parser.buffered_byte(), 1);
  assert!(
    parser.buffer_capacity() <= RDB_IDLE_CAP,
    "capacity {} should shrink <= {}",
    parser.buffer_capacity(),
    RDB_IDLE_CAP
  );

  // Feed 1 more byte while residual byte is buffered and verify capacity stays bounded.
  parser.feed(&raw[split_at..split_at + 1]).unwrap();
  assert!(parser.buffer_capacity() <= RDB_IDLE_CAP);
  parser.feed(&raw[split_at + 1..]).unwrap();

  let mut dec = RdbDecoder::new();
  dec.feed(&raw).unwrap();
  assert!(matches!(
    dec.next_entry().unwrap(),
    Some(RdbEntry::Entry(_))
  ));
  assert!(matches!(
    dec.next_entry().unwrap(),
    Some(RdbEntry::Entry(_))
  ));
  dec.finish().unwrap();
}
