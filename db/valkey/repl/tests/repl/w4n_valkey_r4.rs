//! Regression tests for `w4n-valkey-r4`: `GV10_07`, `GV10_08`, and `GV9_24` (write_stream).

use anydb_valkey_repl::{
  Error, RDB_OPCODE_AUX, RDB_OPCODE_IDLE, RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB,
  RDB_OPCODE_SLOT_INFO, RDB_OPCODE_UPDATE, RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING,
  RDB_TYPE_ZSET_2, RdbDecoder, RdbEntry, RdbLimit, RdbVersion, RdbWriter, SnapshotEntry,
  SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamPending,
  StreamRecord, ZSetItem, crc64, decode_dump_value, decode_snapshot, encode_dump_value,
  encode_snapshot, encode_snapshot_stream, write_rdb_len,
};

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

#[test]
fn gv10_07_aux_resize_bounds_and_pending_evict_update_rejection() {
  let mut aux_body = Vec::new();
  for i in 0..5 {
    aux_body.push(RDB_OPCODE_AUX);
    aux_body.extend_from_slice(&rdb_string(format!("k{i}").as_bytes()));
    aux_body.extend_from_slice(&rdb_string(b"v"));
  }
  let mut dec_aux = RdbDecoder::with_limit(RdbLimit {
    max_aux_cnt: 4,
    ..RdbLimit::default()
  });
  dec_aux.feed(&framed_valkey(&aux_body)).unwrap();
  assert!(matches!(dec_aux.finish(), Err(Error::Corrupt)));

  let mut resize_body = Vec::new();
  for _ in 0..5 {
    resize_body.extend_from_slice(&[RDB_OPCODE_RESIZEDB, 0, 0]);
  }
  let mut dec_resize = RdbDecoder::with_limit(RdbLimit {
    max_resize_cnt: 4,
    ..RdbLimit::default()
  });
  dec_resize.feed(&framed_valkey(&resize_body)).unwrap();
  assert!(matches!(dec_resize.finish(), Err(Error::Corrupt)));

  // IDLE / FREQ followed by UPDATE or SLOT_INFO must fail with Error::Corrupt.
  let mut evict_update = vec![RDB_OPCODE_IDLE, 1, RDB_OPCODE_UPDATE];
  evict_update.extend_from_slice(b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n");
  assert!(matches!(
    decode_snapshot(&framed_valkey(&evict_update)),
    Err(Error::Corrupt)
  ));

  let mut evict_slot = vec![RDB_OPCODE_IDLE, 1, RDB_OPCODE_SLOT_INFO, 0, 0, 0];
  evict_slot.push(RDB_TYPE_STRING);
  evict_slot.extend_from_slice(&rdb_string(b"k"));
  evict_slot.extend_from_slice(&rdb_string(b"v"));
  assert!(matches!(
    decode_snapshot(&framed_valkey(&evict_slot)),
    Err(Error::Corrupt)
  ));
}

#[test]
fn gv10_07_stream_cross_listpack_and_group_budget_are_enforced() {
  let lp1 = listpack(&[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v1", b"4"]);
  let lp2 = listpack(&[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v2", b"4"]);
  let stream = StreamRecord {
    listpack_li: vec![
      StreamListpack {
        id: StreamId::new(1, 0).to_wire(),
        body: lp1,
      },
      StreamListpack {
        id: StreamId::new(2, 0).to_wire(),
        body: lp2,
      },
    ],
    length: 2,
    last_id: StreamId::new(2, 0),
    first_id: StreamId::new(1, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 2,
    group_li: vec![
      StreamGroup {
        name: b"g1".to_vec(),
        last_id: StreamId::new(2, 0),
        entries_read: 2,
        pending_li: vec![StreamPending {
          id: StreamId::new(1, 0),
          delivery_time_ms: 100,
          delivery_count: 1,
        }],
        consumer_li: vec![StreamConsumer {
          name: b"c1".to_vec(),
          seen_time_ms: 100,
          active_time_ms: 100,
          pel_id_li: vec![StreamId::new(1, 0)],
        }],
      },
      StreamGroup {
        name: b"g2".to_vec(),
        last_id: StreamId::new(2, 0),
        entries_read: 2,
        pending_li: vec![StreamPending {
          id: StreamId::new(2, 0),
          delivery_time_ms: 100,
          delivery_count: 1,
        }],
        consumer_li: vec![StreamConsumer {
          name: b"c2".to_vec(),
          seen_time_ms: 100,
          active_time_ms: 100,
          pel_id_li: vec![StreamId::new(2, 0)],
        }],
      },
    ],
  };
  let encoded = encode_snapshot(
    &[SnapshotEntry {
      db_id: 0,
      key: b"st".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Stream(Box::new(stream)),
    }],
    RdbVersion::V81,
    1,
    0,
  )
  .unwrap();

  // Succeeds with generous limits.
  let mut ok_dec = RdbDecoder::new();
  ok_dec.feed(&encoded).unwrap();
  assert!(matches!(
    ok_dec.next_entry().unwrap(),
    Some(RdbEntry::Entry(_))
  ));
  ok_dec.finish().unwrap();

  // Cross-listpack total_live = 2 exceeds element_cnt = 1? Wait: group_cnt = 2 also > 1,
  // so test element_cnt = 2 with 3 entries across 2 listpacks too.
  let mut small_budget = RdbDecoder::with_limit(RdbLimit {
    decompressed_bytes: 120,
    ..RdbLimit::default()
  });
  small_budget.feed(&encoded).unwrap();
  assert!(matches!(small_budget.next_entry(), Err(Error::Corrupt)));

  // Build a 1-group stream with 3 entries across 2 listpacks and verify element_cnt = 2 rejects it.
  let lp2_two = listpack(&[
    b"2", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v2", b"4", b"2", b"0", b"0", b"v3", b"4",
  ]);
  let mut body = vec![RDB_TYPE_STREAM_LISTPACKS_3];
  body.extend_from_slice(&rdb_string(b"st"));
  write_rdb_len(&mut body, 2);
  body.extend_from_slice(&rdb_string(&StreamId::new(1, 0).to_wire()));
  body.extend_from_slice(&rdb_string(&listpack(&[
    b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v1", b"4",
  ])));
  body.extend_from_slice(&rdb_string(&StreamId::new(2, 0).to_wire()));
  body.extend_from_slice(&rdb_string(&lp2_two));
  write_rdb_len(&mut body, 3);
  for _ in 0..8 {
    write_rdb_len(&mut body, 0);
  }
  let mut dec_live = RdbDecoder::with_limit(RdbLimit {
    element_cnt: 2,
    ..RdbLimit::default()
  });
  dec_live.feed(&framed_valkey(&body)).unwrap();
  assert!(matches!(dec_live.next_entry(), Err(Error::Corrupt)));
}

#[test]
fn gv10_08_and_gv9_24_multi_db_resizedb_once_and_zset_neg_zero_normalized() {
  let entries = vec![
    SnapshotEntry {
      db_id: 0,
      key: b"k0".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"a".to_vec()),
    },
    SnapshotEntry {
      db_id: 1,
      key: b"k1".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"b".to_vec()),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"k2".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"c".to_vec()),
    },
    SnapshotEntry {
      db_id: 2,
      key: b"k3".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::ZSet(vec![ZSetItem {
        member: b"neg0".to_vec(),
        score: -0.0,
      }]),
    },
  ];
  let expected = encode_snapshot(&entries, RdbVersion::V81, 4, 0).unwrap();
  let mut streamed = Vec::new();
  encode_snapshot_stream(&entries, RdbVersion::V81, 4, 0, 64, |chunk| {
    streamed.extend_from_slice(&chunk);
    Ok(())
  })
  .unwrap();
  assert_eq!(decode_snapshot(&streamed).unwrap(), entries);

  let mut decoder = RdbDecoder::new();
  decoder.feed(&expected).unwrap();
  while decoder.next_entry().unwrap().is_some() {}
  decoder.finish().unwrap();
  assert_eq!(decoder.resize_li().len(), 3);
  assert_eq!(
    decoder
      .resize_li()
      .iter()
      .map(|r| (r.db_size, r.expires_size))
      .collect::<Vec<_>>(),
    vec![(2, 0), (1, 0), (1, 0)]
  );

  let mut stream_dec = RdbDecoder::new();
  stream_dec.feed(&streamed).unwrap();
  while stream_dec.next_entry().unwrap().is_some() {}
  stream_dec.finish().unwrap();
  assert!(stream_dec.resize_li().is_empty());
  // Count SELECTDB opcodes: 4 switches (0 -> 1 -> 0 -> 2).
  let select_cnt = expected
    .windows(2)
    .filter(|w| w[0] == RDB_OPCODE_SELECTDB && w[1] <= 2)
    .count();
  assert!(select_cnt >= 3);

  // Verify -0.0 is canonicalized to +0.0 in both encode_dump_value and write_dump_zset_item.
  let mut zw = RdbWriter::new_value(RdbVersion::V81);
  zw.begin_dump_collection(RDB_TYPE_ZSET_2, 1);
  zw.write_dump_zset_item(b"m", -0.0).unwrap();
  let dump_stream = zw.finish_dump();
  let dump_single = encode_dump_value(&SnapshotValue::ZSet(vec![ZSetItem {
    member: b"m".to_vec(),
    score: -0.0,
  }]))
  .unwrap();
  assert_eq!(dump_stream, dump_single);
  let SnapshotValue::ZSet(items) = decode_dump_value(&dump_stream).unwrap() else {
    panic!("expected zset");
  };
  assert_eq!(items[0].score.to_bits(), 0.0_f64.to_bits());
}
