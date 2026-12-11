//! Streaming RDB v10/v11 decoding and malformed frame rejection.

use core::slice::from_ref;

use anydb_valkey_repl::{
  Error, HashField, RDB_OPCODE_FREQ, RDB_OPCODE_FUNCTION2, RDB_OPCODE_IDLE, RDB_OPCODE_SLOT_INFO,
  RDB_OPCODE_UPDATE, RDB_TYPE_HASH_LISTPACK, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_SET_INTSET,
  RDB_TYPE_SET_LISTPACK, RDB_TYPE_STRING, RDB_TYPE_ZSET_LISTPACK, RdbDecoder, RdbLimit, RdbVersion,
  SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack,
  StreamPending, StreamRecord, ZSetItem, crc64, decode_snapshot, encode_snapshot,
};

fn stream_record() -> StreamRecord {
  StreamRecord {
    listpack_li: vec![StreamListpack {
      id: StreamId::new(1, 0).to_wire(),
      body: b"listpack".to_vec(),
    }],
    length: 1,
    last_id: StreamId::new(1, 0),
    first_id: StreamId::new(1, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 1,
    group_li: vec![StreamGroup {
      name: b"group".to_vec(),
      last_id: StreamId::new(1, 0),
      entries_read: 1,
      pending_li: vec![StreamPending {
        id: StreamId::new(1, 0),
        delivery_time_ms: 1_700_000_000_000,
        delivery_count: 2,
      }],
      consumer_li: vec![StreamConsumer {
        name: b"consumer".to_vec(),
        seen_time_ms: 1_700_000_000_000,
        active_time_ms: 1_700_000_000_001,
        pel_id_li: vec![StreamId::new(1, 0)],
      }],
    }],
  }
}

fn entry_li() -> Vec<SnapshotEntry> {
  vec![
    SnapshotEntry {
      db_id: 0,
      key: b"str".to_vec(),
      expire_at_ms: Some(1_700_000_000_000),
      value: SnapshotValue::String(b"hello".to_vec()),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"hash".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Hash(vec![
        HashField {
          field: b"f1".to_vec(),
          value: b"v1".to_vec(),
          expire_at_ms: None,
        },
        HashField {
          field: b"f2".to_vec(),
          value: b"v2".to_vec(),
          expire_at_ms: None,
        },
      ]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"set".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Set(vec![b"a".to_vec(), b"b".to_vec()]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"zset".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::ZSet(vec![ZSetItem {
        member: b"m".to_vec(),
        score: 1.5,
      }]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"list".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::List(vec![b"x".to_vec(), b"y".to_vec()]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"stream".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Stream(stream_record()),
    },
  ]
}

/// Wraps one RDB body into a checksummed v11 stream.
fn framed(body: &[u8]) -> Vec<u8> {
  let mut raw = Vec::new();
  raw.extend_from_slice(b"REDIS0011");
  raw.extend_from_slice(body);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  raw
}

#[test]
fn v11_round_trips_every_container_type() {
  let entry_li = entry_li();
  let raw = encode_snapshot(&entry_li, RdbVersion::V11, 6, 1).unwrap();
  let mut decoder = RdbDecoder::new();
  for chunk in raw.chunks(3) {
    decoder.feed(chunk);
    while let Some(entry) = decoder.next_entry().unwrap() {
      assert_eq!(entry, entry_li[decoder_aux_offset(&entry_li, &entry)]);
    }
  }
  decoder.finish().unwrap();
  assert!(decoder.is_finished());
  assert!(decoder.checksum().is_some());
  assert_eq!(decoder.version(), Some(RdbVersion::V11));
  assert_eq!(decoder.aux_li().len(), 2);
  assert_eq!(decoder.aux_li()[0].key, b"redis-ver");
  assert_eq!(decoder.resize_li().len(), 1);
  assert_eq!(decoder.resize_li()[0].db_size, 6);
}

/// Locates the expected row of one decoded entry.
fn decoder_aux_offset(entry_li: &[SnapshotEntry], entry: &SnapshotEntry) -> usize {
  entry_li
    .iter()
    .position(|known| known.key == entry.key)
    .expect("decoded entry belongs to the fixture")
}

#[test]
fn chunked_decode_matches_the_one_shot_decode() {
  let entry_li = entry_li();
  let raw = encode_snapshot(&entry_li, RdbVersion::V11, 6, 1).unwrap();
  let expected = decode_snapshot(&raw).unwrap();
  let mut decoder = RdbDecoder::new();
  let mut decoded = Vec::new();
  for byte in &raw {
    decoder.feed(from_ref(byte));
    decoded.extend(decoder.next_entry().unwrap());
  }
  decoder.finish().unwrap();
  assert_eq!(decoded, expected);
  assert_eq!(decoded, entry_li);
}

#[test]
fn v10_round_trips_without_consumer_active_time() {
  let mut entry_li = entry_li();
  // RDB 10 has no per-field hash deadline, so the fixture starts persistent.
  let SnapshotValue::Hash(field_li) = &mut entry_li[1].value else {
    panic!("fixture entry must be a hash");
  };
  for field in field_li {
    field.expire_at_ms = None;
  }
  let raw = encode_snapshot(&entry_li, RdbVersion::V10, 6, 1).unwrap();
  let decoded = decode_snapshot(&raw).unwrap();
  let SnapshotValue::Stream(record) = &mut entry_li[5].value else {
    panic!("fixture entry must be a stream");
  };
  // The v10 layout carries no consumer active time, so the decoder reports 0.
  record.group_li[0].consumer_li[0].active_time_ms = 0;
  assert_eq!(decoded, entry_li);
}

#[test]
fn multiple_databases_select_the_matching_rows() {
  let entry_li = vec![
    SnapshotEntry {
      db_id: 0,
      key: b"zero".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"a".to_vec()),
    },
    SnapshotEntry {
      db_id: 5,
      key: b"five".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"b".to_vec()),
    },
  ];
  let raw = encode_snapshot(&entry_li, RdbVersion::V11, 2, 0).unwrap();
  let decoded = decode_snapshot(&raw).unwrap();
  assert_eq!(decoded[0].db_id, 0);
  assert_eq!(decoded[1].db_id, 5);
}

#[test]
fn integer_and_lzf_strings_expand_to_plain_bytes() {
  let integer = framed(&[RDB_TYPE_STRING, 1, b'i', 0xC0, 0x2A]);
  assert_eq!(
    decode_snapshot(&integer).unwrap()[0].value,
    SnapshotValue::String(b"42".to_vec())
  );
  let lzf = framed(&[
    RDB_TYPE_STRING,
    1,
    b'z',
    0xC3,
    6,
    5,
    0x04,
    b'h',
    b'e',
    b'l',
    b'l',
    b'o',
  ]);
  assert_eq!(
    decode_snapshot(&lzf).unwrap()[0].value,
    SnapshotValue::String(b"hello".to_vec())
  );
}

#[test]
fn legacy_second_expiry_becomes_milliseconds() {
  let mut body = vec![0xFD];
  body.extend_from_slice(&1_700_000_000_u32.to_le_bytes());
  body.extend_from_slice(&[RDB_TYPE_STRING, 1, b'k', 5]);
  body.extend_from_slice(b"hello");
  let decoded = decode_snapshot(&framed(&body)).unwrap();
  assert_eq!(decoded[0].expire_at_ms, Some(1_700_000_000_000));
}

#[test]
fn disabled_checksum_is_accepted() {
  let mut raw = encode_snapshot(&entry_li(), RdbVersion::V11, 6, 1).unwrap();
  let end = raw.len();
  raw[end - 8..].fill(0);
  let mut decoder = RdbDecoder::new();
  decoder.feed(&raw);
  decoder.finish().unwrap();
  assert_eq!(decoder.checksum(), None);
}

#[test]
fn malformed_frames_fail_with_corrupt() {
  assert!(matches!(
    decode_snapshot(b"REDIS0012nonsense"),
    Err(Error::Corrupt)
  ));
  assert!(matches!(decode_snapshot(b"NOTRDB!!!"), Err(Error::Corrupt)));
  assert!(matches!(
    decode_snapshot(&framed(&[0x03, 1, b'k'])),
    Err(Error::Corrupt)
  ));
  let mut corrupt = encode_snapshot(&entry_li(), RdbVersion::V11, 6, 1).unwrap();
  corrupt[12] ^= 0xFF;
  assert!(matches!(decode_snapshot(&corrupt), Err(Error::Corrupt)));
}

#[test]
fn trailing_bytes_after_the_trailer_are_rejected() {
  let mut raw = encode_snapshot(&entry_li(), RdbVersion::V11, 6, 1).unwrap();
  raw.push(0x00);
  assert!(matches!(decode_snapshot(&raw), Err(Error::Corrupt)));
}

#[test]
fn truncated_stream_fails_at_finish() {
  let raw = encode_snapshot(&entry_li(), RdbVersion::V11, 6, 1).unwrap();
  assert!(matches!(
    decode_snapshot(&raw[..raw.len() - 4]),
    Err(Error::Corrupt)
  ));
}

#[test]
fn oversized_string_and_element_count_are_rejected() {
  let raw = encode_snapshot(&entry_li(), RdbVersion::V11, 6, 1).unwrap();
  let mut decoder = RdbDecoder::with_limit(RdbLimit {
    string_bytes: 4,
    ..RdbLimit::default()
  });
  decoder.feed(&raw);
  assert!(matches!(decoder.next_entry(), Err(Error::Corrupt)));

  let mut body = vec![2_u8, 1, b's', 0x81];
  body.extend_from_slice(&u64::MAX.to_be_bytes());
  assert!(matches!(
    decode_snapshot(&framed(&body)),
    Err(Error::Corrupt)
  ));
}

#[test]
fn dangling_expiry_before_eof_is_rejected() {
  let mut ms_body = vec![0xFC];
  ms_body.extend_from_slice(&1_700_000_000_000_u64.to_le_bytes());
  assert!(matches!(
    decode_snapshot(&framed(&ms_body)),
    Err(Error::Corrupt)
  ));

  let mut sec_body = vec![0xFD];
  sec_body.extend_from_slice(&1_700_000_000_u32.to_le_bytes());
  assert!(matches!(
    decode_snapshot(&framed(&sec_body)),
    Err(Error::Corrupt)
  ));
}

#[test]
fn double_expiry_before_a_key_is_rejected() {
  let mut body = vec![0xFC];
  body.extend_from_slice(&1_700_000_000_000_u64.to_le_bytes());
  body.push(0xFC);
  body.extend_from_slice(&1_700_000_000_001_u64.to_le_bytes());
  body.extend_from_slice(&[RDB_TYPE_STRING, 1, b'k', 1, b'v']);
  assert!(matches!(
    decode_snapshot(&framed(&body)),
    Err(Error::Corrupt)
  ));
}

/// Encodes one plain RDB length prefix.
fn rdb_len(len: usize) -> Vec<u8> {
  if len < 64 {
    vec![len as u8]
  } else if len < 16_384 {
    vec![0x40 | (len >> 8) as u8, len as u8]
  } else {
    let mut out = vec![0x80];
    out.extend_from_slice(&(len as u32).to_be_bytes());
    out
  }
}

/// Encodes one plain RDB string.
fn rdb_string(raw: &[u8]) -> Vec<u8> {
  let mut out = rdb_len(raw.len());
  out.extend_from_slice(raw);
  out
}

/// Encodes one listpack of string elements.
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

/// Wraps one body into a checksummed `VALKEY081` stream.
fn framed_valkey(body: &[u8]) -> Vec<u8> {
  let mut raw = b"VALKEY081".to_vec();
  raw.extend_from_slice(body);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  raw
}

#[test]
fn valkey_80_and_81_round_trip_field_deadlines() {
  for (version, magic) in [
    (RdbVersion::V80, b"VALKEY080"),
    (RdbVersion::V81, b"VALKEY081"),
  ] {
    let entry_li = vec![SnapshotEntry {
      db_id: 0,
      key: b"hash".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Hash(vec![HashField {
        field: b"f".to_vec(),
        value: b"v".to_vec(),
        expire_at_ms: Some(1_700_000_000_123),
      }]),
    }];
    let raw = encode_snapshot(&entry_li, version, 1, 0).unwrap();
    assert_eq!(&raw[..9], magic);
    let mut decoder = RdbDecoder::new();
    decoder.feed(&raw);
    let entry = decoder.next_entry().unwrap().unwrap();
    decoder.finish().unwrap();
    assert_eq!(entry, entry_li[0]);
    assert_eq!(decoder.version(), Some(version));
  }
}

#[test]
fn valkey_81_consumes_every_annotation_opcode() {
  let mut body = vec![RDB_OPCODE_IDLE];
  body.extend_from_slice(&rdb_len(5));
  body.push(RDB_OPCODE_FREQ);
  body.push(9);
  body.push(RDB_OPCODE_SLOT_INFO);
  body.extend_from_slice(&rdb_len(1));
  body.extend_from_slice(&rdb_len(2));
  body.extend_from_slice(&rdb_len(3));
  body.push(RDB_OPCODE_FUNCTION2);
  body.extend_from_slice(&rdb_string(b"function code"));
  body.push(RDB_OPCODE_UPDATE);
  body.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
  body.push(RDB_TYPE_STRING);
  body.extend_from_slice(&rdb_string(b"k"));
  body.extend_from_slice(&rdb_string(b"v"));
  let decoded = decode_snapshot(&framed_valkey(&body)).unwrap();
  assert_eq!(decoded.len(), 1);
  assert_eq!(decoded[0].key, b"k");
  assert_eq!(decoded[0].value, SnapshotValue::String(b"v".to_vec()));
}

#[test]
fn valkey_80_rejects_inline_update_opcode() {
  let mut body = vec![RDB_OPCODE_UPDATE];
  body.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
  let mut raw = b"VALKEY080".to_vec();
  raw.extend_from_slice(&body);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());
  assert!(matches!(decode_snapshot(&raw), Err(Error::Corrupt)));
}

#[test]
fn valkey_81_decodes_intset_listpack_and_quicklist2_bodies() {
  let mut body = Vec::new();
  // SET_INTSET: 16-bit little-endian encoding, three values.
  let mut intset = Vec::new();
  intset.extend_from_slice(&2_u32.to_le_bytes());
  intset.extend_from_slice(&3_u32.to_le_bytes());
  for value in [1_i16, -2, 300] {
    intset.extend_from_slice(&value.to_le_bytes());
  }
  body.push(RDB_TYPE_SET_INTSET);
  body.extend_from_slice(&rdb_string(b"iset"));
  body.extend_from_slice(&rdb_string(&intset));

  // HASH_LISTPACK: alternating field/value listpack.
  body.push(RDB_TYPE_HASH_LISTPACK);
  body.extend_from_slice(&rdb_string(b"hlp"));
  body.extend_from_slice(&rdb_string(&listpack(&[b"f1", b"v1", b"f2", b"v2"])));

  // ZSET_LISTPACK: alternating member/score listpack.
  body.push(RDB_TYPE_ZSET_LISTPACK);
  body.extend_from_slice(&rdb_string(b"zlp"));
  body.extend_from_slice(&rdb_string(&listpack(&[b"m", b"1.5"])));

  // SET_LISTPACK: plain member listpack.
  body.push(RDB_TYPE_SET_LISTPACK);
  body.extend_from_slice(&rdb_string(b"slp"));
  body.extend_from_slice(&rdb_string(&listpack(&[b"a", b"b"])));

  // LIST_QUICKLIST_2: one packed node holding a listpack.
  body.push(RDB_TYPE_LIST_QUICKLIST_2);
  body.extend_from_slice(&rdb_string(b"ql"));
  body.extend_from_slice(&rdb_len(1));
  body.extend_from_slice(&rdb_len(2));
  body.extend_from_slice(&rdb_string(&listpack(&[b"x", b"y"])));

  let decoded = decode_snapshot(&framed_valkey(&body)).unwrap();
  assert_eq!(
    decoded[0].value,
    SnapshotValue::Set(vec![b"1".to_vec(), b"-2".to_vec(), b"300".to_vec()])
  );
  assert_eq!(
    decoded[1].value,
    SnapshotValue::Hash(vec![
      HashField {
        field: b"f1".to_vec(),
        value: b"v1".to_vec(),
        expire_at_ms: None,
      },
      HashField {
        field: b"f2".to_vec(),
        value: b"v2".to_vec(),
        expire_at_ms: None,
      },
    ])
  );
  assert_eq!(
    decoded[2].value,
    SnapshotValue::ZSet(vec![ZSetItem {
      member: b"m".to_vec(),
      score: 1.5,
    }])
  );
  assert_eq!(
    decoded[3].value,
    SnapshotValue::Set(vec![b"a".to_vec(), b"b".to_vec()])
  );
  assert_eq!(
    decoded[4].value,
    SnapshotValue::List(vec![b"x".to_vec(), b"y".to_vec()])
  );
}
