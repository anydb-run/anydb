//! Streaming RDB v10/v11 decoding and malformed frame rejection.

use core::slice::from_ref;

use anydb_valkey_repl::{
  Error, HashField, RDB_TYPE_STRING, RdbDecoder, RdbLimit, RdbVersion, SnapshotEntry,
  SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamPending,
  StreamRecord, ZSetItem, crc64, decode_snapshot, encode_snapshot,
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
          expire_at_ms: Some(1_700_000_000_123),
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
