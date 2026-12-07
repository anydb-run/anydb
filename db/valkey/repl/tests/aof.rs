//! AOF export/replay round trip, cancellation and malformed payload rejection.

use core::result::Result as CoreResult;
use std::time::{Duration, Instant};

use anydb_base::TimeoutBudget;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  AofEntry, AofReader, AofStreamEntry, AofStreamField, AofValue, AofWriter, Error, HashField,
  StreamId, ZSetItem,
};
use hio_sync::AbortSource;

fn sample_li() -> Vec<AofEntry> {
  vec![
    AofEntry::Delete {
      db_id: 0,
      key: b"gone".to_vec(),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"str".to_vec(),
      expire_at_ms: Some(1_700_000_000_000),
      value: AofValue::String(b"hello".to_vec()),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"hash".to_vec(),
      expire_at_ms: None,
      value: AofValue::Hash(vec![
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
    AofEntry::Put {
      db_id: 0,
      key: b"list".to_vec(),
      expire_at_ms: None,
      value: AofValue::List(vec![b"a".to_vec(), b"b".to_vec()]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"set".to_vec(),
      expire_at_ms: None,
      value: AofValue::Set(vec![b"x".to_vec(), b"y".to_vec()]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"zset".to_vec(),
      expire_at_ms: None,
      value: AofValue::ZSet(vec![
        ZSetItem {
          member: b"m1".to_vec(),
          score: 1.5,
        },
        ZSetItem {
          member: b"m2".to_vec(),
          score: -2.0,
        },
      ]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"stream".to_vec(),
      expire_at_ms: Some(1_700_000_000_500),
      value: AofValue::Stream(vec![
        AofStreamEntry {
          id: StreamId::new(1, 0),
          field_li: vec![AofStreamField {
            field: b"f".to_vec(),
            value: b"v".to_vec(),
          }],
        },
        AofStreamEntry {
          id: StreamId::new(2, 0),
          field_li: vec![AofStreamField {
            field: b"f".to_vec(),
            value: b"w".to_vec(),
          }],
        },
      ]),
    },
    AofEntry::Put {
      db_id: 3,
      key: b"other".to_vec(),
      expire_at_ms: None,
      value: AofValue::String(b"db3".to_vec()),
    },
  ]
}

fn read_all(raw: &[u8]) -> CoreResult<(Vec<AofEntry>, u64), Error> {
  let source = AbortSource::new();
  let mut reader = AofReader::new(raw);
  let mut entry_li = Vec::new();
  while let Some(entry) = reader.next_entry(TimeoutBudget::empty(), &source.token())? {
    entry_li.push(entry);
  }
  Ok((entry_li, reader.db_id()))
}

#[test]
fn aof_round_trips_every_command_family_across_databases() {
  let entry_li = sample_li();
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  for entry in &entry_li {
    writer
      .write(entry, TimeoutBudget::empty(), &source.token())
      .unwrap();
  }
  let raw = writer.take();
  assert!(raw.windows(6).any(|window| window == b"SELECT"));
  assert!(raw.windows(10).any(|window| window == b"HPEXPIREAT"));
  assert!(raw.windows(4).any(|window| window == b"XADD"));
  assert!(writer.is_empty());
  let (decoded, db_id) = read_all(&raw).unwrap();
  assert_eq!(decoded, entry_li);
  assert_eq!(db_id, 3);
  assert_eq!(decoded[0].db_id(), 0);
  assert_eq!(decoded[0].key(), b"gone");
}

#[test]
fn writer_emits_select_only_once_per_database_run() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  let entry_li = sample_li();
  writer
    .write(&entry_li[1], TimeoutBudget::empty(), &source.token())
    .unwrap();
  writer
    .write(&entry_li[2], TimeoutBudget::empty(), &source.token())
    .unwrap();
  assert_eq!(
    writer
      .take()
      .windows(6)
      .filter(|window| *window == b"SELECT")
      .count(),
    1
  );
}

#[test]
fn cancellation_and_timeout_stop_both_sides() {
  let entry_li = sample_li();
  let source = AbortSource::new();
  source.abort();
  let mut writer = AofWriter::new();
  assert!(matches!(
    writer.write(&entry_li[0], TimeoutBudget::empty(), &source.token()),
    Err(Error::Canceled)
  ));
  let mut reader = AofReader::new(b"");
  assert!(matches!(
    reader.next_entry(TimeoutBudget::empty(), &source.token()),
    Err(Error::Canceled)
  ));

  let source = AbortSource::new();
  let past = Instant::now() - Duration::from_secs(1);
  let expired = TimeoutBudget::new(Some(past), None, None);
  assert!(matches!(
    writer.write(&entry_li[0], expired, &source.token()),
    Err(Error::Timeout)
  ));
  assert!(matches!(
    reader.next_entry(expired, &source.token()),
    Err(Error::Timeout)
  ));
}

#[test]
fn truncated_and_unknown_payload_is_rejected() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  for entry in sample_li() {
    writer
      .write(&entry, TimeoutBudget::empty(), &source.token())
      .unwrap();
  }
  let raw = writer.take();
  let mut reader = AofReader::new(&raw[..raw.len() - 3]);
  let mut outcome = Ok(());
  loop {
    match reader.next_entry(TimeoutBudget::empty(), &source.token()) {
      Ok(Some(_)) => {}
      Ok(None) => break,
      Err(err) => {
        outcome = Err(err);
        break;
      }
    }
  }
  assert!(matches!(outcome, Err(Error::Corrupt)));
}

#[test]
fn malformed_commands_fail_with_corrupt() {
  let source = AbortSource::new();
  let budget = TimeoutBudget::empty();
  let abort = source.token();
  let cases: &[&[&[u8]]] = &[
    &[b"NOPE"],
    &[b"HPEXPIREAT", b"k", b"1", b"FIELDS", b"1", b"f"],
    &[b"HPEXPIREAT", b"k", b"1", b"FIELDS", b"2", b"f"],
    &[b"ZADD", b"k", b"1.0"],
    &[b"ZADD", b"k", b"nan", b"m"],
    &[b"XADD", b"k", b"broken", b"f", b"v"],
    &[b"PEXPIREAT", b"other", b"1"],
    &[b"SET", b"k"],
  ];
  for arg_li in cases {
    let raw = command(arg_li);
    let mut reader = AofReader::new(&raw);
    assert!(
      matches!(reader.next_entry(budget, &abort), Err(Error::Corrupt)),
      "case {arg_li:?} must be rejected"
    );
  }
  let mut reader = AofReader::new(b"+OK\r\n");
  assert!(matches!(
    reader.next_entry(budget, &abort),
    Err(Error::Corrupt)
  ));
}

#[test]
fn nan_sorted_set_score_is_rejected_by_the_writer() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  let entry = AofEntry::Put {
    db_id: 0,
    key: b"zset".to_vec(),
    expire_at_ms: None,
    value: AofValue::ZSet(vec![ZSetItem {
      member: b"m".to_vec(),
      score: f64::NAN,
    }]),
  };
  assert!(matches!(
    writer.write(&entry, TimeoutBudget::empty(), &source.token()),
    Err(Error::Aof("NaN sorted-set score"))
  ));
}

fn command(arg_li: &[&[u8]]) -> Vec<u8> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  encode_vec(&RespFrame::Array(Some(element_li)), RespVersion::Resp2).unwrap()
}
