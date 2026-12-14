//! Synthetic binlog positions and file head events.

use anydb_mariadb_proto::{BinlogDecoder, ChecksumAlg, EventBody};
use anydb_mariadb_repl::{
  BinlogPosition, FILE_HEAD_POS, encode_head, event_type_name, file_name, head_event_li,
  parse_file_no,
};

#[test]
fn position_round_trips_one_commit_timestamp() {
  let ts = 1_764_000_000_123_u64;
  let point = BinlogPosition::from_commit_ts(ts);
  assert_eq!(point.commit_ts(), ts);
  assert_eq!(point.pos, ts as u32);
  assert_eq!(point.file_no, (ts >> 32) as u32);
  assert_eq!(point.file_name(), file_name(point.file_no));
}

#[test]
fn file_names_round_trip_and_reject_foreign_names() {
  assert_eq!(parse_file_no("anydb-bin.7"), Some(7));
  assert_eq!(parse_file_no("anydb-bin."), None);
  assert_eq!(parse_file_no("mysql-bin.7"), None);
  assert_eq!(parse_file_no("anydb-bin.x"), None);
}

#[test]
fn every_file_starts_with_rotate_format_and_gtid_list() {
  let event_li = head_event_li(11, 3, 42, 5).expect("head events");
  assert_eq!(event_li.len(), 3);
  assert!(matches!(event_li[0].body, EventBody::Rotate(_)));
  assert!(matches!(event_li[1].body, EventBody::FormatDescription(_)));
  assert!(matches!(event_li[2].body, EventBody::GtidList(_)));

  let wire_li = encode_head(11, 3, 42, 5).expect("encode");
  assert_eq!(wire_li.len(), 3);
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  for (expected, wire) in event_li.iter().zip(&wire_li) {
    let decoded = decoder.decode(wire).expect("decode");
    assert_eq!(decoded.body, expected.body);
    assert_eq!(decoded.header.type_code, expected.body.type_code());
    assert_eq!(decoded.header.server_id, 11);
    assert_eq!(decoder.checksum(), ChecksumAlg::Crc32);
  }
  match &event_li[0].body {
    EventBody::Rotate(rotate) => {
      assert_eq!(rotate.position, u64::from(FILE_HEAD_POS));
      assert_eq!(rotate.new_log_name, "anydb-bin.5");
    }
    other => panic!("unexpected body: {other:?}"),
  }
  match &event_li[2].body {
    EventBody::GtidList(list) => {
      assert_eq!(list.item_li.len(), 1);
      assert_eq!(list.item_li[0].domain_id, 3);
      assert_eq!(list.item_li[0].server_id, 11);
      assert_eq!(list.item_li[0].seq_no, 42);
    }
    other => panic!("unexpected body: {other:?}"),
  }
}

#[test]
fn event_type_names_match_the_mariadb_wire_codes() {
  assert_eq!(event_type_name(4), "Rotate");
  assert_eq!(event_type_name(15), "Format_desc");
  assert_eq!(event_type_name(162), "Gtid");
  assert_eq!(event_type_name(163), "Gtid_list");
  assert_eq!(event_type_name(200), "Unknown");
}
