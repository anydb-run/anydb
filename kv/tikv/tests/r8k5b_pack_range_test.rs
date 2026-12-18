//! Boundaries of physical range packing and the remaining keyspace guards.

use std::error::Error;

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_proto::coprocessor::KeyRange;
use anydb_tuple::{TABLE_PREFIX, encode_i64};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MIN_PHYSICAL_TABLE_ID: i64 = 1024;

fn make_codec(id: u32) -> TestResult<KeyspaceCodec> {
  Ok(KeyspaceCodec::new(KeyspaceId::new(id)?, "r8k5b"))
}

fn contains(codec: &KeyspaceCodec, range: &KeyRange, key: &[u8]) -> bool {
  let packed = codec.pack_key(key);
  packed.as_slice() >= range.start.as_slice() && packed.as_slice() < range.end.as_slice()
}

#[test]
fn r8k5b_pack_range_covers_empty_and_max_keyspace_bounds() -> TestResult {
  let codec = make_codec(7)?;
  let full = codec.pack_range(b"", b"");
  assert_eq!(full.start, codec.prefix().to_vec());
  assert_eq!(full.end, codec.end_key().to_vec());
  assert!(full.start < full.end);

  let open_end = codec.pack_range(b"row\xff", b"");
  assert_eq!(open_end.start, codec.pack_key(b"row\xff"));
  assert_eq!(open_end.end, codec.end_key().to_vec());

  let last = make_codec(0x00FF_FFFF)?;
  assert_eq!(last.end_key(), b"y");
  let full = last.pack_range(b"", b"");
  assert_eq!(full.start, last.prefix().to_vec());
  assert_eq!(full.end, b"y".to_vec());
  let open_end = last.pack_range(b"\xff\xff", b"");
  assert!(open_end.start < open_end.end);
  assert_eq!(open_end.end, b"y".to_vec());
  Ok(())
}

#[test]
fn r8k5b_pack_range_keeps_adjacent_keyspaces_disjoint() -> TestResult {
  let left = make_codec(7)?;
  let right = make_codec(8)?;
  let left_full = left.pack_range(b"", b"");
  let right_full = right.pack_range(b"", b"");
  assert_eq!(left_full.end, right_full.start);

  // Even a large logical end inside the left keyspace stays below the next
  // keyspace prefix instead of needing a runtime clamp.
  let near_edge = left.pack_range(b"", &[0xff; 64]);
  assert!(near_edge.start < near_edge.end);
  assert!(near_edge.end <= left_full.end);
  assert!(near_edge.end <= right_full.start);
  assert!(near_edge.end > left.pack_key(&[0xfe; 64]));
  Ok(())
}

#[test]
fn r8k5b_forward_and_reverse_pagination_has_no_gap_or_duplicate() -> TestResult {
  let codec = make_codec(7)?;
  let keys: Vec<&[u8]> = vec![
    b"",
    b"\x00",
    b"\x00\xff",
    b"a",
    b"a\x00",
    b"k3",
    b"\xff",
    b"\xff\xff",
  ];
  let page = 3;

  let mut forward = Vec::new();
  let mut begin: &[u8] = b"";
  for (page_index, window) in keys.chunks(page).enumerate() {
    let end = if (page_index + 1) * page >= keys.len() {
      b"".as_slice()
    } else {
      *window.last().expect("non-empty page")
    };
    let range = codec.pack_range(begin, end);
    forward.extend(
      keys
        .iter()
        .filter(|key| contains(&codec, &range, key))
        .map(|key| key.to_vec()),
    );
    begin = end;
  }
  assert_eq!(
    forward,
    keys.iter().map(|key| key.to_vec()).collect::<Vec<_>>()
  );

  let mut reverse = Vec::new();
  let mut end: &[u8] = b"";
  for window in keys.rchunks(page) {
    let begin = *window.first().expect("non-empty page");
    let range = codec.pack_range(begin, end);
    reverse.extend(
      keys
        .iter()
        .rev()
        .filter(|key| contains(&codec, &range, key))
        .map(|key| key.to_vec()),
    );
    end = begin;
  }
  reverse.reverse();
  assert_eq!(
    reverse,
    keys.iter().map(|key| key.to_vec()).collect::<Vec<_>>()
  );
  Ok(())
}

#[test]
fn r8k5b_guards_still_reject_foreign_and_crossing_ranges() -> TestResult {
  let codec = make_codec(7)?;
  let other = make_codec(8)?;
  assert!(codec.strip_key(&codec.pack_key(b"row")).is_ok());
  assert!(codec.strip_key(&other.pack_key(b"row")).is_err());

  let table_id = 1279_i64;
  let mut start = vec![TABLE_PREFIX];
  start.extend_from_slice(&encode_i64(table_id));
  let mut end = vec![TABLE_PREFIX];
  end.extend_from_slice(&encode_i64(table_id + 1));
  let physical_start = codec.pack_key(&start);
  let physical_end = codec.pack_key(&end);
  codec
    .validate_unsafe_destroy_range(&physical_start, &physical_end, MIN_PHYSICAL_TABLE_ID)
    .expect("one complete table interval is destroyable");
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, codec.end_key(), MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a destroy range must stop below the keyspace upper bound"
  );
  assert!(
    codec
      .validate_unsafe_destroy_range(
        &other.pack_key(&start),
        &other.pack_key(&end),
        MIN_PHYSICAL_TABLE_ID,
      )
      .is_err(),
    "a foreign start must not enter this keyspace"
  );
  Ok(())
}
