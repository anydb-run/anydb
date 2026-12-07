use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_store::{
  SubTag, zset_bct_key, zset_data_end, zset_data_key, zset_data_start, zset_index_end,
  zset_index_key, zset_index_start, zset_sortable_decode, zset_sortable_encode,
};

fn tenant() -> TenantId {
  TenantId::new(5)
}

fn db() -> DatabaseId {
  DatabaseId::new(7)
}

fn version() -> u64 {
  0x0102_0304_0506_0708
}

#[test]
fn sortable_encoding_preserves_total_order() {
  let score_li = [
    f64::NEG_INFINITY,
    -1.0e308,
    -2.5,
    -1.0,
    -f64::MIN_POSITIVE,
    -0.0,
    0.0,
    f64::MIN_POSITIVE,
    1.0,
    2.5,
    1.0e308,
    f64::INFINITY,
  ];
  for pair in score_li.windows(2) {
    let left = zset_sortable_encode(pair[0]);
    let right = zset_sortable_encode(pair[1]);
    assert!(left < right, "{:?} must sort before {:?}", pair[0], pair[1]);
  }
  for score in score_li {
    let decoded = zset_sortable_decode(zset_sortable_encode(score));
    assert_eq!(decoded.to_bits(), score.to_bits());
  }
}

#[test]
fn sortable_bytes_order_like_members() {
  let mut sortable_li: Vec<u64> = [3.0, -7.5, 0.0, 2.25, f64::INFINITY, f64::NEG_INFINITY]
    .iter()
    .map(|score| zset_sortable_encode(*score))
    .collect();
  sortable_li.sort_unstable();
  let score_li: Vec<f64> = sortable_li
    .iter()
    .map(|sortable| zset_sortable_decode(*sortable))
    .collect();
  assert_eq!(
    score_li,
    vec![f64::NEG_INFINITY, -7.5, 0.0, 2.25, 3.0, f64::INFINITY]
  );
}

#[test]
fn score_and_member_rows_share_the_versioned_layout() {
  let sortable = zset_sortable_encode(1.5);
  let data = zset_data_key(tenant(), db(), version(), b"member");
  assert_eq!(data[0], b'v');
  assert_eq!(&data[1..9], &5_u64.to_be_bytes());
  assert_eq!(&data[9..17], &7_u64.to_be_bytes());
  assert_eq!(data[17], b'V');
  assert_eq!(&data[18..26], &version().to_be_bytes());
  assert_eq!(data[26], SubTag::Data.tag());
  assert_eq!(&data[27..], b"member");

  let index = zset_index_key(tenant(), db(), version(), sortable, b"member");
  assert_eq!(index[26], SubTag::Index.tag());
  assert_eq!(&index[27..35], &sortable.to_be_bytes());
  assert_eq!(&index[35..], b"member");
}

#[test]
fn score_order_keys_sort_by_score_then_member() {
  let low = zset_index_key(tenant(), db(), version(), zset_sortable_encode(1.0), b"z");
  let high = zset_index_key(tenant(), db(), version(), zset_sortable_encode(2.0), b"a");
  assert!(low < high);
  let first = zset_index_key(tenant(), db(), version(), zset_sortable_encode(2.0), b"a");
  let second = zset_index_key(tenant(), db(), version(), zset_sortable_encode(2.0), b"b");
  assert!(first < second);
}

#[test]
fn family_ranges_are_disjoint_and_ordered() {
  let data_start = zset_data_start(tenant(), db(), version());
  let data_end = zset_data_end(tenant(), db(), version());
  let index_start = zset_index_start(tenant(), db(), version());
  let index_end = zset_index_end(tenant(), db(), version());
  let tree = zset_bct_key(tenant(), db(), version(), 1, 0, 0);
  assert!(data_start < data_end);
  assert!(data_end <= index_start);
  assert!(index_start < index_end);
  assert!(index_end < tree);
  assert_eq!(tree[26], SubTag::Bct.tag());
  assert_eq!(&tree[27], &1_u8);
  assert_eq!(tree.len(), 27 + 6);
}

#[test]
fn tree_rows_are_ordered_by_level_bucket_and_shard() {
  let first = zset_bct_key(tenant(), db(), version(), 1, 0, 0);
  let second = zset_bct_key(tenant(), db(), version(), 1, 0, 1);
  let coarse_next = zset_bct_key(tenant(), db(), version(), 1, 1, 0);
  let fine = zset_bct_key(tenant(), db(), version(), 2, 0, 0);
  assert!(first < second);
  assert!(second < coarse_next);
  assert!(coarse_next < fine);
}
