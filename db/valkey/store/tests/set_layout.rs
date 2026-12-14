use anydb_base::TenantId;
use anydb_valkey_store::{
  KEY_HASH_LEN, PhysDb, SubTag, set_data_end, set_data_key, set_data_start, set_index_end,
  set_index_key, set_index_seek_key, set_index_start, version_key_byte,
};

fn tenant() -> TenantId {
  TenantId::new(5)
}

fn db() -> PhysDb {
  PhysDb::identity(7)
}

fn version() -> u64 {
  0x0102_0304_0506_0708
}

#[test]
fn set_membership_key_places_version_and_member() {
  let key = set_data_key(tenant(), db(), version(), b"member");
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &5_u64.to_be_bytes());
  assert_eq!(key[9], 0);
  assert_eq!(&key[10..18], &7_u64.to_be_bytes());
  assert_eq!(key[18], b'V');
  assert_eq!(&key[19..27], &version_key_byte(version()).to_be_bytes());
  assert_eq!(key[27], SubTag::Data.tag());
  assert_eq!(&key[28..], b"member");
}

#[test]
fn set_index_key_carries_rank_member_hash_and_member() {
  let rank = 0x1112_1314_1516_1718_u64.to_be_bytes();
  let hash8 = [9_u8; KEY_HASH_LEN];
  let key = set_index_key(tenant(), db(), version(), &rank, &hash8, b"member");
  assert_eq!(key[27], SubTag::Index.tag());
  assert_eq!(&key[28..36], &rank);
  assert_eq!(&key[36..44], &hash8);
  assert_eq!(&key[44..], b"member");
  assert_eq!(key.len(), 28 + 16 + b"member".len());
}

#[test]
fn set_index_key_separates_members_with_equal_rank_and_hash() {
  let rank = 0x3031_3233_3435_3637_u64.to_be_bytes();
  let hash8 = [7_u8; KEY_HASH_LEN];
  let first = set_index_key(tenant(), db(), version(), &rank, &hash8, b"alpha");
  let second = set_index_key(tenant(), db(), version(), &rank, &hash8, b"beta");
  assert_ne!(first, second);
  assert!(first < second);
  let seek = set_index_seek_key(tenant(), db(), version(), &rank);
  assert!(seek < first);
  assert_eq!(&first[..seek.len()], seek.as_slice());
  assert_eq!(
    &first[seek.len()..seek.len() + KEY_HASH_LEN],
    hash8.as_slice()
  );
  assert_eq!(&first[seek.len() + KEY_HASH_LEN..], b"alpha");
  assert_eq!(&second[seek.len() + KEY_HASH_LEN..], b"beta");
}

#[test]
fn set_index_seek_point_precedes_its_index_key() {
  let rank = 0x2223_2425_2627_2829_u64.to_be_bytes();
  let seek = set_index_seek_key(tenant(), db(), version(), &rank);
  let key = set_index_key(
    tenant(),
    db(),
    version(),
    &rank,
    &[1_u8; KEY_HASH_LEN],
    b"member",
  );
  let start = set_index_start(tenant(), db(), version());
  assert!(start < seek);
  assert!(seek < key);
  assert_eq!(&key[..seek.len()], seek.as_slice());
}

#[test]
fn set_ranges_bracket_the_rows() {
  let data_start = set_data_start(tenant(), db(), version());
  let data_end = set_data_end(tenant(), db(), version());
  let index_start = set_index_start(tenant(), db(), version());
  let index_end = set_index_end(tenant(), db(), version());
  assert!(data_start < data_end);
  assert!(data_end < index_start);
  assert!(index_start < index_end);
  assert_eq!(*index_end.last().unwrap_or(&0), b'J');
}
