//! Split offsets, precomputed hashes and domain transitions must agree with AFLT readers.

use core::error::Error;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FilterPolicy, FormatErr, SstBuilder, SstFilter, SstFilterBuilder,
  SstFilterRef, SstStreamBuilder, mvcc_user_key_split,
};

type TestResult = Result<(), Box<dyn Error>>;

fn key(user: &[u8]) -> Vec<u8> {
  let mut k = user.to_vec();
  k.extend_from_slice(&[0xff; 12]);
  k.push(1);
  k
}

#[test]
fn ul1_21_invalid_split_does_not_change_sst_bounds() -> TestResult {
  let good = key(b"a");
  let bad = key(b"ab");
  let mut builder = SstBuilder::default().with_level(2)?.with_key_split(|_| 1);
  builder.push(&good, EntryKind::Put, b"first")?;
  assert!(matches!(
    builder.push(&bad, EntryKind::Put, b"second"),
    Err(FormatErr::InvalidBlock(_))
  ));
  let built = builder.finish()?;
  assert_eq!(built.entry_cnt, 1);
  assert_eq!(built.min_key, good);
  assert_eq!(built.max_key, good);
  let mut stream = SstStreamBuilder::new(4096).with_key_split(|_| usize::MAX);
  assert!(matches!(
    stream.push(&bad, EntryKind::Put, b"v"),
    Err(FormatErr::InvalidBlock(_))
  ));
  Ok(())
}

#[test]
fn ul1_21_split_and_supplied_hash_must_match_reader() -> TestResult {
  let k = key(b"ab");
  let domain = FilterKeyDomain::UserKeyPrefix;
  let mut bad = SstFilterBuilder::new(FilterPolicy::for_level(2))?.with_key_split(|_| 1);
  assert!(matches!(bad.push_key(&k), Err(FormatErr::InvalidBlock(_))));
  assert!(matches!(
    bad.push(&k, domain.hash_key(&k)),
    Err(FormatErr::InvalidBlock(_))
  ));
  let mut filter = SstFilterBuilder::new(FilterPolicy::for_level(2))?.with_key_domain(domain);
  let digest = domain.hash_key(&k);
  assert!(matches!(
    filter.push(&k, digest ^ 1),
    Err(FormatErr::InvalidBlock(_))
  ));
  filter.push(&k, digest)?;
  assert!(filter.finish()?.may_contain(&k));
  Ok(())
}

#[test]
fn ul1_21_canonical_custom_split_round_trips_valid_mvcc_keys() -> TestResult {
  let mut builder = SstStreamBuilder::new(4096)
    .with_level(2)?
    .with_filter_chunk_keys(1)
    .with_key_split(mvcc_user_key_split);
  let key_li = [key(b""), key(b"a"), key(b"ab"), key(b"short_user_key")];
  for k in &key_li {
    builder.push(k, EntryKind::Put, b"v")?;
  }
  let bytes = builder.finish()?.filter_bytes;
  let owned = SstFilter::decode(&bytes)?;
  let view = SstFilterRef::decode(&bytes)?;
  assert!(!owned.is_omitted());
  for k in &key_li {
    assert!(owned.may_contain(k));
    assert!(view.may_contain(k));
  }

  // `GV7_56`: AFLT `UserKeyPrefix` frames with chunk bounds shorter than 13 bytes must fail closed.
  let mut short_builder = SstStreamBuilder::new(4096)
    .with_level(2)?
    .with_filter_chunk_keys(1)
    .with_key_domain(FilterKeyDomain::UserKeyPrefix);
  short_builder.push(b"short", EntryKind::Put, b"v")?;
  let bad_bytes = short_builder.finish()?.filter_bytes;
  assert!(matches!(
    SstFilterRef::decode(&bad_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilter::decode(&bad_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));
  Ok(())
}

#[test]
fn ul1_21_cannot_relabel_an_existing_chunk() -> TestResult {
  let mut b = SstFilterBuilder::new(FilterPolicy::for_level(1))?.with_chunk_keys(1);
  b.push_key(&key(b"a"))?;
  let mut b = b.with_key_split(mvcc_user_key_split);
  assert!(matches!(
    b.push_key(&key(b"b")),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(b.finish(), Err(FormatErr::InvalidBlock(_))));
  Ok(())
}
