//! Verify that a rejected key never enters an SST or its incremental filter.

use core::error::Error;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FilterPolicy, FormatErr, MIN_BLOCK_SIZE, SstBuilder, SstFilter,
  SstFilterBuilder, SstFilterRef, SstStreamBuilder,
};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn rejected_sst_keys_leave_bounds_index_and_filter_unchanged() -> TestResult {
  for chunk_keys in [1, 4] {
    for append in [false, true] {
      let mut builder = SstBuilder::default().with_filter_chunk_keys(chunk_keys);
      let mut reference = SstBuilder::default().with_filter_chunk_keys(chunk_keys);
      for b in [&mut builder, &mut reference] {
        b.push(b"b", EntryKind::Put, b"kept")?;
      }
      for bad in [b"a", b"b"] {
        assert!(matches!(
          builder.push(bad, EntryKind::Put, b"bad"),
          Err(FormatErr::InvalidBlock(_))
        ));
      }
      if append {
        for b in [&mut builder, &mut reference] {
          b.push(b"c", EntryKind::Put, b"next")?;
        }
      }
      let built = builder.finish()?;
      let expected = reference.finish()?;
      assert_eq!(built.min_key, b"b");
      assert_eq!(built.max_key, if append { b"c" } else { b"b" });
      assert_eq!(built.entry_cnt, if append { 2 } else { 1 });
      assert_eq!(built.bytes, expected.bytes);
    }
  }
  Ok(())
}

#[test]
fn standalone_filter_accepts_repeats_without_overlapping_adjacent_chunks() -> TestResult {
  let domain = FilterKeyDomain::FullKey;
  let mut builder = SstFilterBuilder::new(FilterPolicy::default())?.with_chunk_keys(1);
  builder.push_key(b"b")?;
  builder.push(b"b", domain.hash_key(b"b"))?;
  assert!(matches!(
    builder.push(b"a", domain.hash_key(b"a")),
    Err(FormatErr::InvalidBlock(_))
  ));
  builder.push_key(b"b")?;
  builder.push_key(b"c")?;
  let filter = builder.finish()?;
  assert_eq!(filter.chunk_cnt(), 2);
  let raw = filter.try_encode()?;
  let owned = SstFilter::decode(&raw)?;
  let view = SstFilterRef::decode(&raw)?;
  for key in [b"b", b"c"] {
    assert!(owned.may_contain(key));
    assert!(view.may_contain(key));
  }
  Ok(())
}

fn version(user: &[u8], ms: u64) -> Vec<u8> {
  let mut k = user.to_vec();
  k.extend_from_slice(&(!ms).to_be_bytes());
  k.extend_from_slice(&[0xff; 4]);
  k.push(1);
  k
}

#[test]
fn physical_order_survives_both_block_and_filter_flushes() -> TestResult {
  let first = version(b"a", 50);
  let older = version(b"a", 30);
  let longer = version(b"a\0", 70);
  assert!(older > longer);
  let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
    .with_key_domain(FilterKeyDomain::UserKeyPrefix)
    .with_filter_chunk_keys(1);
  let full = vec![1; MIN_BLOCK_SIZE];
  assert!(stream.push(&first, EntryKind::Put, &full)?.is_some());
  for bad in [&first, &version(b"a", 60), &version(b"", 80)] {
    assert!(matches!(
      stream.push(bad, EntryKind::Delete, &[]),
      Err(FormatErr::InvalidBlock(_))
    ));
  }
  assert!(stream.push(&older, EntryKind::Put, &full)?.is_some());
  assert!(stream.push(&longer, EntryKind::Put, b"next")?.is_none());
  let tail = stream.finish()?;
  assert_eq!(tail.entry_cnt, 3);
  assert_eq!(tail.block_cnt, 3);
  assert_eq!(tail.min_key, first);
  assert_eq!(tail.max_key, longer);
  let view = SstFilterRef::decode(&tail.filter_bytes)?;
  let owned = SstFilter::decode(&tail.filter_bytes)?;
  assert_eq!(owned.chunk_cnt(), 3);
  for k in [&first, &older, &longer] {
    assert!(view.may_contain(k));
    assert!(owned.may_contain(k));
  }
  Ok(())
}
