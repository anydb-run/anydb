//! A per-chunk range digest must cover all keys under one prefix cap: changing
//! the cap after the first key stays rejected even when the cap is restored
//! (even without an intervening push and after a chunk or block flush), while
//! accepted completions, including repeated settings of the same cap between
//! keys, keep the encoded filter byte-identical.

use core::error::Error;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FilterPolicy, FormatErr, MIN_BLOCK_SIZE, SstBuilder, SstFilter,
  SstFilterBuilder, SstFilterRef, SstStreamBuilder,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Prefix cap used by every accepted filter in this file.
const CAP: u8 = 2;
const VALUE: &[u8] = b"v";
const KEY_LI: [&[u8]; 3] = [b"aa", b"ab", b"bb"];

/// Cap calls issued before the first key, between consecutive keys, and after every key.
struct CapPlan {
  pre: &'static [u8],
  during: &'static [u8],
  post: &'static [u8],
}

const FIXED_PLAN: CapPlan = CapPlan {
  pre: &[CAP],
  during: &[],
  post: &[],
};
const PRE_KEY_PLAN: CapPlan = CapPlan {
  pre: &[0, 1, CAP],
  during: &[],
  post: &[],
};
const MID_BUILD_PLAN: CapPlan = CapPlan {
  pre: &[CAP],
  during: &[],
  post: &[CAP],
};
/// Repeats the same cap between every pair of keys: one-key chunks flush before
/// the repeat while multi-key chunks still hold one open chunk.
const DURING_PLAN: CapPlan = CapPlan {
  pre: &[CAP],
  during: &[CAP, CAP],
  post: &[CAP],
};
const ZERO_PLAN: CapPlan = CapPlan {
  pre: &[0],
  during: &[],
  post: &[],
};

fn assert_invalid<T>(res: Result<T, FormatErr>, what: &str) {
  match res {
    Err(FormatErr::InvalidBlock(_)) => {}
    Ok(_) => panic!("{what}: expected InvalidBlock, got Ok"),
    Err(other) => panic!("{what}: expected InvalidBlock, got {other:?}"),
  }
}

fn new_filter(chunk_keys: usize, cap: u8) -> Result<SstFilterBuilder, FormatErr> {
  Ok(
    SstFilterBuilder::new(FilterPolicy::default())?
      .with_chunk_keys(chunk_keys)
      .with_range_max_len(cap),
  )
}

fn plan_filter(chunk_keys: usize, plan: &CapPlan) -> Result<SstFilter, FormatErr> {
  let mut b = SstFilterBuilder::new(FilterPolicy::default())?.with_chunk_keys(chunk_keys);
  for &cap in plan.pre {
    b = b.with_range_max_len(cap);
  }
  for (idx, &key) in KEY_LI.iter().enumerate() {
    if idx != 0 {
      for &cap in plan.during {
        b = b.with_range_max_len(cap);
      }
    }
    b.push_key(key)?;
  }
  for &cap in plan.post {
    b = b.with_range_max_len(cap);
  }
  b.finish()
}

/// Returns the SST filter frame bytes paired with the full SST object bytes.
fn plan_table(chunk_keys: usize, plan: &CapPlan) -> Result<(Vec<u8>, Vec<u8>), FormatErr> {
  let mut table = SstBuilder::default().with_filter_chunk_keys(chunk_keys);
  for &cap in plan.pre {
    table = table.with_range_digest_max_len(cap);
  }
  for (idx, &key) in KEY_LI.iter().enumerate() {
    if idx != 0 {
      for &cap in plan.during {
        table = table.with_range_digest_max_len(cap);
      }
    }
    table.push(key, EntryKind::Put, VALUE)?;
  }
  for &cap in plan.post {
    table = table.with_range_digest_max_len(cap);
  }
  let built = table.finish()?;
  let off = built.footer.filter_off as usize;
  let end = off + built.footer.filter_len as usize;
  Ok((built.bytes[off..end].to_vec(), built.bytes))
}

fn plan_stream(chunk_keys: usize, plan: &CapPlan) -> Result<Vec<u8>, FormatErr> {
  let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_filter_chunk_keys(chunk_keys);
  for &cap in plan.pre {
    stream = stream.with_range_digest_max_len(cap);
  }
  for (idx, &key) in KEY_LI.iter().enumerate() {
    if idx != 0 {
      for &cap in plan.during {
        stream = stream.with_range_digest_max_len(cap);
      }
    }
    assert!(stream.push(key, EntryKind::Put, VALUE)?.is_none());
  }
  for &cap in plan.post {
    stream = stream.with_range_digest_max_len(cap);
  }
  Ok(stream.finish()?.filter_bytes)
}

/// Lookup surface shared by owned filters and borrowed wire views.
trait Probe {
  fn may_contain(&self, key: &[u8]) -> bool;
  fn may_contain_prefix(&self, prefix: &[u8]) -> bool;
  fn may_contain_prefix_hash(&self, prefix: &[u8], end: &[u8], prefix_hash: u64) -> bool;
  fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool;
}

impl Probe for SstFilter {
  fn may_contain(&self, key: &[u8]) -> bool {
    SstFilter::may_contain(self, key)
  }

  fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
    SstFilter::may_contain_prefix(self, prefix)
  }

  fn may_contain_prefix_hash(&self, prefix: &[u8], end: &[u8], prefix_hash: u64) -> bool {
    SstFilter::may_contain_prefix_hash(self, prefix, end, prefix_hash)
  }

  fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    SstFilter::may_have_range(self, lo, hi)
  }
}

impl Probe for SstFilterRef<'_> {
  fn may_contain(&self, key: &[u8]) -> bool {
    SstFilterRef::may_contain(self, key)
  }

  fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
    SstFilterRef::may_contain_prefix(self, prefix)
  }

  fn may_contain_prefix_hash(&self, prefix: &[u8], end: &[u8], prefix_hash: u64) -> bool {
    SstFilterRef::may_contain_prefix_hash(self, prefix, end, prefix_hash)
  }

  fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    SstFilterRef::may_have_range(self, lo, hi)
  }
}

fn check_decoded_views(raw: &[u8], gap_pruned: bool) -> Result<(), FormatErr> {
  check_view(&SstFilter::decode(raw)?, gap_pruned);
  check_view(&SstFilterRef::decode(raw)?, gap_pruned);
  check_view(&SstFilterRef::from_verified(raw)?, gap_pruned);
  Ok(())
}

/// Checks every lookup class on one view of the three-key [`CAP`] filter.
///
/// `gap_pruned` only holds when no chunk bounds overlap the `(b"ac", b"ba")`
/// gap, because one chunk also records the `b"b"` prefix of key `b"bb"`.
fn check_view(view: &impl Probe, gap_pruned: bool) {
  let present: [&[u8]; 3] = [b"aa", b"ab", b"bb"];
  for key in present {
    assert!(view.may_contain(key));
  }
  let absent: [&[u8]; 2] = [b"00", b"zz"];
  for key in absent {
    assert!(!view.may_contain(key));
  }
  let prefix_li: [&[u8]; 4] = [b"a", b"aa", b"ab", b"bb"];
  for prefix in prefix_li {
    assert!(view.may_contain_prefix(prefix));
  }
  assert!(!view.may_contain_prefix(b"zz"));
  let domain = FilterKeyDomain::FullKey;
  assert!(view.may_contain_prefix_hash(b"aa", b"ab", domain.hash_key(b"aa")));
  assert!(!view.may_contain_prefix_hash(b"zz", b"z{", domain.hash_key(b"zz")));
  let hit_li: [(&[u8], &[u8]); 4] = [
    (b"aa", b"aa"),
    (b"ab", b"ab"),
    (b"aa", b"ab"),
    (b"bb", b"bb"),
  ];
  for (lo, hi) in hit_li {
    assert!(view.may_have_range(lo, hi));
  }
  assert_eq!(view.may_have_range(b"ac", b"ba"), !gap_pruned);
  assert!(!view.may_have_range(b"zz", b"zz"));
}

/// Checks the zero-cap contract: points stay exact, ranges answer conservatively.
fn check_zero_view(view: &impl Probe) {
  let present: [&[u8]; 3] = [b"aa", b"ab", b"bb"];
  for key in present {
    assert!(view.may_contain(key));
  }
  let absent: [&[u8]; 2] = [b"00", b"zz"];
  for key in absent {
    assert!(!view.may_contain(key));
  }
  let prefix_li: [&[u8]; 3] = [b"a", b"aa", b"zz"];
  for prefix in prefix_li {
    assert!(view.may_contain_prefix(prefix));
  }
  let range_li: [(&[u8], &[u8]); 2] = [(b"aa", b"bb"), (b"bb", b"bb")];
  for (lo, hi) in range_li {
    assert!(view.may_have_range(lo, hi));
  }
}

fn check_chunked_view(view: &impl Probe, key_li: &[String]) {
  for key in key_li {
    let bytes = key.as_bytes();
    assert!(view.may_contain(bytes));
    assert!(view.may_have_range(bytes, bytes));
    assert!(view.may_contain_prefix(&bytes[..2]));
  }
  let mut false_positive = 0_usize;
  for i in 0..1000 {
    if view.may_contain_prefix(format!("z{i:03}").as_bytes()) {
      false_positive += 1;
    }
  }
  assert!(
    false_positive <= 100,
    "prefix false positives {false_positive}"
  );
}

#[test]
fn filter_cap_transitions_reject_flushed_and_open_chunks() -> TestResult {
  let domain = FilterKeyDomain::FullKey;
  for chunk_keys in [1, 8] {
    for (before, after) in [(0_u8, 1_u8), (1, 2), (2, 1), (1, 0)] {
      for hashed in [false, true] {
        let mut b = new_filter(chunk_keys, before)?;
        b.push_key(b"aa")?;
        let mut b = b.with_range_max_len(after);
        if hashed {
          assert_invalid(b.push(b"ab", domain.hash_key(b"ab")), "push");
        } else {
          assert_invalid(b.push_key(b"ab"), "push_key");
        }
        assert_invalid(b.finish(), "finish");
      }
    }
  }
  Ok(())
}

#[test]
fn filter_cap_restore_cannot_mask_a_changed_cap() -> TestResult {
  let domain = FilterKeyDomain::FullKey;
  for chunk_keys in [1, 8] {
    for (before, mid, after) in [(2_u8, 1_u8, 2_u8), (1, 0, 1), (2, 0, 1), (2, 0, 2)] {
      for hashed in [false, true] {
        let mut b = new_filter(chunk_keys, before)?;
        b.push_key(b"aa")?;
        let mut b = b.with_range_max_len(mid);
        assert_invalid(b.push_key(b"ab"), "mid push_key");
        let mut b = b.with_range_max_len(after);
        if hashed {
          assert_invalid(b.push(b"ac", domain.hash_key(b"ac")), "restored push");
        } else {
          assert_invalid(b.push_key(b"ac"), "restored push_key");
        }
        assert_invalid(b.finish(), "restored finish");
      }
    }
  }
  Ok(())
}

/// Lowers then restores the cap with no push in between and still rejects.
#[test]
fn filter_consecutive_cap_reverts_without_push_reject() -> TestResult {
  let domain = FilterKeyDomain::FullKey;
  for chunk_keys in [1, 8] {
    for (before, mid, after) in [(2_u8, 1_u8, 2_u8), (1, 0, 1)] {
      for hashed in [false, true] {
        let mut b = new_filter(chunk_keys, before)?;
        b.push_key(b"aa")?;
        let mut b = b.with_range_max_len(mid).with_range_max_len(after);
        if hashed {
          assert_invalid(b.push(b"ab", domain.hash_key(b"ab")), "revert push");
        } else {
          assert_invalid(b.push_key(b"ab"), "revert push_key");
        }
        assert_invalid(b.finish(), "revert finish");
      }
    }
  }
  Ok(())
}

#[test]
fn sst_range_cap_transitions_reject() -> TestResult {
  for chunk_keys in [1, 8] {
    for (before, after) in [(0_u8, 1_u8), (1, 2), (2, 1), (1, 0)] {
      let mut table = SstBuilder::default()
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      table.push(b"aa", EntryKind::Put, VALUE)?;
      let mut table = table.with_range_digest_max_len(after);
      assert_invalid(table.push(b"ab", EntryKind::Put, VALUE), "table push");
      assert_invalid(table.finish(), "table finish");

      let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      assert!(stream.push(b"aa", EntryKind::Put, VALUE)?.is_none());
      let mut stream = stream.with_range_digest_max_len(after);
      assert_invalid(stream.push(b"ab", EntryKind::Put, VALUE), "stream push");
      assert_invalid(stream.finish(), "stream finish");
    }
  }
  Ok(())
}

#[test]
fn sst_range_cap_restore_cannot_mask_a_changed_cap() -> TestResult {
  for chunk_keys in [1, 8] {
    for (before, mid, after) in [(2_u8, 1_u8, 2_u8), (1, 0, 1)] {
      let mut table = SstBuilder::default()
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      table.push(b"aa", EntryKind::Put, VALUE)?;
      let mut table = table.with_range_digest_max_len(mid);
      assert_invalid(table.push(b"ab", EntryKind::Put, VALUE), "table drop");
      let mut table = table.with_range_digest_max_len(after);
      assert_invalid(table.push(b"ac", EntryKind::Put, VALUE), "table restore");
      assert_invalid(table.finish(), "table finish");

      let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      assert!(stream.push(b"aa", EntryKind::Put, VALUE)?.is_none());
      let mut stream = stream.with_range_digest_max_len(mid);
      assert_invalid(stream.push(b"ab", EntryKind::Put, VALUE), "stream drop");
      let mut stream = stream.with_range_digest_max_len(after);
      assert_invalid(stream.push(b"ac", EntryKind::Put, VALUE), "stream restore");
      assert_invalid(stream.finish(), "stream finish");
    }
  }
  Ok(())
}

/// The same consecutive revert must reject through both SST builders.
#[test]
fn sst_range_cap_consecutive_reverts_reject() -> TestResult {
  for chunk_keys in [1, 8] {
    for (before, mid, after) in [(2_u8, 1_u8, 2_u8), (1, 0, 1)] {
      let mut table = SstBuilder::default()
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      table.push(b"aa", EntryKind::Put, VALUE)?;
      let mut table = table
        .with_range_digest_max_len(mid)
        .with_range_digest_max_len(after);
      assert_invalid(
        table.push(b"ab", EntryKind::Put, VALUE),
        "table revert push",
      );
      assert_invalid(table.finish(), "table revert finish");

      let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
        .with_filter_chunk_keys(chunk_keys)
        .with_range_digest_max_len(before);
      assert!(stream.push(b"aa", EntryKind::Put, VALUE)?.is_none());
      let mut stream = stream
        .with_range_digest_max_len(mid)
        .with_range_digest_max_len(after);
      assert_invalid(
        stream.push(b"ab", EntryKind::Put, VALUE),
        "stream revert push",
      );
      assert_invalid(stream.finish(), "stream revert finish");
    }
  }
  Ok(())
}

#[test]
fn stream_range_cap_change_after_block_flush_rejects() -> TestResult {
  let full = vec![1_u8; MIN_BLOCK_SIZE];
  for chunk_keys in [1, 8] {
    let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
      .with_filter_chunk_keys(chunk_keys)
      .with_range_digest_max_len(CAP);
    let block = stream.push(b"aa", EntryKind::Put, &full)?;
    assert!(block.is_some());
    let mut stream = stream.with_range_digest_max_len(CAP - 1);
    assert_invalid(stream.push(b"ab", EntryKind::Put, VALUE), "post-block push");
    assert_invalid(stream.finish(), "post-block finish");
  }
  Ok(())
}

/// A cap change after a flushed chunk or data block fails `finish` with no extra push.
#[test]
fn cap_change_after_chunk_flush_rejects_direct_finish() -> TestResult {
  let full = vec![1_u8; MIN_BLOCK_SIZE];
  for chunk_keys in [1, 8] {
    let mut b = new_filter(chunk_keys, CAP)?;
    b.push_key(b"aa")?;
    assert_invalid(b.with_range_max_len(CAP - 1).finish(), "filter finish");

    let mut table = SstBuilder::default()
      .with_filter_chunk_keys(chunk_keys)
      .with_range_digest_max_len(CAP);
    table.push(b"aa", EntryKind::Put, VALUE)?;
    assert_invalid(
      table.with_range_digest_max_len(CAP - 1).finish(),
      "table finish",
    );

    let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE)
      .with_filter_chunk_keys(chunk_keys)
      .with_range_digest_max_len(CAP);
    assert!(stream.push(b"aa", EntryKind::Put, VALUE)?.is_none());
    assert_invalid(
      stream.with_range_digest_max_len(CAP - 1).finish(),
      "stream finish",
    );

    let mut flushed = SstStreamBuilder::new(MIN_BLOCK_SIZE)
      .with_filter_chunk_keys(chunk_keys)
      .with_range_digest_max_len(CAP);
    assert!(flushed.push(b"aa", EntryKind::Put, &full)?.is_some());
    assert_invalid(
      flushed.with_range_digest_max_len(CAP - 1).finish(),
      "stream post-block finish",
    );
  }
  Ok(())
}

fn omitted_builder(
  chunk_keys: usize,
  policy: FilterPolicy,
  small_omit: bool,
) -> Result<SstFilterBuilder, FormatErr> {
  Ok(
    SstFilterBuilder::new(policy)?
      .with_chunk_keys(chunk_keys)
      .with_small_sst_omit(small_omit)
      .with_range_max_len(CAP),
  )
}

/// Omitted filter paths reject a changed cap while repeated same-cap settings stay usable.
#[test]
fn omitted_filter_paths_still_reject_a_changed_cap() -> TestResult {
  for chunk_keys in [1, 8] {
    for (policy, small_omit) in [(FilterPolicy::Omit, false), (FilterPolicy::default(), true)] {
      let mut b = omitted_builder(chunk_keys, policy, small_omit)?;
      b.push_key(b"aa")?;
      assert_invalid(
        b.with_range_max_len(CAP - 1).push_key(b"ab"),
        "omitted push",
      );
      let mut b = omitted_builder(chunk_keys, policy, small_omit)?;
      b.push_key(b"aa")?;
      assert_invalid(b.with_range_max_len(CAP - 1).finish(), "omitted finish");

      let mut b = omitted_builder(chunk_keys, policy, small_omit)?;
      b.push_key(b"aa")?;
      let filter = b.with_range_max_len(CAP).with_range_max_len(CAP).finish()?;
      if matches!(policy, FilterPolicy::Omit) || (small_omit && chunk_keys > 1) {
        assert!(filter.is_omitted(), "expected omitted filter");
        assert!(filter.may_contain(b"zz"));
        assert!(filter.may_have_range(b"aa", b"zz"));
      }
    }
  }
  Ok(())
}

#[test]
fn accepted_cap_completions_keep_wire_bytes_and_views() -> TestResult {
  for chunk_keys in [1, 8] {
    let base_filter = plan_filter(chunk_keys, &FIXED_PLAN)?;
    let base_raw = base_filter.encode()?;
    let (base_table_filter, base_table_bytes) = plan_table(chunk_keys, &FIXED_PLAN)?;
    let base_stream_raw = plan_stream(chunk_keys, &FIXED_PLAN)?;
    // A single chunk also records `b"b"` for key `b"bb"`, so only chunked
    // filters prune the interior gap.
    let gap_pruned = chunk_keys == 1;
    for plan in [&PRE_KEY_PLAN, &MID_BUILD_PLAN, &DURING_PLAN] {
      let filter = plan_filter(chunk_keys, plan)?;
      let raw = filter.encode()?;
      assert_eq!(raw, base_raw);
      check_view(&filter, gap_pruned);
      check_decoded_views(&raw, gap_pruned)?;

      let (table_filter, table_bytes) = plan_table(chunk_keys, plan)?;
      assert_eq!(table_filter, base_table_filter);
      assert_eq!(table_bytes, base_table_bytes);
      check_decoded_views(&table_filter, gap_pruned)?;

      let stream_raw = plan_stream(chunk_keys, plan)?;
      assert_eq!(stream_raw, base_stream_raw);
      check_decoded_views(&stream_raw, gap_pruned)?;
    }
  }
  Ok(())
}

#[test]
fn zero_cap_keeps_points_exact_and_ranges_conservative() -> TestResult {
  for chunk_keys in [1, 8] {
    let filter = plan_filter(chunk_keys, &ZERO_PLAN)?;
    let raw = filter.encode()?;
    let (table_filter, _) = plan_table(chunk_keys, &ZERO_PLAN)?;
    let stream_raw = plan_stream(chunk_keys, &ZERO_PLAN)?;
    check_zero_view(&filter);
    for bytes in [
      raw.as_slice(),
      table_filter.as_slice(),
      stream_raw.as_slice(),
    ] {
      check_zero_view(&SstFilter::decode(bytes)?);
      check_zero_view(&SstFilterRef::decode(bytes)?);
      check_zero_view(&SstFilterRef::from_verified(bytes)?);
    }
  }
  Ok(())
}

#[test]
fn multi_chunk_keys_and_disjoint_prefixes_stay_ordered() -> TestResult {
  let mut b = SstFilterBuilder::new(FilterPolicy::default())?
    .with_chunk_keys(64)
    .with_range_max_len(CAP);
  let key_li: Vec<String> = (0..256).map(|i| format!("k:{i:04}")).collect();
  for key in &key_li {
    b.push_key(key.as_bytes())?;
  }
  let filter = b.finish()?;
  assert_eq!(filter.chunk_cnt(), 4);
  let raw = filter.encode()?;
  let owned = SstFilter::decode(&raw)?;
  let view = SstFilterRef::decode(&raw)?;
  let verified = SstFilterRef::from_verified(&raw)?;
  assert_eq!(owned.chunk_cnt(), 4);
  assert_eq!(view.chunk_cnt(), 4);
  assert_eq!(verified.chunk_cnt(), 4);
  check_chunked_view(&filter, &key_li);
  check_chunked_view(&owned, &key_li);
  check_chunked_view(&view, &key_li);
  check_chunked_view(&verified, &key_li);
  Ok(())
}
