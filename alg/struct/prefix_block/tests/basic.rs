use prefix_block::{
  BlockBuilder, BlockRef, DEFAULT_RESTART_INTERVAL, Error, common_prefix_len,
  common_prefix_len_scalar,
};

const FOOTER_LEN: usize = 24;

fn tenant_pair(idx: usize) -> (Vec<u8>, Vec<u8>) {
  let tenant = idx / 100;
  let key = format!(
    "org/region-us-west-2/tenant-{tenant:04}/bucket-prod-media/2026/12/22/shard-00/item-{idx:06}.obj"
  );
  let val = format!("v:{idx}:size={}", 1024 + (idx * 37) % 8192);
  (key.into_bytes(), val.into_bytes())
}

#[test]
fn empty_block_roundtrip() {
  let builder = BlockBuilder::new();
  assert!(builder.is_empty());
  assert_eq!(builder.len(), 0);
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw).expect("empty block valid");
  assert!(view.is_empty());
  assert_eq!(view.len(), 0);
  assert_eq!(view.restart_interval(), DEFAULT_RESTART_INTERVAL);
  assert_eq!(view.get(b"any"), None);

  let mut cursor = view.iter();
  assert!(!cursor.valid());
  assert_eq!(cursor.key(), None);
  assert_eq!(cursor.val(), None);
  assert!(!cursor.advance());
  assert!(!cursor.prev());
  cursor.seek_to_first();
  assert!(!cursor.valid());
  cursor.seek_to_last();
  assert!(!cursor.valid());

  let seek_cur = view.seek(b"any");
  assert!(!seek_cur.valid());
}

#[test]
fn single_entry_roundtrip() {
  let mut builder = BlockBuilder::with_restart_interval(0);
  builder.push(b"alpha", b"123").expect("push");
  assert_eq!(builder.len(), 1);
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw).expect("decode");
  assert_eq!(view.len(), 1);
  assert_eq!(view.restart_interval(), 1);
  assert_eq!(view.get(b"alpha"), Some(b"123".as_slice()));
  assert_eq!(view.get(b"alph"), None);
  assert_eq!(view.get(b"alpha0"), None);
  assert_eq!(view.get(b"a"), None);
  assert_eq!(view.get(b"z"), None);

  let mut cur = view.seek(b"");
  assert!(cur.valid());
  assert_eq!(cur.key(), Some(b"alpha".as_slice()));
  assert_eq!(cur.val(), Some(b"123".as_slice()));
  assert!(!cur.prev());
  assert!(!cur.valid());

  cur.seek_to_last();
  assert!(cur.valid());
  assert_eq!(cur.key(), Some(b"alpha".as_slice()));
  assert!(!cur.advance());
  assert!(!cur.valid());
}

#[test]
fn rejects_duplicate_and_out_of_order() {
  let mut builder = BlockBuilder::new();
  builder.push(b"b", b"1").expect("first");
  assert_eq!(builder.push(b"b", b"2"), Err(Error::NotSorted));
  assert_eq!(builder.push(b"a", b"0"), Err(Error::NotSorted));
  assert_eq!(builder.len(), 1);
  builder.push(b"ba", b"3").expect("strictly greater");
  assert_eq!(builder.len(), 2);

  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw).expect("valid");
  assert_eq!(view.get(b"b"), Some(b"1".as_slice()));
  assert_eq!(view.get(b"ba"), Some(b"3".as_slice()));
}

#[test]
fn shared_prefix_compression_ratio() {
  let mut builder = BlockBuilder::new();
  let mut raw_size = 0usize;
  let mut pair_li = Vec::with_capacity(512);
  for idx in 0..512 {
    let (k, v) = tenant_pair(idx);
    raw_size += k.len() + v.len();
    builder.push(&k, &v).expect("push");
    pair_li.push((k, v));
  }
  let encoded = builder.finish().expect("valid restart layout");
  assert!(
    encoded.len() * 3 < raw_size,
    "expected strong prefix compression: encoded={} raw={raw_size}",
    encoded.len()
  );

  let view = BlockRef::from_bytes(&encoded).expect("decode");
  for (k, v) in &pair_li {
    assert_eq!(view.get(k), Some(v.as_slice()));
  }
}

#[test]
fn restart_interval_boundaries_and_cursor_equivalence() {
  let interval_li = [1u16, 2, 15, 16, 17, 32, 1000];
  let pair_li: Vec<(Vec<u8>, Vec<u8>)> = (0..130).map(tenant_pair).collect();

  for &interval in &interval_li {
    let mut builder = BlockBuilder::with_restart_interval(interval);
    for (k, v) in &pair_li {
      builder.push(k, v).expect("push");
    }
    let mut raw = b"prefix-pad".to_vec();
    let start = raw.len();
    builder.finish_into(&mut raw).expect("valid restart layout");
    let view = BlockRef::from_bytes(&raw[start..]).expect("decode");
    assert_eq!(view.len(), pair_li.len());
    assert_eq!(view.restart_interval(), interval);

    // Every hit and near-miss lookup.
    for (k, v) in &pair_li {
      assert_eq!(view.get(k), Some(v.as_slice()));
      let mut miss = k.clone();
      miss.push(b'!');
      assert_eq!(view.get(&miss), None);
    }
    assert_eq!(view.get(b""), None);
    assert_eq!(view.get(b"zzz"), None);

    // Full forward traversal.
    let mut fwd = Vec::with_capacity(pair_li.len());
    let mut cur = view.iter();
    while cur.valid() {
      fwd.push((cur.key().unwrap().to_vec(), cur.val().unwrap().to_vec()));
      cur.advance();
    }
    assert_eq!(fwd, pair_li);

    // Full reverse traversal.
    let mut rev = Vec::with_capacity(pair_li.len());
    cur.seek_to_last();
    while cur.valid() {
      rev.push((cur.key().unwrap().to_vec(), cur.val().unwrap().to_vec()));
      cur.prev();
    }
    rev.reverse();
    assert_eq!(rev, pair_li);

    // Seek before first, exact, between, and after last.
    let before = view.seek(b"000");
    assert_eq!(before.key(), Some(pair_li[0].0.as_slice()));

    for (idx, (k, v)) in pair_li.iter().enumerate() {
      let exact = view.seek(k);
      assert_eq!(exact.key(), Some(k.as_slice()));
      assert_eq!(exact.val(), Some(v.as_slice()));

      let mut between = k.clone();
      between.push(b'a');
      let next = view.seek(&between);
      if idx + 1 < pair_li.len() {
        assert_eq!(next.key(), Some(pair_li[idx + 1].0.as_slice()));
      } else {
        assert!(!next.valid());
      }
    }

    let after = view.seek(b"zzzzzzzz");
    assert!(!after.valid());
  }
}

#[test]
fn corrupted_and_truncated_inputs_never_panic() {
  let mut builder = BlockBuilder::with_restart_interval(4);
  for idx in 0..20 {
    let (k, v) = tenant_pair(idx);
    builder.push(&k, &v).expect("push");
  }
  let valid = builder.finish().expect("valid restart layout");

  // Truncate at every prefix length.
  for cut in 0..valid.len() {
    assert!(BlockRef::from_bytes(&valid[..cut]).is_err());
  }

  // Trailing byte after footer shifts magic and is rejected.
  let mut trailing = valid.clone();
  trailing.push(0);
  assert_eq!(
    BlockRef::from_bytes(&trailing).unwrap_err(),
    Error::InvalidFormat
  );

  let footer_start = valid.len() - FOOTER_LEN;

  // Extra byte inside body (with valid footer intact) is rejected as invalid layout.
  let mut extra_body = Vec::with_capacity(valid.len() + 1);
  extra_body.extend_from_slice(&valid[..footer_start]);
  extra_body.push(0);
  extra_body.extend_from_slice(&valid[footer_start..]);
  assert_eq!(
    BlockRef::from_bytes(&extra_body).unwrap_err(),
    Error::InvalidLayout
  );

  // Bad magic.
  let mut bad_magic = valid.clone();
  bad_magic[footer_start] ^= 0xff;
  assert_eq!(
    BlockRef::from_bytes(&bad_magic).unwrap_err(),
    Error::InvalidFormat
  );

  // Bad version.
  let mut bad_ver = valid.clone();
  bad_ver[footer_start + 4] = 2;
  assert_eq!(
    BlockRef::from_bytes(&bad_ver).unwrap_err(),
    Error::InvalidFormat
  );

  // Zero restart interval.
  let mut bad_interval = valid.clone();
  bad_interval[footer_start + 6] = 0;
  bad_interval[footer_start + 7] = 0;
  assert_eq!(
    BlockRef::from_bytes(&bad_interval).unwrap_err(),
    Error::InvalidLayout
  );

  // Non-zero reserved flags.
  let mut bad_flags = valid.clone();
  bad_flags[footer_start + 20] = 1;
  assert_eq!(
    BlockRef::from_bytes(&bad_flags).unwrap_err(),
    Error::InvalidFormat
  );

  // Corrupt entry byte inside data region: from_bytes rejects restart-byte corruption,
  // and even when accepted, get/seek/iter must never panic.
  for pos in 0..footer_start {
    let mut mutated = valid.clone();
    mutated[pos] ^= 0xff;
    if let Ok(view) = BlockRef::from_bytes(&mutated) {
      let _ = view.get(b"org/region-us-west-2/tenant-0000/");
      let mut cur = view.iter();
      let mut step = 0usize;
      while cur.valid() && step < 40 {
        let _ = cur.key();
        let _ = cur.val();
        cur.advance();
        step += 1;
      }
      let mut seek_cur = view.seek(b"org/");
      if seek_cur.valid() {
        let _ = seek_cur.prev();
      }
    }
  }

  // Explicitly corrupt a non-restart varint and shared_len.
  let (k0, v0) = tenant_pair(0);
  let mut bad_shared = valid.clone();
  let entry1_pos = 3 + k0.len() + v0.len();
  bad_shared[entry1_pos] = 0x7f; // shared_len larger than prev_key length
  if let Ok(view) = BlockRef::from_bytes(&bad_shared) {
    let (k1, _) = tenant_pair(1);
    assert_eq!(view.get(&k1), None);
    let mut cur = view.iter();
    assert!(cur.valid());
    assert!(!cur.advance());
  }

  // Corrupt non-restart varint continuation to end-of-block.
  let mut bad_varint = valid.clone();
  bad_varint[entry1_pos] = 0x81;
  if let Ok(view) = BlockRef::from_bytes(&bad_varint) {
    let (k1, _) = tenant_pair(1);
    assert_eq!(view.get(&k1), None);
    let mut cur = view.iter();
    assert!(cur.valid());
    assert!(!cur.advance());
  }
}

#[test]
fn empty_key_and_prefix_edge_cases() {
  let key_li: [&[u8]; 6] = [b"", b"a", b"aa", b"aaa", b"aab", b"b"];
  let mut builder = BlockBuilder::with_restart_interval(3);
  for (idx, k) in key_li.iter().enumerate() {
    builder.push(k, &[idx as u8]).expect("push");
  }
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw).expect("decode");
  for (idx, k) in key_li.iter().enumerate() {
    assert_eq!(view.get(k), Some([idx as u8].as_slice()));
  }
  assert_eq!(view.get(b"aaaa"), None);
  let mut cur = view.seek(b"a");
  assert_eq!(cur.key(), Some(b"a".as_slice()));
  assert!(cur.prev());
  assert_eq!(cur.key(), Some(b"".as_slice()));
}

#[test]
fn common_prefix_len_simd_scalar_parity() {
  let mut base = vec![0u8; 512];
  for (i, b) in base.iter_mut().enumerate() {
    *b = ((i * 73 + 19) & 0xff) as u8;
  }

  for len in 0..=512 {
    let a = &base[..len];
    assert_eq!(common_prefix_len(a, a), common_prefix_len_scalar(a, a));
    assert_eq!(common_prefix_len(a, a), len);

    for diff in [
      0usize, 1, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 127, 255, 511,
    ] {
      if diff >= len {
        continue;
      }
      let mut b = a.to_vec();
      b[diff] ^= 0x01;
      let simd = common_prefix_len(a, &b);
      let scalar = common_prefix_len_scalar(a, &b);
      assert_eq!(simd, scalar, "len={len} diff={diff}");
      assert_eq!(simd, diff, "len={len} diff={diff}");
    }

    if len > 0 {
      let short = &a[..len - 1];
      assert_eq!(
        common_prefix_len(a, short),
        common_prefix_len_scalar(a, short)
      );
      assert_eq!(
        common_prefix_len(short, a),
        common_prefix_len_scalar(short, a)
      );
    }
  }
}

#[test]
fn owned_block_round_trip_and_invalid_layout() {
  use prefix_block::Block;

  let mut builder = BlockBuilder::with_restart_interval(4);
  for idx in 0..24 {
    let (k, v) = tenant_pair(idx);
    builder.push(&k, &v).expect("push");
  }
  let raw = builder.finish().expect("valid restart layout");
  let owned = Block::from_bytes(raw.clone().into_boxed_slice()).expect("owned decode");
  assert_eq!(owned.len(), 24);
  assert!(!owned.is_empty());
  assert_eq!(owned.restart_interval(), 4);
  assert_eq!(owned.as_bytes(), raw.as_slice());

  for idx in 0..24 {
    let (k, v) = tenant_pair(idx);
    assert_eq!(owned.get(&k), Some(v.as_slice()));
  }
  assert_eq!(owned.get(b"missing"), None);

  let mut cur = owned.iter();
  let mut seen = 0usize;
  while cur.valid() {
    let (k, v) = tenant_pair(seen);
    assert_eq!(cur.key(), Some(k.as_slice()));
    assert_eq!(cur.val(), Some(v.as_slice()));
    seen += 1;
    cur.advance();
  }
  assert_eq!(seen, 24);

  let empty_raw = BlockBuilder::new().finish().expect("valid restart layout");
  let empty = Block::from_bytes(empty_raw.into_boxed_slice()).expect("empty owned");
  assert!(empty.is_empty());
  assert_eq!(empty.get(b"a"), None);

  assert!(Block::from_bytes(vec![0u8; 3].into_boxed_slice()).is_err());
}

#[test]
fn lower_bound_zero_alloc_matches_seek_across_group_boundaries() {
  use prefix_block::BlockRef;

  let mut builder = BlockBuilder::with_restart_interval(4);
  for i in 0..20usize {
    let k = format!("tenant/0001/row_{:04}", i * 2 + 1).into_bytes();
    let v = vec![i as u8];
    builder.push(&k, &v).unwrap();
  }
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw).unwrap();

  // Before first entry -> returns entry 0.
  assert_eq!(view.lower_bound(b"tenant/0001/row_0000"), Some(&[0u8][..]));
  // Exact match on restart boundary (idx=4 -> row_0009), middle (idx=3 -> row_0007), group end (idx=7 -> row_0015).
  assert_eq!(view.lower_bound(b"tenant/0001/row_0009"), Some(&[4u8][..]));
  assert_eq!(view.lower_bound(b"tenant/0001/row_0007"), Some(&[3u8][..]));
  assert_eq!(view.lower_bound(b"tenant/0001/row_0015"), Some(&[7u8][..]));
  // Gap between group end (row_0007) and next restart (row_0009) -> crosses group boundary.
  assert_eq!(view.lower_bound(b"tenant/0001/row_0008"), Some(&[4u8][..]));
  // Key shares prefix with last group entry row_0039 -> prefix match gap.
  assert_eq!(view.lower_bound(b"tenant/0001/row_0038"), Some(&[19u8][..]));
  // Past last entry -> None.
  assert_eq!(view.lower_bound(b"tenant/0001/row_0040"), None);
  // Empty block -> None.
  let empty_raw = BlockBuilder::new().finish().expect("valid restart layout");
  let empty = BlockRef::from_bytes(&empty_raw).unwrap();
  assert_eq!(empty.lower_bound(b"a"), None);
}

#[test]
fn jumbo_elias_fano_block_roundtrip() {
  let mut builder = BlockBuilder::with_restart_interval(4);
  let val = vec![b'v'; 120];
  for idx in 0..800usize {
    let key = format!("jumbo/k-{idx:06}");
    builder.push(key.as_bytes(), &val).expect("push");
  }
  let raw = builder.finish().expect("valid restart layout");
  assert!(raw.len() > u16::MAX as usize);
  let view = BlockRef::from_bytes(&raw).expect("decode jumbo block");
  assert_eq!(view.len(), 800);
  for idx in [0usize, 1, 3, 4, 399, 400, 799] {
    let key = format!("jumbo/k-{idx:06}");
    assert_eq!(view.get(key.as_bytes()), Some(val.as_slice()));
    assert_eq!(view.lower_bound(key.as_bytes()), Some(val.as_slice()));
  }
  assert_eq!(view.get(b"jumbo/k-999999"), None);
  let mut cur = view.seek(b"jumbo/k-000400");
  assert_eq!(cur.key(), Some(b"jumbo/k-000400".as_slice()));
  assert!(cur.prev());
  assert_eq!(cur.key(), Some(b"jumbo/k-000399".as_slice()));
}

#[test]
fn large_restart_table_appends_the_same_bytes_as_finish() {
  let mut builder = BlockBuilder::with_restart_interval(1);
  let value = vec![7u8; 4096];
  for i in 0..18u8 {
    builder.push(&[i], &value).expect("ordered keys");
  }
  let block = builder.clone().finish().expect("encode large block");
  let mut output = b"header".to_vec();
  builder
    .finish_into(&mut output)
    .expect("append large block");
  assert_eq!(&output[..6], b"header");
  assert_eq!(&output[6..], block);
  let view = BlockRef::from_bytes(&output[6..]).expect("decode large block");
  assert_eq!(view.get(&[17]), Some(value.as_slice()));
}
