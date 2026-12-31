use prefix_block::{Block, BlockBuilder, BlockRef, Error, ScanState};

const FOOTER_LEN: usize = 24;

fn collect_cursor(view: BlockRef<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
  let mut out = Vec::with_capacity(view.len());
  let mut cur = view.iter();
  while cur.valid() {
    let key = cur.key().expect("valid cursor has key").to_vec();
    let val = cur.val().expect("valid cursor has val").to_vec();
    out.push((key, val));
    cur.advance();
  }
  out
}

fn scan_all_owned(blk: &Block, state: &mut ScanState) -> Vec<(Vec<u8>, Vec<u8>)> {
  blk.start_scan(state);
  let mut out = Vec::with_capacity(blk.len());
  while let Some((k, v)) = blk.next_from(state).unwrap() {
    out.push((k.to_vec(), v.to_vec()));
  }
  assert_eq!(blk.next_from(state), Ok(None));
  out
}

fn scan_all_ref(view: &BlockRef<'_>, state: &mut ScanState) -> Vec<(Vec<u8>, Vec<u8>)> {
  view.start_scan(state);
  let mut out = Vec::with_capacity(view.len());
  while let Some((k, v)) = view.next_from(state).unwrap() {
    out.push((k.to_vec(), v.to_vec()));
  }
  assert_eq!(view.next_from(state), Ok(None));
  out
}

#[test]
fn scan_state_requires_start_scan_and_handles_empty_block() {
  let empty = BlockBuilder::new().finish().expect("valid restart layout");
  let empty_owned = Block::from_bytes(empty.clone().into_boxed_slice()).unwrap();
  let empty_ref = BlockRef::from_bytes(&empty).unwrap();

  let mut single_b = BlockBuilder::with_restart_interval(1);
  single_b.push(b"only-key", b"only-val").unwrap();
  let single_raw = single_b.finish().expect("valid restart layout");
  let single_owned = Block::from_bytes(single_raw.clone().into_boxed_slice()).unwrap();
  let single_ref = BlockRef::from_bytes(&single_raw).unwrap();

  let mut state = ScanState::default();
  assert_eq!(empty_owned.next_from(&mut state), Err(Error::InvalidLayout));
  assert_eq!(empty_ref.next_from(&mut state), Err(Error::InvalidLayout));
  assert_eq!(
    single_owned.next_from(&mut state),
    Err(Error::InvalidLayout)
  );
  assert_eq!(single_ref.next_from(&mut state), Err(Error::InvalidLayout));

  empty_owned.start_scan(&mut state);
  assert_eq!(empty_owned.next_from(&mut state), Ok(None));
  assert_eq!(
    single_owned.next_from(&mut state),
    Err(Error::InvalidLayout)
  );

  empty_ref.start_scan(&mut state);
  assert_eq!(empty_ref.next_from(&mut state), Ok(None));
  assert_eq!(single_ref.next_from(&mut state), Err(Error::InvalidLayout));
}

#[test]
fn scan_state_matches_cursor_across_restarts_intervals_and_single_key() {
  let mut state = ScanState::default();

  for (interval, entries) in [
    (1_u16, vec![(b"solo".to_vec(), Vec::new())]),
    (
      1_u16,
      vec![
        (b"k0".to_vec(), b"v0".to_vec()),
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
      ],
    ),
    (
      2_u16,
      vec![
        (b"a/1".to_vec(), b"1".to_vec()),
        (b"a/2".to_vec(), Vec::new()),
        (b"b/1".to_vec(), b"3".to_vec()),
      ],
    ),
  ] {
    let mut builder = BlockBuilder::with_restart_interval(interval);
    for (k, v) in &entries {
      builder.push(k, v).unwrap();
    }
    let raw = builder.finish().expect("valid restart layout");
    let owned = Block::from_bytes(raw.clone().into_boxed_slice()).unwrap();
    let borrowed = BlockRef::from_bytes(&raw).unwrap();
    let cursor_entries = collect_cursor(borrowed);
    assert_eq!(cursor_entries, entries);
    assert_eq!(scan_all_owned(&owned, &mut state), cursor_entries);
    assert_eq!(scan_all_ref(&borrowed, &mut state), cursor_entries);
  }

  // >64 KiB Elias-Fano restart block with interval=4 and 16.
  for interval in [4_u16, 16_u16] {
    let mut big_b = BlockBuilder::with_restart_interval(interval);
    let mut big_expected = Vec::with_capacity(1200);
    for idx in 0..1200_usize {
      let k = format!("scan/tenant-{:02}/item-{idx:05}", idx / 32).into_bytes();
      let v = if idx % 13 == 0 {
        Vec::new()
      } else {
        format!("val-{idx:05}-{}", "x".repeat(64)).into_bytes()
      };
      big_b.push(&k, &v).unwrap();
      big_expected.push((k, v));
    }
    let big_raw = big_b.finish().expect("valid restart layout");
    assert!(big_raw.len() > u16::MAX as usize);
    let big_owned = Block::from_bytes(big_raw.clone().into_boxed_slice()).unwrap();
    let big_ref = BlockRef::from_bytes(&big_raw).unwrap();

    let cursor_entries = collect_cursor(big_ref);
    assert_eq!(cursor_entries, big_expected);
    assert_eq!(scan_all_owned(&big_owned, &mut state), cursor_entries);
    assert_eq!(scan_all_ref(&big_ref, &mut state), cursor_entries);
  }
}

#[test]
fn scan_state_rejects_bidirectional_count_len_and_interval_mismatch() {
  let mut big_b = BlockBuilder::with_restart_interval(4);
  for idx in 0..64_usize {
    big_b
      .push(
        format!("big/k-{idx:04}").as_bytes(),
        format!("big-val-{idx:04}-padding").as_bytes(),
      )
      .unwrap();
  }
  let big_owned = Block::from_bytes(
    big_b
      .finish()
      .expect("valid restart layout")
      .into_boxed_slice(),
  )
  .unwrap();

  let mut short3_b = BlockBuilder::with_restart_interval(2);
  for (k, v) in [(b"a/1", b"v1"), (b"a/2", b"v2"), (b"b/3", b"v3")] {
    short3_b.push(k, v).unwrap();
  }
  let short3_owned = Block::from_bytes(
    short3_b
      .finish()
      .expect("valid restart layout")
      .into_boxed_slice(),
  )
  .unwrap();

  let mut long3_b = BlockBuilder::with_restart_interval(2);
  for (k, v) in [
    (b"c/0001".as_slice(), b"longer-value-0001".as_slice()),
    (b"c/0002".as_slice(), b"longer-value-0002".as_slice()),
    (b"d/0003".as_slice(), b"longer-value-0003".as_slice()),
  ] {
    long3_b.push(k, v).unwrap();
  }
  let long3_owned = Block::from_bytes(
    long3_b
      .finish()
      .expect("valid restart layout")
      .into_boxed_slice(),
  )
  .unwrap();
  assert_eq!(short3_owned.len(), long3_owned.len());

  let mut state = ScanState::default();

  // big -> small and small -> big mismatches.
  big_owned.start_scan(&mut state);
  assert_eq!(
    short3_owned.next_from(&mut state),
    Err(Error::InvalidLayout)
  );
  assert_eq!(big_owned.next_from(&mut state), Err(Error::InvalidLayout));

  short3_owned.start_scan(&mut state);
  assert_eq!(big_owned.next_from(&mut state), Err(Error::InvalidLayout));

  // Same entry_cnt (3), different data_len in both directions.
  short3_owned.start_scan(&mut state);
  assert_eq!(
    short3_owned.next_from(&mut state).unwrap(),
    Some((b"a/1".as_slice(), b"v1".as_slice()))
  );
  assert_eq!(long3_owned.next_from(&mut state), Err(Error::InvalidLayout));
  assert_eq!(
    short3_owned.next_from(&mut state),
    Err(Error::InvalidLayout)
  );

  long3_owned.start_scan(&mut state);
  assert_eq!(
    long3_owned.next_from(&mut state).unwrap(),
    Some((b"c/0001".as_slice(), b"longer-value-0001".as_slice()))
  );
  assert_eq!(
    short3_owned.next_from(&mut state),
    Err(Error::InvalidLayout)
  );

  // Same entry_cnt (4) and identical data_len, different restart_interval (2 vs 4).
  let iv_entries = [
    (b"a/00".as_slice(), b"v0".as_slice()),
    (b"a/01".as_slice(), b"v1".as_slice()),
    (b"b/00".as_slice(), b"v2".as_slice()),
    (b"b/01".as_slice(), b"v3".as_slice()),
  ];
  let mut iv2_b = BlockBuilder::with_restart_interval(2);
  let mut iv4_b = BlockBuilder::with_restart_interval(4);
  for (k, v) in iv_entries {
    iv2_b.push(k, v).unwrap();
    iv4_b.push(k, v).unwrap();
  }
  let iv2_raw = iv2_b.finish().expect("valid restart layout");
  let iv4_raw = iv4_b.finish().expect("valid restart layout");
  let iv2_data_len = u32::from_le_bytes(
    iv2_raw[iv2_raw.len() - FOOTER_LEN + 12..iv2_raw.len() - FOOTER_LEN + 16]
      .try_into()
      .unwrap(),
  );
  let iv4_data_len = u32::from_le_bytes(
    iv4_raw[iv4_raw.len() - FOOTER_LEN + 12..iv4_raw.len() - FOOTER_LEN + 16]
      .try_into()
      .unwrap(),
  );
  assert_eq!(iv2_data_len, iv4_data_len);
  let iv2_blk = Block::from_bytes(iv2_raw.into_boxed_slice()).unwrap();
  let iv4_blk = Block::from_bytes(iv4_raw.into_boxed_slice()).unwrap();
  assert_eq!(iv2_blk.len(), iv4_blk.len());
  assert_ne!(iv2_blk.restart_interval(), iv4_blk.restart_interval());

  iv2_blk.start_scan(&mut state);
  assert_eq!(
    iv2_blk.next_from(&mut state).unwrap(),
    Some((b"a/00".as_slice(), b"v0".as_slice()))
  );
  assert_eq!(iv4_blk.next_from(&mut state), Err(Error::InvalidLayout));

  iv4_blk.start_scan(&mut state);
  assert_eq!(
    iv4_blk.next_from(&mut state).unwrap(),
    Some((b"a/00".as_slice(), b"v0".as_slice()))
  );
  assert_eq!(iv2_blk.next_from(&mut state), Err(Error::InvalidLayout));
}

#[test]
fn all_read_paths_uniformly_reject_restart_overflow_misalignment_and_trailing_bytes() {
  // 1. Restart entry val_len overflows across restarts[1] while remaining <= data_len.
  let mut over_b = BlockBuilder::with_restart_interval(2);
  let o0_k = b"grp/00".to_vec();
  let o0_v = b"val-00".to_vec();
  let o1_k = b"grp/01".to_vec();
  let o1_v = b"val-01".to_vec();
  let o2_k = b"grp/02".to_vec();
  let o2_v = b"val-02-tail-pad".to_vec();
  over_b.push(&o0_k, &o0_v).unwrap();
  over_b.push(&o1_k, &o1_v).unwrap();
  over_b.push(&o2_k, &o2_v).unwrap();
  let mut over_raw = over_b.finish().expect("valid restart layout");
  let o_data_len = u32::from_le_bytes(
    over_raw[over_raw.len() - FOOTER_LEN + 12..over_raw.len() - FOOTER_LEN + 16]
      .try_into()
      .unwrap(),
  ) as usize;
  let o0_end = 3 + o0_k.len() + o0_v.len();
  let restarts1_off = o0_end + 3 + 1 + o1_v.len();
  assert!(restarts1_off < o_data_len);
  let overflow_val_len = (restarts1_off - 3 - o0_k.len() + 2) as u8;
  assert!(3 + o0_k.len() + overflow_val_len as usize <= o_data_len);
  assert_eq!(over_raw[2], o0_v.len() as u8);
  over_raw[2] = overflow_val_len;

  let over_blk = Block::from_bytes(over_raw.into_boxed_slice()).unwrap();
  let mut st = ScanState::default();
  over_blk.start_scan(&mut st);
  assert_eq!(over_blk.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(over_blk.next_from(&mut st), Err(Error::InvalidLayout));
  assert_eq!(over_blk.get(&o0_k), None);
  assert_eq!(over_blk.lower_bound(&o0_k), None);
  assert!(!over_blk.seek(&o0_k).valid());
  assert!(!over_blk.iter().valid());

  // 2. Non-restart group end stops short of restarts[1] at a 0x00 byte: rejected immediately at entry 1.
  let mut b = BlockBuilder::with_restart_interval(2);
  let e0_k = b"grp/00".to_vec();
  let e0_v = b"val-00".to_vec();
  let e1_k = b"grp/01".to_vec();
  let e1_v = vec![b'a', b'b', b'c', b'd', 0x00, b'f', b'g', b'h'];
  let e2_k = b"grp/02".to_vec();
  let e2_v = b"val-02".to_vec();
  b.push(&e0_k, &e0_v).unwrap();
  b.push(&e1_k, &e1_v).unwrap();
  b.push(&e2_k, &e2_v).unwrap();

  let mut misalign_raw = b.finish().expect("valid restart layout");
  let e0_len = 3 + e0_k.len() + e0_v.len();
  assert_eq!(misalign_raw[e0_len + 2], 8);
  misalign_raw[e0_len + 2] = 4;

  let misalign_blk = Block::from_bytes(misalign_raw.into_boxed_slice()).unwrap();
  let mut cur = misalign_blk.iter();
  assert!(cur.valid());
  assert!(!cur.advance());
  assert!(!cur.valid());
  assert_eq!(misalign_blk.get(&e1_k), None);
  assert_eq!(misalign_blk.lower_bound(&e1_k), None);
  assert!(!misalign_blk.seek(&e1_k).valid());

  misalign_blk.start_scan(&mut st);
  assert_eq!(
    misalign_blk.next_from(&mut st).unwrap(),
    Some((e0_k.as_slice(), e0_v.as_slice()))
  );
  assert_eq!(misalign_blk.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(misalign_blk.next_from(&mut st), Err(Error::InvalidLayout));

  // 3. Single-key block with unconsumed trailing bytes rejected across all 5 read paths.
  let mut single_b = BlockBuilder::with_restart_interval(4);
  single_b.push(b"solo-k", b"abcdef").unwrap();
  let mut trailing_raw = single_b.finish().expect("valid restart layout");
  assert_eq!(trailing_raw[2], 6);
  trailing_raw[2] = 4;
  let trailing_blk = Block::from_bytes(trailing_raw.into_boxed_slice()).unwrap();
  trailing_blk.start_scan(&mut st);
  assert_eq!(trailing_blk.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(trailing_blk.next_from(&mut st), Err(Error::InvalidLayout));
  assert_eq!(trailing_blk.get(b"solo-k"), None);
  assert_eq!(trailing_blk.lower_bound(b"solo-k"), None);
  assert!(!trailing_blk.seek(b"solo-k").valid());
  assert!(!trailing_blk.iter().valid());

  // 4. Restart entry exhausts group_end (`entry0.next_offset == restarts[1]`): all 5 paths reject immediately.
  let mut r_swallow_b = BlockBuilder::with_restart_interval(2);
  r_swallow_b.push(b"grp/00", b"val-00").unwrap();
  r_swallow_b.push(b"grp/01", b"val-01").unwrap();
  r_swallow_b.push(b"grp/02", b"val-02").unwrap();
  let mut r_swallow_raw = r_swallow_b.finish().expect("valid restart layout");
  assert_eq!(r_swallow_raw[2], 6);
  // entry0 header (3B) + "grp/00" (6B) + "val-00" (6B) = 15B; entry1 (10B) ends at 25 == restarts[1].
  // Setting entry0 val_len = 16 gives entry0.next_offset = 3 + 6 + 16 = 25 == restarts[1].
  r_swallow_raw[2] = 16;
  let r_swallow_blk = Block::from_bytes(r_swallow_raw.into_boxed_slice()).unwrap();
  assert_eq!(r_swallow_blk.get(b"grp/00"), None);
  assert_eq!(r_swallow_blk.get(b"grp/01"), None);
  assert_eq!(r_swallow_blk.lower_bound(b"grp/00"), None);
  assert_eq!(r_swallow_blk.lower_bound(b"grp/01"), None);
  assert!(!r_swallow_blk.seek(b"grp/00").valid());
  assert!(!r_swallow_blk.seek(b"grp/01").valid());
  assert!(!r_swallow_blk.iter().valid());
  r_swallow_blk.start_scan(&mut st);
  assert_eq!(r_swallow_blk.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(r_swallow_blk.next_from(&mut st), Err(Error::InvalidLayout));

  // 5. Non-last mid-group entry in interval=3 exhausts group_end (`entry1.next_offset == restarts[1]`):
  // lower_bound must reject instead of skipping to group 1, and iter/scan reject entry1 immediately.
  let mut mid_swallow_b = BlockBuilder::with_restart_interval(3);
  mid_swallow_b.push(b"grp/00", b"val-00").unwrap();
  mid_swallow_b.push(b"grp/01", b"val-01").unwrap();
  mid_swallow_b.push(b"grp/02", b"val-02").unwrap();
  mid_swallow_b.push(b"grp/03", b"val-03").unwrap();
  let mut mid_swallow_raw = mid_swallow_b.finish().expect("valid restart layout");
  let e0_size = 3 + 6 + 6;
  // entry1 at offset 15: header(3B) + suffix("1", 1B) + val("val-01", 6B) = 10B; entry2 = 10B -> restarts[1]=35.
  // Setting entry1 val_len = 16 gives entry1.next_offset = 15 + 3 + 1 + 16 = 35 == restarts[1].
  assert_eq!(mid_swallow_raw[e0_size + 2], 6);
  mid_swallow_raw[e0_size + 2] = 16;
  let mid_swallow_blk = Block::from_bytes(mid_swallow_raw.into_boxed_slice()).unwrap();
  assert_eq!(mid_swallow_blk.get(b"grp/01"), None);
  assert_eq!(mid_swallow_blk.get(b"grp/02"), None);
  assert_eq!(mid_swallow_blk.lower_bound(b"grp/01"), None);
  assert_eq!(mid_swallow_blk.lower_bound(b"grp/02"), None);
  assert!(!mid_swallow_blk.seek(b"grp/01").valid());
  assert!(!mid_swallow_blk.seek(b"grp/02").valid());
  let mut mid_cur = mid_swallow_blk.iter();
  assert!(mid_cur.valid());
  assert!(!mid_cur.advance());
  assert!(!mid_cur.valid());
  mid_swallow_blk.start_scan(&mut st);
  assert_eq!(
    mid_swallow_blk.next_from(&mut st).unwrap(),
    Some((b"grp/00".as_slice(), b"val-00".as_slice()))
  );
  assert_eq!(mid_swallow_blk.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(
    mid_swallow_blk.next_from(&mut st),
    Err(Error::InvalidLayout)
  );

  // Clean start_scan recovers from prior error state.
  let mut ok_b = BlockBuilder::new();
  ok_b.push(b"ok", b"yes").unwrap();
  let ok_blk = Block::from_bytes(
    ok_b
      .finish()
      .expect("valid restart layout")
      .into_boxed_slice(),
  )
  .unwrap();
  ok_blk.start_scan(&mut st);
  assert_eq!(
    ok_blk.next_from(&mut st).unwrap(),
    Some((b"ok".as_slice(), b"yes".as_slice()))
  );
  assert_eq!(ok_blk.next_from(&mut st), Ok(None));
}

#[test]
fn scan_state_rejects_corrupt_midstream_shared_prefix_and_truncated_span() {
  let mut b = BlockBuilder::with_restart_interval(4);
  b.push(b"prefix/key-0001", b"val-01").unwrap();
  b.push(b"prefix/key-0002", b"val-02").unwrap();
  b.push(b"prefix/key-0003", b"val-03").unwrap();
  let base_raw = b.finish().expect("valid restart layout");
  let footer_off = base_raw.len() - FOOTER_LEN;
  let data_len = u32::from_le_bytes(
    base_raw[footer_off + 12..footer_off + 16]
      .try_into()
      .unwrap(),
  ) as usize;

  let entry1_off = 3 + 15 + 6;
  assert!(entry1_off + 3 < data_len);

  // 1. Corrupt entry 1 shared_len to exceed previous key length (`15`).
  let mut bad_shared = base_raw.clone();
  assert_eq!(bad_shared[entry1_off], 14);
  bad_shared[entry1_off] = 127;
  let blk_shared = Block::from_bytes(bad_shared.into_boxed_slice()).unwrap();
  let mut st = ScanState::default();
  blk_shared.start_scan(&mut st);
  assert_eq!(
    blk_shared.next_from(&mut st).unwrap(),
    Some((b"prefix/key-0001".as_slice(), b"val-01".as_slice()))
  );
  assert_eq!(blk_shared.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(blk_shared.next_from(&mut st), Err(Error::InvalidLayout));

  // 2. Corrupt entry 1 val_len so payload span overflows `data_len`.
  let mut bad_span = base_raw.clone();
  assert_eq!(bad_span[entry1_off + 2], 6);
  bad_span[entry1_off + 2] = 127;
  let blk_span = Block::from_bytes(bad_span.into_boxed_slice()).unwrap();
  blk_span.start_scan(&mut st);
  assert_eq!(
    blk_span.next_from(&mut st).unwrap(),
    Some((b"prefix/key-0001".as_slice(), b"val-01".as_slice()))
  );
  assert_eq!(blk_span.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(blk_span.next_from(&mut st), Err(Error::InvalidLayout));

  // 3. Corrupt entry 2 varint (non-canonical continuation) is rejected by decode_entry/decode_u32.
  let entry2_off = entry1_off + 3 + 1 + 6;
  let mut bad_varint = base_raw;
  bad_varint[entry2_off] = 0x80;
  bad_varint[entry2_off + 1] = 0x00;
  let blk_varint = Block::from_bytes(bad_varint.into_boxed_slice()).unwrap();
  blk_varint.start_scan(&mut st);
  assert_eq!(
    blk_varint.next_from(&mut st).unwrap(),
    Some((b"prefix/key-0001".as_slice(), b"val-01".as_slice()))
  );
  assert_eq!(
    blk_varint.next_from(&mut st).unwrap(),
    Some((b"prefix/key-0002".as_slice(), b"val-02".as_slice()))
  );
  assert_eq!(blk_varint.next_from(&mut st), Err(Error::CorruptEntry));
  assert_eq!(blk_varint.next_from(&mut st), Err(Error::InvalidLayout));
}
