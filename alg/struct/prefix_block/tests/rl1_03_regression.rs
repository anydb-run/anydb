use prefix_block::{Block, BlockBuilder, BlockRef, Error};

const FOOTER_LEN: usize = 24;

fn make_entry(idx: usize) -> (Vec<u8>, Vec<u8>) {
  let key = format!("rl1-03/partition-{:02}/item-{idx:06}", idx / 64).into_bytes();
  let val = format!("payload-{idx:06}-{}", "x".repeat(48)).into_bytes();
  (key, val)
}

#[test]
fn jumbo_block_1024_restarts_owned_and_ref_equivalence() {
  let interval = 4u16;
  let count = 4096usize; // 4096 / 4 = 1024 Elias-Fano restart points (> 64 KiB).
  let mut builder = BlockBuilder::with_restart_interval(interval);
  let mut expected = Vec::with_capacity(count);
  for idx in 0..count {
    let (k, v) = make_entry(idx);
    builder.push(&k, &v).expect("push sorted entry");
    expected.push((k, v));
  }
  let raw = builder.finish().expect("valid restart layout");
  assert!(
    raw.len() > u16::MAX as usize,
    "expected >64 KiB block to use Elias-Fano restarts, got {} bytes",
    raw.len()
  );

  let owned = Block::from_bytes(raw.clone().into_boxed_slice()).expect("decode owned block");
  let borrowed = BlockRef::from_bytes(&raw).expect("decode borrowed block");
  assert_eq!(owned.len(), count);
  assert_eq!(owned.restart_interval(), interval);

  // Exercise repeated Block::as_ref() / Block::get() / lower_bound() / seek() queries across restarts.
  for idx in (0..count).step_by(3) {
    let (k, v) = &expected[idx];
    assert_eq!(owned.get(k), Some(v.as_slice()));
    assert_eq!(owned.get(k), borrowed.get(k));
    assert_eq!(owned.lower_bound(k), Some(v.as_slice()));

    let mut gap = k.clone();
    gap.push(b'0');
    assert_eq!(owned.get(&gap), None);
    let want_lb = expected.get(idx + 1).map(|(_, val)| val.as_slice());
    assert_eq!(owned.lower_bound(&gap), want_lb);
    assert_eq!(owned.as_ref().lower_bound(&gap), borrowed.lower_bound(&gap));
  }

  // Before-first and after-last boundary lookups.
  assert_eq!(owned.lower_bound(b"rl1-00"), Some(expected[0].1.as_slice()));
  assert_eq!(owned.lower_bound(b"rl1-99"), None);
  assert_eq!(owned.get(b"rl1-00"), None);

  // Seek to middle restart boundary and walk forward and backward.
  let target_idx = 2048usize; // restart index 512
  let mut cur = owned.seek(&expected[target_idx].0);
  assert!(cur.valid());
  assert_eq!(cur.key(), Some(expected[target_idx].0.as_slice()));
  assert_eq!(cur.val(), Some(expected[target_idx].1.as_slice()));
  assert!(cur.prev());
  assert_eq!(cur.key(), Some(expected[target_idx - 1].0.as_slice()));
  assert!(cur.advance());
  assert_eq!(cur.key(), Some(expected[target_idx].0.as_slice()));

  // Full iterator parity.
  let mut iter = owned.iter();
  let mut seen = 0usize;
  while iter.valid() {
    assert_eq!(iter.key(), Some(expected[seen].0.as_slice()));
    assert_eq!(iter.val(), Some(expected[seen].1.as_slice()));
    seen += 1;
    iter.advance();
  }
  assert_eq!(seen, count);

  // Corrupt Elias-Fano restart table in jumbo block must be rejected at Block::from_bytes
  // and never silently accepted as empty RestartTable.
  let footer_off = raw.len() - FOOTER_LEN;
  let data_len =
    u32::from_le_bytes(raw[footer_off + 12..footer_off + 16].try_into().unwrap()) as usize;
  let mut bad_ef_magic = raw.clone();
  bad_ef_magic[data_len] ^= 0xFF;
  assert_eq!(
    Block::from_bytes(bad_ef_magic.into_boxed_slice()).unwrap_err(),
    Error::InvalidLayout
  );

  let mut bad_ef_body = raw;
  bad_ef_body[footer_off - 9] ^= 0xFF;
  assert_eq!(
    Block::from_bytes(bad_ef_body.into_boxed_slice()).unwrap_err(),
    Error::InvalidLayout
  );
}

#[test]
fn u16_restart_block_owned_roundtrip() {
  let mut builder = BlockBuilder::with_restart_interval(8);
  let mut expected = Vec::new();
  for idx in 0..128usize {
    let k = format!("small/k-{idx:04}").into_bytes();
    let v = format!("v-{idx:04}").into_bytes();
    builder.push(&k, &v).unwrap();
    expected.push((k, v));
  }
  let raw = builder.finish().expect("valid restart layout");
  assert!(raw.len() <= u16::MAX as usize);
  let owned = Block::from_bytes(raw.into_boxed_slice()).unwrap();
  for (k, v) in &expected {
    assert_eq!(owned.get(k), Some(v.as_slice()));
    assert_eq!(owned.lower_bound(k), Some(v.as_slice()));
  }
  assert_eq!(owned.get(b"small/k-9999"), None);
}
