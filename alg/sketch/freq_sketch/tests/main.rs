use freq_sketch::Sketch;
use ihash::hash64;

#[test]
fn independent_rows_and_high_bit() {
  let mut s = Sketch::<2, 64>::default();
  s.add_hash(0, 4);
  for i in 0..64 {
    assert_eq!(s.estimate_hash(1 << i), 0);
  }
  s.add_hash(1 << 63, 9);
  assert_eq!(s.estimate_hash(0), 4);
  assert_eq!(s.estimate_hash(1 << 63), 9);
}

#[test]
fn partitioned_stream_matches_single_pass() {
  let mut left = Sketch::<1024, 4>::default();
  let mut right = Sketch::default();
  let mut all = Sketch::default();
  for i in 0..10000_u64 {
    let key = i.to_le_bytes();
    let part = if i & 1 == 1 { &mut left } else { &mut right };
    part.add(&key, i);
    all.add_hash(hash64(&key), i);
  }
  left.merge(&right);
  assert_eq!(left, all);
  for i in 0..10000_u32 {
    assert!(left.estimate(&u64::from(i).to_le_bytes()) >= i);
  }
}

#[test]
fn saturation_is_not_a_miss() {
  let mut a = Sketch::<64, 4>::default();
  a.add(b"", u64::from(u32::MAX));
  assert_eq!(a.estimate(b""), u32::MAX);
  a.add(b"", 1);
  assert_eq!(a.total(), 1 << 32);
  let mut b = Sketch::default();
  b.add(b"", u64::MAX);
  a.merge(&b);
  assert_eq!(a.estimate(b""), u32::MAX);
  assert_eq!(a.total(), u64::MAX);
}

#[test]
fn weighted_run_matches_unit_update() {
  let mut a = Sketch::<2048, 4>::default();
  let mut b = Sketch::default();
  for i in 0..100_u64 {
    a.add(&i.to_le_bytes(), i);
    for _ in 0..i {
      b.add(&i.to_le_bytes(), 1);
    }
  }
  assert_eq!(a, b);
}

#[test]
fn portable_snapshot() {
  for weight in [0, 1, 255, 256, 65536, 1 << 24, u64::MAX] {
    let mut s = freq_sketch::Sketch::<16, 3>::default();
    s.add(b"a", weight);
    s.add(b"b", 1);
    let mut out = Vec::new();
    s.write(&mut out);
    assert_eq!(Some(&s), freq_sketch::Sketch::read(&out).as_ref());
    for i in 0..out.len() {
      assert!(freq_sketch::Sketch::<16, 3>::read(&out[..i]).is_none());
    }
    out.push(0);
    assert!(freq_sketch::Sketch::<16, 3>::read(&out).is_none());
  }
  let mut out = Vec::new();
  freq_sketch::Sketch::<2, 1>::default().write(&mut out);
  out[0] = 1;
  assert!(freq_sketch::Sketch::<2, 1>::read(&out).is_none());
  out[9] = 4;
  out.push(1);
  assert!(freq_sketch::Sketch::<2, 1>::read(&out).is_none());
}

#[test]
fn thousand_consecutive_keys_and_empty_sketch() {
  let empty = Sketch::<1024, 4>::default();
  assert_eq!(empty.total(), 0);
  assert_eq!(empty.estimate(b""), 0);
  assert_eq!(empty.estimate(&0_u64.to_le_bytes()), 0);

  let mut s = Sketch::<1024, 4>::default();
  for i in 0_u64..1_000 {
    s.add(&i.to_le_bytes(), 1);
  }
  assert_eq!(s.total(), 1_000);
  let mut exact_one = 0usize;
  for i in 0_u64..1_000 {
    let est = s.estimate(&i.to_le_bytes());
    assert!((1..=8).contains(&est), "key {i} unexpected estimate {est}");
    if est == 1 {
      exact_one += 1;
    }
  }
  assert!(
    exact_one >= 800,
    "expected >= 800/1000 keys with exact freq=1, got {exact_one}"
  );
  assert!(s.estimate(&9_999_u64.to_le_bytes()) <= 8);
}
