use ihash::{FNV1A64_OFFSET, fnv1a64, fnv1a64_update};

#[test]
fn fnv1a64_known_vectors() {
  assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
  assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
  assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
}

#[test]
fn fnv1a64_update_matches_prefix_split() {
  let data = b"anydb shared layout fingerprint";
  for split in 0..=data.len() {
    let whole = fnv1a64(data);
    let partial = fnv1a64_update(FNV1A64_OFFSET, &data[..split]);
    assert_eq!(fnv1a64_update(partial, &data[split..]), whole);
  }
}
