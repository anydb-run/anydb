use byte_b64::{
  Error, decode_ord, decode_ord_u64, encode_ord, encode_ord_u64, pull_ord_u64, push_ord_u64,
};

#[test]
fn b64_ord_preserves_lexicographic_order_and_rejects_malformed() {
  let samples: &[&[u8]] = &[
    b"",
    b"\x00",
    b"\x00\x00",
    b"\x00\x01",
    b"\x01",
    b"abc",
    b"abd",
    b"\xff\xff\xff",
  ];
  let mut encoded: Vec<String> = samples.iter().map(|s| encode_ord(s)).collect();
  for w in encoded.windows(2) {
    assert!(w[0] < w[1], "{} >= {}", w[0], w[1]);
  }
  for (raw, enc) in samples.iter().zip(encoded.drain(..)) {
    assert_eq!(decode_ord(enc.as_bytes()), Ok(raw.to_vec()));
  }
  assert_eq!(decode_ord(b"A"), Err(Error::InvalidLength));
  assert_eq!(decode_ord(b"AA=="), Err(Error::InvalidByte));
}

#[test]
fn ord_u64_boundaries_preserve_order_and_reject_non_canonical() {
  let vals = [
    0_u64,
    1,
    240,
    241,
    2288,
    2289,
    67_824,
    67_825,
    0xFF_FFFF,
    0x100_0000,
    u64::from(u32::MAX),
    u64::MAX - 1,
    u64::MAX,
  ];
  let mut prev: Option<Vec<u8>> = None;
  let mut stream = Vec::new();
  for &v in &vals {
    let mut buf = [0_u8; 9];
    let enc = encode_ord_u64(v, &mut buf);
    assert_eq!(decode_ord_u64(enc), Some((v, enc.len())));
    if let Some(p) = &prev {
      assert!(p.as_slice() < enc, "order failed at {v}");
    }
    prev = Some(enc.to_vec());

    let mut dst = [0_u8; 9];
    let n = push_ord_u64(v, &mut dst).unwrap();
    assert_eq!(&dst[..n], enc);
    stream.extend_from_slice(enc);
  }

  let mut cur = stream.as_slice();
  let mut decoded = Vec::new();
  while !cur.is_empty() {
    decoded.push(pull_ord_u64(&mut cur).unwrap());
  }
  assert_eq!(decoded, vals);

  // Reject overlong / non-canonical encodings (`len=4` with leading zero, or `v <= 67_824`).
  assert_eq!(decode_ord_u64(&[251, 0, 1, 0, 0]), None);
  assert_eq!(decode_ord_u64(&[250, 0, 0, 1]), None);
}
