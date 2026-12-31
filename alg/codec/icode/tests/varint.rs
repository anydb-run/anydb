use icode::{
  Error,
  varint::{
    MAX_VARINT_LEN, decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64, push_var_i64,
    push_var_u64, varint_len, write_var_i64, write_var_u64, zigzag_decode, zigzag_encode,
  },
};

#[test]
fn u64_canonical_roundtrip_stack_slice_vec() {
  let samples = [
    0u64,
    1,
    0x7f,
    0x80,
    0x3fff,
    0x4000,
    (1 << 21) - 1,
    1 << 21,
    u32::MAX as u64,
    1 << 56,
    u64::MAX - 1,
    u64::MAX,
  ];

  let mut stack = [0u8; MAX_VARINT_LEN];
  let mut slice_buf = [0u8; MAX_VARINT_LEN];
  let mut vec_buf = Vec::new();
  let mut expected_offsets = Vec::new();

  for &v in &samples {
    let encoded = encode_var_u64(v, &mut stack);
    assert_eq!(encoded.len(), varint_len(v));
    assert_eq!(decode_var_u64(encoded), Ok((v, encoded.len())));

    // Trailing byte after canonical varint is ignored and exact consumed length is returned.
    let mut with_tail = encoded.to_vec();
    with_tail.push(0xaa);
    assert_eq!(decode_var_u64(&with_tail), Ok((v, encoded.len())));

    let written = write_var_u64(v, &mut slice_buf).unwrap();
    assert_eq!(written, encoded.len());
    assert_eq!(&slice_buf[..written], encoded);

    expected_offsets.push((vec_buf.len(), encoded.len(), v));
    push_var_u64(&mut vec_buf, v);
  }

  for (off, len, v) in expected_offsets {
    assert_eq!(decode_var_u64(&vec_buf[off..]), Ok((v, len)));
  }

  // Exact boundary check on short output slice.
  assert_eq!(write_var_u64(0x80, &mut slice_buf[..1]), Err(Error::Eof));
  assert_eq!(
    write_var_u64(u64::MAX, &mut slice_buf[..9]),
    Err(Error::Eof)
  );
}

#[test]
fn i64_zigzag_roundtrip_stack_slice_vec() {
  let cases: &[(i64, &[u8])] = &[
    (0, &[0x00]),
    (-1, &[0x01]),
    (1, &[0x02]),
    (-2, &[0x03]),
    (63, &[0x7e]),
    (-64, &[0x7f]),
    (64, &[0x80, 0x01]),
    (-65, &[0x81, 0x01]),
  ];

  let mut stack = [0u8; MAX_VARINT_LEN];
  for &(v, wire) in cases {
    let encoded = encode_var_i64(v, &mut stack);
    assert_eq!(encoded, wire);
    assert_eq!(decode_var_i64(encoded), Ok((v, wire.len())));
  }

  let extremes = [
    i64::MIN,
    i64::MIN + 1,
    -1_000_000_007,
    0,
    1_000_000_007,
    i64::MAX - 1,
    i64::MAX,
  ];
  let mut vec_buf = Vec::new();
  let mut slice_buf = [0u8; MAX_VARINT_LEN];
  for &v in &extremes {
    assert_eq!(zigzag_decode(zigzag_encode(v)), v);
    let encoded = encode_var_i64(v, &mut stack);
    assert_eq!(decode_var_i64(encoded), Ok((v, encoded.len())));
    let written = write_var_i64(v, &mut slice_buf).unwrap();
    assert_eq!(&slice_buf[..written], encoded);
    let start = vec_buf.len();
    push_var_i64(&mut vec_buf, v);
    assert_eq!(decode_var_i64(&vec_buf[start..]), Ok((v, encoded.len())));
  }
  assert_eq!(write_var_i64(-65, &mut slice_buf[..1]), Err(Error::Eof));
}

#[test]
fn rejects_truncated_overflow_and_non_canonical_zero_tail() {
  // Truncated inputs return Error::Eof.
  assert_eq!(decode_var_u64(&[]), Err(Error::Eof));
  assert_eq!(decode_var_u64(&[0x80]), Err(Error::Eof));
  assert_eq!(decode_var_u64(&[0xff; 9]), Err(Error::Eof));
  assert_eq!(decode_var_i64(&[0x81]), Err(Error::Eof));

  // Non-canonical multi-byte zero tail encodings must be rejected with Error::BitPattern.
  assert_eq!(decode_var_u64(&[0x80, 0x00]), Err(Error::BitPattern));
  assert_eq!(decode_var_u64(&[0x81, 0x80, 0x00]), Err(Error::BitPattern));
  assert_eq!(decode_var_i64(&[0x80, 0x00]), Err(Error::BitPattern));
  assert_eq!(decode_var_i64(&[0x81, 0x80, 0x00]), Err(Error::BitPattern));

  // 10th byte with zero, >1 value, or continuation bit (>10 bytes) must be rejected.
  let mut tenth_zero = [0x80u8; 10];
  tenth_zero[9] = 0x00;
  assert_eq!(decode_var_u64(&tenth_zero), Err(Error::BitPattern));

  let mut overflow_two = [0xffu8; 10];
  overflow_two[9] = 0x02;
  assert_eq!(decode_var_u64(&overflow_two), Err(Error::BitPattern));

  let eleven_bytes = [0xffu8; 11];
  assert_eq!(decode_var_u64(&eleven_bytes), Err(Error::BitPattern));
}
