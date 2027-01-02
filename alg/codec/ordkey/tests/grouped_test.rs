use ordkey::{
  Error, GroupedBytesEncoder, decode_bytes_grouped, decode_bytes_grouped_desc,
  encode_bytes_grouped, encode_bytes_grouped_desc, encoded_bytes_grouped_len,
  scan_bytes_grouped_len,
};

#[test]
fn grouped_bytes_zero_dense_payload_bounds_expansion_to_12_5_percent() {
  let zeros = vec![0_u8; 1024];
  let mut out = Vec::new();
  encode_bytes_grouped(&zeros, &mut out);
  assert_eq!(out.len(), encoded_bytes_grouped_len(zeros.len()));
  assert_eq!(out.len(), (1024 / 8 + 1) * 9);
  assert!(out.len() <= zeros.len() + zeros.len() / 8 + 9);

  let (decoded, consumed) = decode_bytes_grouped(&out).unwrap();
  assert_eq!(consumed, out.len());
  assert_eq!(decoded, zeros);
  assert_eq!(scan_bytes_grouped_len(&out), Ok((zeros.len(), out.len())));
}

#[test]
fn grouped_bytes_preserve_order_and_prefix_freeness_across_all_lengths() {
  let samples: &[&[u8]] = &[
    b"",
    b"\x00",
    b"\x00\x00",
    b"\x00\x00\x00\x00\x00\x00\x00",
    b"\x00\x00\x00\x00\x00\x00\x00\x00",
    b"\x00\x00\x00\x00\x00\x00\x00\x00\x00",
    b"\x00\x01",
    b"1234567",
    b"12345678",
    b"12345678\x00",
    b"123456789",
    b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
  ];

  let mut asc_li = Vec::new();
  let mut desc_li = Vec::new();
  for &s in samples {
    let mut asc = Vec::new();
    encode_bytes_grouped(s, &mut asc);
    assert_eq!(asc.len(), encoded_bytes_grouped_len(s.len()));
    assert_eq!(decode_bytes_grouped(&asc), Ok((s.to_vec(), asc.len())));
    asc_li.push(asc);

    let mut desc = Vec::new();
    encode_bytes_grouped_desc(s, &mut desc);
    assert_eq!(desc.len(), encoded_bytes_grouped_len(s.len()));
    assert_eq!(
      decode_bytes_grouped_desc(&desc),
      Ok((s.to_vec(), desc.len()))
    );
    desc_li.push(desc);
  }

  for w in asc_li.windows(2) {
    assert!(w[0] < w[1]);
    assert!(!w[1].starts_with(&w[0]));
  }
  for w in desc_li.windows(2) {
    assert!(w[0] > w[1]);
    assert!(!w[0].starts_with(&w[1]));
  }
}

#[test]
fn grouped_bytes_streaming_matches_oneshot_and_rejects_non_canonical() {
  let payload = b"0123456789abcdef\x00\x00\xff";
  let mut one_shot = Vec::new();
  encode_bytes_grouped(payload, &mut one_shot);

  let mut streamed = Vec::new();
  let mut enc = GroupedBytesEncoder::new(&mut streamed);
  for chunk in payload.chunks(3) {
    enc.write(chunk);
  }
  enc.finish();
  assert_eq!(streamed, one_shot);

  // Non-zero padding byte in final group must be rejected.
  let bad_pad = [b'a', b'b', 0, 0, 0, 0, 0, 1, 249];
  assert_eq!(decode_bytes_grouped(&bad_pad), Err(Error::InvalidEscape));

  // Marker < 247 (pad_count > 8) must be rejected.
  let bad_marker = [0, 0, 0, 0, 0, 0, 0, 0, 246];
  assert_eq!(decode_bytes_grouped(&bad_marker), Err(Error::InvalidEscape));

  // Truncated frame must be rejected.
  assert_eq!(decode_bytes_grouped(&one_shot[..4]), Err(Error::Truncated));
}
