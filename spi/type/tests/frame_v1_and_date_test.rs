use anydb_spi_type::{
  ANYFRAME_V1_HDR_LEN, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, FrameV1Error, decode_anyframe_v1,
  decode_date_wire, encode_anyframe_v1, encode_date_wire,
};

#[test]
fn anyframe_v1_round_trip_and_strict_rejections() {
  let magic = *b"TEST";
  let payload = b"canonical-frame-payload";
  let encoded =
    encode_anyframe_v1(magic, 1, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, payload).expect("encode");
  assert_eq!(encoded.len(), ANYFRAME_V1_HDR_LEN + payload.len());
  let decoded = decode_anyframe_v1(
    &encoded,
    magic,
    1,
    ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
    1024,
  )
  .expect("decode");
  assert_eq!(decoded, payload);

  // Unknown incompat flag on encode is rejected.
  assert_eq!(
    encode_anyframe_v1(magic, 1, 1 << 7, payload),
    Err(FrameV1Error::UnsupportedIncompatFlags(1 << 7))
  );

  // Empty and truncated headers are rejected.
  assert_eq!(
    decode_anyframe_v1(&[], magic, 1, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, 1024),
    Err(FrameV1Error::Truncated)
  );
  assert_eq!(
    decode_anyframe_v1(
      &encoded[..encoded.len() - 1],
      magic,
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::Truncated)
  );

  // Trailing byte is rejected.
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert_eq!(
    decode_anyframe_v1(
      &trailing,
      magic,
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::TrailingBytes)
  );

  // Header bit flip triggers HeaderChecksumMismatch.
  let mut bad_hdr = encoded.clone();
  bad_hdr[0] ^= 0x01;
  assert_eq!(
    decode_anyframe_v1(
      &bad_hdr,
      magic,
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::HeaderChecksumMismatch)
  );

  // Payload bit flip triggers PayloadChecksumMismatch.
  let mut bad_payload = encoded.clone();
  let last = bad_payload.len() - 1;
  bad_payload[last] ^= 0x01;
  assert_eq!(
    decode_anyframe_v1(
      &bad_payload,
      magic,
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::PayloadChecksumMismatch)
  );

  // Magic mismatch, version mismatch, unsupported incompat flag, and max_payload_len cap.
  assert_eq!(
    decode_anyframe_v1(
      &encoded,
      *b"OTHR",
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::MagicMismatch)
  );
  assert_eq!(
    decode_anyframe_v1(
      &encoded,
      magic,
      2,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(FrameV1Error::UnsupportedVersion(1))
  );
  assert_eq!(
    decode_anyframe_v1(&encoded, magic, 1, 0, 1024),
    Err(FrameV1Error::UnsupportedIncompatFlags(
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT
    ))
  );
  assert_eq!(
    decode_anyframe_v1(
      &encoded,
      magic,
      1,
      ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT,
      payload.len() - 1
    ),
    Err(FrameV1Error::PayloadTooLarge {
      len: payload.len() as u32,
      max: payload.len() - 1,
    })
  );
}

#[test]
fn date_wire_promotes_infinities_and_rejects_unpromoted_bounds() {
  assert_eq!(encode_date_wire(i32::MIN), i64::MIN);
  assert_eq!(encode_date_wire(i32::MAX), i64::MAX);
  assert_eq!(encode_date_wire(0), 0);
  assert_eq!(decode_date_wire(i64::MIN), Some(i32::MIN));
  assert_eq!(decode_date_wire(i64::MAX), Some(i32::MAX));
  assert_eq!(decode_date_wire(0), Some(0));
  assert_eq!(decode_date_wire(i64::from(i32::MIN)), None);
  assert_eq!(decode_date_wire(i64::from(i32::MAX)), None);
}
