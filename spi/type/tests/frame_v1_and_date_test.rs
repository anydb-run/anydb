use anydb_spi_type::{
  ANYFRAME_V1_HDR_LEN, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, decode_date_wire, encode_anyframe_v1,
  encode_date_wire,
};
use anyframe::{
  ANYFRAME_HDR_LEN, Error as AnyFrameError, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame,
  encode_frame,
};

#[test]
fn anyframe_v1_round_trip_and_strict_rejections() {
  let magic = *b"TEST";
  let payload = b"canonical-frame-payload";
  let mut spec = FrameSpec::raw(magic, 1);
  spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
  let encoded = encode_frame(spec, payload).expect("encode");
  let compat_encoded =
    encode_anyframe_v1(magic, 1, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, payload).expect("compat");
  assert_eq!(encoded, compat_encoded);
  assert_eq!(compat_encoded.len(), ANYFRAME_V1_HDR_LEN + payload.len());
  assert_eq!(encoded.len(), ANYFRAME_HDR_LEN + payload.len());
  let decoded =
    decode_frame(&encoded, Some(magic), INCOMPAT_CANONICAL_STRICT, 1024).expect("decode");
  assert_eq!(decoded.hdr.format_ver, 1);
  assert_eq!(decoded.payload, payload);

  // Unknown incompat flag on encode is rejected.
  assert_eq!(
    encode_anyframe_v1(magic, 1, 1 << 7, payload),
    Err(AnyFrameError::UnknownIncompatFlags(1 << 7))
  );

  // Empty and truncated headers are rejected.
  assert_eq!(
    decode_frame(&[], Some(magic), INCOMPAT_CANONICAL_STRICT, 1024),
    Err(AnyFrameError::Truncated)
  );
  assert_eq!(
    decode_frame(
      &encoded[..encoded.len() - 1],
      Some(magic),
      INCOMPAT_CANONICAL_STRICT,
      1024
    ),
    Err(AnyFrameError::Truncated)
  );

  // Trailing byte is rejected.
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert_eq!(
    decode_frame(&trailing, Some(magic), INCOMPAT_CANONICAL_STRICT, 1024),
    Err(AnyFrameError::TrailingBytes)
  );

  // Header bit flip triggers HeaderChecksumMismatch.
  let mut bad_hdr = encoded.clone();
  bad_hdr[0] ^= 0x01;
  assert_eq!(
    decode_frame(&bad_hdr, Some(magic), INCOMPAT_CANONICAL_STRICT, 1024),
    Err(AnyFrameError::HeaderChecksumMismatch)
  );

  // Payload bit flip triggers PayloadChecksumMismatch.
  let mut bad_payload = encoded.clone();
  let last = bad_payload.len() - 1;
  bad_payload[last] ^= 0x01;
  assert_eq!(
    decode_frame(&bad_payload, Some(magic), INCOMPAT_CANONICAL_STRICT, 1024),
    Err(AnyFrameError::PayloadChecksumMismatch)
  );

  // Magic mismatch, unsupported incompat flag, and max_payload_len cap.
  assert_eq!(
    decode_frame(&encoded, Some(*b"OTHR"), INCOMPAT_CANONICAL_STRICT, 1024),
    Err(AnyFrameError::MagicMismatch)
  );
  assert_eq!(
    decode_frame(&encoded, Some(magic), 0, 1024),
    Err(AnyFrameError::UnknownIncompatFlags(
      INCOMPAT_CANONICAL_STRICT
    ))
  );
  assert_eq!(
    decode_frame(
      &encoded,
      Some(magic),
      INCOMPAT_CANONICAL_STRICT,
      payload.len() - 1
    ),
    Err(AnyFrameError::PayloadTooLarge {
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
