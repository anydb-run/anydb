use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, ChecksumAlg, CompAlg, EncAlg, Error, FrameSpec,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_COMPRESSED, INCOMPAT_DETACHED_PAYLOAD, INCOMPAT_ENCRYPTED,
  INCOMPAT_HAS_EXT_HDR, INCOMPAT_HAS_TLV_TAIL, INCOMPAT_KNOWN_MASK, combine_payload_crc,
  decode_frame, decode_header, decode_prefix, encode_frame, encode_frame_into,
};
use crc32c_simd::crc32c;

const MAGIC: [u8; 4] = *b"AMNF";

#[test]
fn header_layout_and_roundtrip_all_flags() {
  let mut spec = FrameSpec::raw(MAGIC, 7);
  spec.comp_alg = CompAlg::Zstd;
  spec.enc_alg = EncAlg::Aes256Gcm;
  spec.ext_hdr_words = 2;
  spec.compat_flags = 0xA55A;
  spec.incompat_flags = INCOMPAT_HAS_TLV_TAIL | INCOMPAT_CANONICAL_STRICT;

  let payload = b"anyframe-v1-header-and-payload-roundtrip";
  let frame = encode_frame(spec, payload).unwrap();
  assert_eq!(frame.len(), ANYFRAME_HDR_LEN + payload.len());

  // Verify exact little-endian wire layout offsets 0..24.
  assert_eq!(&frame[0..4], &MAGIC);
  assert_eq!(u16::from_le_bytes([frame[4], frame[5]]), 7);
  assert_eq!(frame[6], 0x02); // checksum=0 (CRC32C), comp=2 (Zstd)
  assert_eq!(frame[7], (2 << 4) | 1); // ext_words=2, enc=1 (Aes256Gcm)
  assert_eq!(u16::from_le_bytes([frame[8], frame[9]]), 0xA55A);
  let want_incompat = INCOMPAT_COMPRESSED
    | INCOMPAT_ENCRYPTED
    | INCOMPAT_HAS_EXT_HDR
    | INCOMPAT_HAS_TLV_TAIL
    | INCOMPAT_CANONICAL_STRICT;
  assert_eq!(u16::from_le_bytes([frame[10], frame[11]]), want_incompat);
  assert_eq!(
    u32::from_le_bytes([frame[12], frame[13], frame[14], frame[15]]) as usize,
    payload.len()
  );
  assert_eq!(
    u32::from_le_bytes([frame[16], frame[17], frame[18], frame[19]]),
    crc32c(payload)
  );
  assert_eq!(
    u32::from_le_bytes([frame[20], frame[21], frame[22], frame[23]]),
    crc32c(&frame[..20])
  );

  let decoded = decode_frame(&frame, Some(MAGIC), INCOMPAT_KNOWN_MASK, 1024).unwrap();
  assert_eq!(decoded.hdr.magic, MAGIC);
  assert_eq!(decoded.hdr.format_ver, 7);
  assert_eq!(decoded.hdr.checksum_alg(), Ok(ChecksumAlg::Crc32c));
  assert_eq!(decoded.hdr.comp_alg(), Ok(CompAlg::Zstd));
  assert_eq!(decoded.hdr.enc_alg_kind(), Ok(EncAlg::Aes256Gcm));
  assert_eq!(decoded.hdr.ext_hdr_words(), 2);
  assert_eq!(decoded.hdr.compat_flags, 0xA55A);
  assert_eq!(decoded.hdr.incompat_flags, want_incompat);
  assert_eq!(decoded.payload, payload);
}

#[test]
fn o1_header_check_before_payload_and_bitflips() {
  let spec = FrameSpec::raw(MAGIC, 1);
  let payload = b"0123456789abcdef".repeat(8);
  let frame = encode_frame(spec, &payload).unwrap();

  // Single bit flip in every header byte (0..24) must fail O(1) header CRC check first.
  for idx in 0..ANYFRAME_HDR_LEN {
    let mut bad = frame.clone();
    bad[idx] ^= 0x01;
    assert_eq!(
      decode_header(&bad, INCOMPAT_KNOWN_MASK),
      Err(Error::HeaderChecksumMismatch),
      "header byte {idx}"
    );
    assert_eq!(
      decode_frame(&bad, Some(MAGIC), INCOMPAT_KNOWN_MASK, payload.len()),
      Err(Error::HeaderChecksumMismatch),
      "frame header byte {idx}"
    );
  }

  // Torn/forged large payload_len with bad hdr_crc fails HeaderChecksumMismatch BEFORE PayloadTooLarge.
  let mut forged_len = frame[..ANYFRAME_HDR_LEN].to_vec();
  forged_len[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
  assert_eq!(
    decode_frame(&forged_len, Some(MAGIC), 0, 1024),
    Err(Error::HeaderChecksumMismatch)
  );

  // Valid hdr_crc with payload_len > max_payload_len fails PayloadTooLarge BEFORE needing payload bytes.
  let oversized_hdr = AnyFrameHdr::from_spec(spec, 4096, 0x1234_5678)
    .unwrap()
    .encode();
  assert_eq!(
    decode_frame(&oversized_hdr, Some(MAGIC), 0, 1024),
    Err(Error::PayloadTooLarge {
      len: 4096,
      max: 1024,
    })
  );

  // Payload bit flip fails PayloadChecksumMismatch.
  for idx in ANYFRAME_HDR_LEN..frame.len() {
    let mut bad = frame.clone();
    bad[idx] ^= 0x80;
    assert_eq!(
      decode_frame(&bad, Some(MAGIC), 0, payload.len()),
      Err(Error::PayloadChecksumMismatch)
    );
  }

  // Trailing byte and truncation checks.
  let mut with_tail = frame.clone();
  with_tail.push(0);
  assert_eq!(
    decode_frame(&with_tail, Some(MAGIC), 0, 1024),
    Err(Error::TrailingBytes)
  );
  for cut in 0..frame.len() {
    assert!(
      decode_frame(&frame[..cut], Some(MAGIC), 0, 1024).is_err(),
      "cut={cut}"
    );
  }
}

#[test]
fn incompat_flags_rejection_and_compat_flags_tolerance() {
  let mut spec = FrameSpec::raw(MAGIC, 2);
  spec.compat_flags = 0xFFFF;
  spec.comp_alg = CompAlg::Lz4;
  let payload = b"compressed-body";
  let frame = encode_frame(spec, payload).unwrap();

  // Unknown compat_flags are silently ignored while supported INCOMPAT_COMPRESSED passes.
  let ok = decode_frame(&frame, Some(MAGIC), INCOMPAT_COMPRESSED, 1024).unwrap();
  assert_eq!(ok.hdr.compat_flags, 0xFFFF);

  // Reader unaware of INCOMPAT_COMPRESSED rejects strictly.
  assert_eq!(
    decode_frame(&frame, Some(MAGIC), 0, 1024),
    Err(Error::UnknownIncompatFlags(INCOMPAT_COMPRESSED))
  );

  // Undefined incompat bit (bit 6..15) with valid hdr_crc is always rejected even with u16::MAX mask.
  let mut raw_hdr = frame[..ANYFRAME_HDR_LEN].to_vec();
  let bad_incompat = INCOMPAT_COMPRESSED | (1 << 7);
  raw_hdr[10..12].copy_from_slice(&bad_incompat.to_le_bytes());
  let hc = crc32c(&raw_hdr[..20]);
  raw_hdr[20..24].copy_from_slice(&hc.to_le_bytes());
  assert_eq!(
    decode_header(&raw_hdr, u16::MAX),
    Err(Error::UnknownIncompatFlags(1 << 7))
  );

  // Detached header-only frame decodes via decode_header, rejected by inline decode_frame.
  let mut det_spec = FrameSpec::raw(MAGIC, 3);
  det_spec.incompat_flags = INCOMPAT_DETACHED_PAYLOAD;
  let det_hdr = AnyFrameHdr::from_spec(det_spec, 512, crc32c(b"detached"))
    .unwrap()
    .encode();
  let parsed = decode_header(&det_hdr, INCOMPAT_KNOWN_MASK).unwrap();
  assert!(parsed.has_incompat(INCOMPAT_DETACHED_PAYLOAD));
  assert_eq!(
    decode_frame(&det_hdr, Some(MAGIC), INCOMPAT_KNOWN_MASK, 1024),
    Err(Error::DetachedPayload)
  );
}

#[test]
fn prefix_stream_encode_into_and_crc_combine() {
  let f1 = encode_frame(FrameSpec::raw(*b"LOG1", 1), b"first-entry").unwrap();
  let f2 = encode_frame(FrameSpec::raw(*b"LOG2", 2), b"second-entry-longer").unwrap();
  let mut stream = Vec::new();
  stream.extend_from_slice(&f1);
  stream.extend_from_slice(&f2);
  stream.extend_from_slice(b"trailing");

  let (r1, used1) = decode_prefix(&stream, Some(*b"LOG1"), 0, 1024).unwrap();
  assert_eq!(r1.payload, b"first-entry");
  assert_eq!(used1, f1.len());

  let (r2, used2) = decode_prefix(&stream[used1..], Some(*b"LOG2"), 0, 1024).unwrap();
  assert_eq!(r2.payload, b"second-entry-longer");
  assert_eq!(used2, f2.len());
  assert_eq!(&stream[used1 + used2..], b"trailing");

  // encode_frame_into exact capacity and OutputTooSmall guard.
  let mut small = [0_u8; ANYFRAME_HDR_LEN + 4];
  assert_eq!(
    encode_frame_into(FrameSpec::raw(MAGIC, 1), b"12345", &mut small),
    Err(Error::OutputTooSmall)
  );
  let mut exact = [0_u8; ANYFRAME_HDR_LEN + 5];
  let written = encode_frame_into(FrameSpec::raw(MAGIC, 1), b"12345", &mut exact).unwrap();
  assert_eq!(written, exact.len());
  assert_eq!(
    decode_frame(&exact, Some(MAGIC), 0, 64).unwrap().payload,
    b"12345"
  );

  // Zero-copy CRC32C combine matches full payload CRC.
  let p1 = b"chunk-part-one-";
  let p2 = b"chunk-part-two";
  let mut full = Vec::new();
  full.extend_from_slice(p1);
  full.extend_from_slice(p2);
  let combined = combine_payload_crc(crc32c(p1), crc32c(p2), p2.len() as u64);
  let hdr = AnyFrameHdr::for_payload(FrameSpec::raw(MAGIC, 1), &full).unwrap();
  assert_eq!(hdr.payload_crc, combined);
}
