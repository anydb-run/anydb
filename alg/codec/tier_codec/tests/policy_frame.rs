use std::cell::Cell;

use tier_codec::{
  CODEC_TAG_MASK, CodecError, CodecKind, CodecPolicy, DefaultCodecPolicy, EncodeOpts,
  LocalTierCodec, TierProfile, pack_crc_frame, unpack_crc_frame, with_local_tier_codec,
};

const MAGIC: &[u8] = b"TPF1";
const MAX_FRAME_RAW: usize = 64 * 1024;

fn test_crc(bytes: &[u8]) -> u32 {
  let mut hash = 0x811C_9DC5_u32;
  for &byte in bytes {
    hash ^= u32::from(byte);
    hash = hash.wrapping_mul(0x0100_0193);
  }
  hash
}

fn lcg_random(len: usize) -> Vec<u8> {
  let mut x = 0x9E37_79B9_7F4A_7C15_u64;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    x = x
      .wrapping_mul(6364136223846793005)
      .wrapping_add(1442695040888963407);
    out.push((x >> 56) as u8);
  }
  out
}

fn compressible_payload() -> Vec<u8> {
  b"policy-frame-boundary-payload-0123456789abcdef-".repeat(128)
}

fn frame_crc_ok(frame: &[u8]) -> bool {
  let body_end = frame.len().saturating_sub(4);
  let stored = u32::from_le_bytes([
    frame[body_end],
    frame[body_end + 1],
    frame[body_end + 2],
    frame[body_end + 3],
  ]);
  stored == test_crc(&frame[..body_end])
}

fn assert_raw_frame(frame: &[u8], payload: &[u8]) {
  assert!(frame.starts_with(MAGIC));
  assert_eq!(frame.len(), MAGIC.len() + 1 + payload.len() + 4);
  assert_eq!(frame[MAGIC.len()], CodecKind::Raw.tag());
  assert_eq!(&frame[MAGIC.len() + 1..frame.len() - 4], payload);
  assert!(frame_crc_ok(frame));
}

fn assert_compressed_frame(frame: &[u8], payload: &[u8], want: CodecKind, body_len: usize) {
  assert!(frame.starts_with(MAGIC));
  assert_eq!(frame.len(), MAGIC.len() + 1 + 4 + body_len + 4);
  assert_eq!(frame[MAGIC.len()], want.tag() & CODEC_TAG_MASK);
  let len_off = MAGIC.len() + 1;
  let declared = u32::from_le_bytes([
    frame[len_off],
    frame[len_off + 1],
    frame[len_off + 2],
    frame[len_off + 3],
  ]) as usize;
  assert_eq!(declared, payload.len());
  assert!(frame_crc_ok(frame));
}

/// Policy overriding `max_stored_len` with an exact byte limit to exercise open/closed thresholds.
struct FixedLimitPolicy {
  limit: usize,
  bps: u16,
}

impl FixedLimitPolicy {
  fn new(limit: usize, bps: u16) -> Self {
    Self { limit, bps }
  }
}

impl CodecPolicy for FixedLimitPolicy {
  fn max_stored_len(&self, _raw_len: usize) -> usize {
    self.limit
  }

  fn min_saving_bps(&self) -> u16 {
    self.bps
  }
}

/// Policy wrapper counting how many times `select_codec` is invoked.
struct CountingPolicy<P> {
  inner: P,
  select_calls: Cell<usize>,
}

impl<P> CountingPolicy<P> {
  fn new(inner: P) -> Self {
    Self {
      inner,
      select_calls: Cell::new(0),
    }
  }

  fn select_calls(&self) -> usize {
    self.select_calls.get()
  }

  fn reset(&self) {
    self.select_calls.set(0);
  }
}

impl<P: CodecPolicy> CodecPolicy for CountingPolicy<P> {
  fn select_codec(&self, raw_len: usize, tier: TierProfile) -> CodecKind {
    self.select_calls.set(self.select_calls.get() + 1);
    self.inner.select_codec(raw_len, tier)
  }

  fn zstd_level(&self, tier: TierProfile) -> i32 {
    self.inner.zstd_level(tier)
  }

  fn min_compress_bytes(&self) -> usize {
    self.inner.min_compress_bytes()
  }

  fn savings_shift(&self) -> u8 {
    self.inner.savings_shift()
  }

  fn min_saving_bps(&self) -> u16 {
    self.inner.min_saving_bps()
  }

  fn max_stored_len(&self, raw_len: usize) -> usize {
    self.inner.max_stored_len(raw_len)
  }

  fn max_frame_raw_bytes(&self) -> usize {
    self.inner.max_frame_raw_bytes()
  }

  fn max_window_log(&self) -> u8 {
    self.inner.max_window_log()
  }

  fn dict_id(&self, tier: TierProfile) -> u32 {
    self.inner.dict_id(tier)
  }
}

#[test]
fn savings_shift_upper_bound_is_safe_across_paths() {
  let payload = compressible_payload();
  let raw_len = payload.len();

  // A shift of at least `usize::BITS` is treated as a zero shift inside the subtraction,
  // keeping `raw_len` as the threshold instead of overflowing in debug builds.
  let bits_shift = u8::try_from(usize::BITS).unwrap_or(u8::MAX);
  for shift in [bits_shift, 64, u8::MAX] {
    let policy = DefaultCodecPolicy {
      savings_shift: shift,
      ..DefaultCodecPolicy::new()
    };
    assert_eq!(policy.max_stored_len(raw_len), raw_len);
    assert_eq!(policy.max_stored_len(0), 0);
    assert_eq!(policy.max_stored_len(1), 1);
    assert!(policy.accepts_compressed(raw_len, raw_len - 1));
    assert!(!policy.accepts_compressed(raw_len, raw_len));

    let mut codec = LocalTierCodec::new().unwrap();
    let (written, compressed) = {
      let enc = codec
        .encode_ref_with_policy(&payload, TierProfile::Hot, false, &policy, None)
        .unwrap();
      assert_eq!(enc.codec, CodecKind::Lz4Fast);
      assert!(!enc.high_entropy_hint);
      (enc.payload.len(), enc.payload.to_vec())
    };
    assert!(written < raw_len);
    assert!(policy.accepts_compressed(raw_len, written));

    let mut dst = vec![0_u8; raw_len * 2];
    let sliced = codec
      .encode_into(
        &payload,
        &mut dst,
        EncodeOpts::new(TierProfile::Hot, &policy),
      )
      .unwrap();
    assert_eq!(sliced.codec, CodecKind::Lz4Fast);
    assert_eq!(sliced.stored_len, written);
    assert_eq!(&dst[..written], compressed.as_slice());

    let frame = pack_crc_frame(MAGIC, TierProfile::Hot, &payload, &policy, test_crc).unwrap();
    assert_compressed_frame(&frame, &payload, CodecKind::Lz4Fast, written);
    let decoded = unpack_crc_frame(MAGIC, &frame, MAX_FRAME_RAW, test_crc).unwrap();
    assert_eq!(decoded, payload);
  }

  // Shift `0` subtracts the full `raw_len >> 0`, so the strict threshold rejects everything.
  let zero_shift = DefaultCodecPolicy {
    savings_shift: 0,
    ..DefaultCodecPolicy::new()
  };
  assert_eq!(zero_shift.max_stored_len(raw_len), 0);
  assert!(!zero_shift.accepts_compressed(raw_len, 0));
  assert!(!zero_shift.accepts_compressed(raw_len, 1));

  let mut codec = LocalTierCodec::new().unwrap();
  {
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &zero_shift, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Raw);
    assert_eq!(enc.payload, payload.as_slice());
  }

  let mut dst = vec![0_u8; raw_len];
  let sliced = codec
    .encode_into(
      &payload,
      &mut dst,
      EncodeOpts::new(TierProfile::Hot, &zero_shift),
    )
    .unwrap();
  assert_eq!(sliced.codec, CodecKind::Raw);
  assert_eq!(sliced.stored_len, raw_len);
  assert_eq!(&dst[..raw_len], payload.as_slice());

  let frame = pack_crc_frame(MAGIC, TierProfile::Hot, &payload, &zero_shift, test_crc).unwrap();
  assert_raw_frame(&frame, &payload);
  assert_eq!(
    unpack_crc_frame(MAGIC, &frame, MAX_FRAME_RAW, test_crc).unwrap(),
    payload
  );
}

#[test]
fn savings_threshold_open_and_closed_boundaries() {
  // `min_saving_bps == 0` uses an open threshold: `stored_len < raw_len - (raw_len >> shift)`.
  let strict_default = DefaultCodecPolicy::new();
  assert_eq!(strict_default.max_stored_len(1024), 992);
  assert!(strict_default.accepts_compressed(1024, 991));
  assert!(!strict_default.accepts_compressed(1024, 992));

  // `min_saving_bps > 0` uses a closed threshold: `stored_len <= raw_len * keep / 10_000`.
  let bps_default = DefaultCodecPolicy::new().with_min_saving_bps(1_000);
  assert_eq!(bps_default.max_stored_len(1024), 921);
  assert!(bps_default.accepts_compressed(1024, 921));
  assert!(!bps_default.accepts_compressed(1024, 922));

  let payload = compressible_payload();
  let raw_len = payload.len();
  let mut codec = LocalTierCodec::new().unwrap();
  let written = {
    let lenient = DefaultCodecPolicy {
      savings_shift: u8::MAX,
      ..DefaultCodecPolicy::new()
    };
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &lenient, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Lz4Fast);
    enc.payload.len()
  };
  assert!(written < raw_len);

  // Open threshold at exactly `written`: rejected, one byte below is accepted.
  let strict_at = FixedLimitPolicy::new(written, 0);
  assert!(strict_at.accepts_compressed(raw_len, written - 1));
  assert!(!strict_at.accepts_compressed(raw_len, written));
  {
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &strict_at, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Raw);
    assert_eq!(enc.payload, payload.as_slice());
  }

  let strict_below = FixedLimitPolicy::new(written + 1, 0);
  {
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &strict_below, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Lz4Fast);
    assert_eq!(enc.payload.len(), written);
  }

  let mut dst = vec![0_u8; raw_len * 2];
  let strict_slice = codec
    .encode_into(
      &payload,
      &mut dst,
      EncodeOpts::new(TierProfile::Hot, &strict_at),
    )
    .unwrap();
  assert_eq!(strict_slice.codec, CodecKind::Raw);
  assert_eq!(strict_slice.stored_len, raw_len);
  assert_eq!(&dst[..raw_len], payload.as_slice());

  let strict_below_slice = codec
    .encode_into(
      &payload,
      &mut dst,
      EncodeOpts::new(TierProfile::Hot, &strict_below),
    )
    .unwrap();
  assert_eq!(strict_below_slice.codec, CodecKind::Lz4Fast);
  assert_eq!(strict_below_slice.stored_len, written);

  // Frame accounting adds the 4-byte `raw_len` header to the compressed body length.
  let strict_plus4 = FixedLimitPolicy::new(written + 4, 0);
  let frame_raw =
    pack_crc_frame(MAGIC, TierProfile::Hot, &payload, &strict_plus4, test_crc).unwrap();
  assert_raw_frame(&frame_raw, &payload);

  let strict_plus5 = FixedLimitPolicy::new(written + 5, 0);
  let frame_compressed =
    pack_crc_frame(MAGIC, TierProfile::Hot, &payload, &strict_plus5, test_crc).unwrap();
  assert_compressed_frame(&frame_compressed, &payload, CodecKind::Lz4Fast, written);
  assert_eq!(
    unpack_crc_frame(MAGIC, &frame_compressed, MAX_FRAME_RAW, test_crc).unwrap(),
    payload
  );

  // Closed threshold at exactly `written`: accepted, one byte above is rejected.
  let inclusive_at = FixedLimitPolicy::new(written, 1_000);
  assert!(inclusive_at.accepts_compressed(raw_len, written));
  assert!(!inclusive_at.accepts_compressed(raw_len, written + 1));
  {
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &inclusive_at, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Lz4Fast);
    assert_eq!(enc.payload.len(), written);
  }

  let inclusive_below = FixedLimitPolicy::new(written - 1, 1_000);
  {
    let enc = codec
      .encode_ref_with_policy(&payload, TierProfile::Hot, false, &inclusive_below, None)
      .unwrap();
    assert_eq!(enc.codec, CodecKind::Raw);
    assert_eq!(enc.payload, payload.as_slice());
  }

  let inclusive_slice = codec
    .encode_into(
      &payload,
      &mut dst,
      EncodeOpts::new(TierProfile::Hot, &inclusive_at),
    )
    .unwrap();
  assert_eq!(inclusive_slice.codec, CodecKind::Lz4Fast);
  assert_eq!(inclusive_slice.stored_len, written);

  let inclusive_frame_exact = FixedLimitPolicy::new(written + 4, 1_000);
  let frame_exact = pack_crc_frame(
    MAGIC,
    TierProfile::Hot,
    &payload,
    &inclusive_frame_exact,
    test_crc,
  )
  .unwrap();
  assert_compressed_frame(&frame_exact, &payload, CodecKind::Lz4Fast, written);
  assert_eq!(
    unpack_crc_frame(MAGIC, &frame_exact, MAX_FRAME_RAW, test_crc).unwrap(),
    payload
  );

  let inclusive_frame_over = FixedLimitPolicy::new(written + 3, 1_000);
  let frame_over = pack_crc_frame(
    MAGIC,
    TierProfile::Hot,
    &payload,
    &inclusive_frame_over,
    test_crc,
  )
  .unwrap();
  assert_raw_frame(&frame_over, &payload);
}

#[test]
fn raw_frame_zero_touch_tls_and_busy_on_compressible_frame() {
  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: MAX_FRAME_RAW,
    ..DefaultCodecPolicy::new()
  };
  let compressible = compressible_payload();
  let custom_raw = TierProfile::Custom {
    codec: CodecKind::Raw,
    zstd_level: 0,
  };
  let mut magic_payload = b"\x89PNG\r\n\x1A\npng".to_vec();
  magic_payload.extend_from_slice(&[b'A'; 4096]);
  let random = lcg_random(16 * 1024);

  // Small input, explicit `Custom { Raw }`, media magic header, and high-entropy random payloads
  // all produce Raw frames without touching the thread-local codec.
  let cases: [(&[u8], TierProfile); 4] = [
    (b"abcd", TierProfile::Hot),
    (compressible.as_slice(), custom_raw),
    (magic_payload.as_slice(), TierProfile::Warm),
    (random.as_slice(), TierProfile::Cold),
  ];
  for (payload, tier) in cases {
    let expected = pack_crc_frame(MAGIC, tier, payload, &policy, test_crc).unwrap();
    assert_raw_frame(&expected, payload);
    let nested = with_local_tier_codec(|_active| {
      let frame = pack_crc_frame(MAGIC, tier, payload, &policy, test_crc)?;
      assert_eq!(frame, expected);
      let decoded = unpack_crc_frame(MAGIC, &frame, MAX_FRAME_RAW, test_crc)?;
      assert_eq!(decoded, payload);
      Ok(())
    });
    assert_eq!(nested, Ok(()));
  }

  // A compressible payload requires the thread-local codec, so packing it inside an active
  // borrow fails with `CodecBusy` instead of allocating a second codec.
  let busy = with_local_tier_codec(|_active| {
    pack_crc_frame(MAGIC, TierProfile::Hot, &compressible, &policy, test_crc)
  });
  assert_eq!(busy, Err(CodecError::CodecBusy));

  // `pack_crc_frame` runs codec selection only once for compressible payloads.
  let counting = CountingPolicy::new(policy);
  let frame = pack_crc_frame(MAGIC, TierProfile::Hot, &compressible, &counting, test_crc).unwrap();
  assert_eq!(counting.select_calls(), 1);
  let body_len = frame.len() - MAGIC.len() - 1 - 4 - 4;
  assert_compressed_frame(&frame, &compressible, CodecKind::Lz4Fast, body_len);
  assert_eq!(counting.select_calls(), 1);
  assert_eq!(
    unpack_crc_frame(MAGIC, &frame, MAX_FRAME_RAW, test_crc).unwrap(),
    compressible
  );

  // Raw frame paths still select exactly once and never re-enter the codec.
  counting.reset();
  let raw_frame = pack_crc_frame(MAGIC, TierProfile::Cold, &random, &counting, test_crc).unwrap();
  assert_raw_frame(&raw_frame, &random);
  assert_eq!(counting.select_calls(), 1);

  // `encode_ref_with_policy` shares the same single-selection behavior.
  counting.reset();
  let mut codec = LocalTierCodec::new().unwrap();
  let enc = codec
    .encode_ref_with_policy(&compressible, TierProfile::Hot, false, &counting, None)
    .unwrap();
  assert_eq!(enc.codec, CodecKind::Lz4Fast);
  assert_eq!(counting.select_calls(), 1);
}

#[test]
fn anyframe_roundtrip_fallback_corruption_and_unknown_incompat() {
  use anyframe::{
    ANYFRAME_HDR_LEN, CompAlg, Error as FrameError, INCOMPAT_COMPRESSED, decode_header,
  };
  use crc32c_simd::crc32c;
  use tier_codec::{pack_anyframe, unpack_anyframe, unpack_anyframe_exact};

  const ANY_MAGIC: [u8; 4] = *b"TCF2";
  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: MAX_FRAME_RAW,
    ..DefaultCodecPolicy::new()
  };
  let compressible = compressible_payload();

  for tier in [TierProfile::Hot, TierProfile::Warm] {
    let frame = pack_anyframe(ANY_MAGIC, 3, tier, &compressible, &policy).unwrap();
    let hdr = decode_header(&frame, INCOMPAT_COMPRESSED).unwrap();
    assert_eq!(hdr.magic, ANY_MAGIC);
    assert_eq!(hdr.format_ver, 3);
    assert!(hdr.has_incompat(INCOMPAT_COMPRESSED));
    assert_ne!(hdr.comp_alg().unwrap(), CompAlg::Raw);

    let (ver, decoded) = unpack_anyframe(ANY_MAGIC, &frame, MAX_FRAME_RAW).unwrap();
    assert_eq!(ver, 3);
    assert_eq!(decoded, compressible);
    assert_eq!(
      unpack_anyframe_exact(ANY_MAGIC, 3, &frame, MAX_FRAME_RAW).unwrap(),
      compressible
    );
    assert!(matches!(
      unpack_anyframe_exact(ANY_MAGIC, 4, &frame, MAX_FRAME_RAW),
      Err(CodecError::CorruptInput)
    ));

    // Corrupting any header byte fails O(1) header CRC check before decompression.
    let mut bad_hdr = frame.clone();
    bad_hdr[12] ^= 0x01;
    assert!(matches!(
      unpack_anyframe(ANY_MAGIC, &bad_hdr, MAX_FRAME_RAW),
      Err(CodecError::Frame(FrameError::HeaderChecksumMismatch))
    ));

    // Corrupting payload fails payload CRC check before decompression.
    let mut bad_body = frame.clone();
    bad_body[ANYFRAME_HDR_LEN + 5] ^= 0x01;
    assert!(matches!(
      unpack_anyframe(ANY_MAGIC, &bad_body, MAX_FRAME_RAW),
      Err(CodecError::Frame(FrameError::PayloadChecksumMismatch))
    ));

    // Unknown incompat_flags bit with valid hdr_crc is hard-rejected.
    let mut bad_incompat = frame.clone();
    let bad_bits = hdr.incompat_flags | (1 << 9);
    bad_incompat[10..12].copy_from_slice(&bad_bits.to_le_bytes());
    let new_hc = crc32c(&bad_incompat[..20]);
    bad_incompat[20..24].copy_from_slice(&new_hc.to_le_bytes());
    assert!(matches!(
      unpack_anyframe(ANY_MAGIC, &bad_incompat, MAX_FRAME_RAW),
      Err(CodecError::Frame(FrameError::UnknownIncompatFlags(_)))
    ));
  }

  // Short / incompressible inputs fall back to Raw without touching TLS codec.
  let raw_frame = pack_anyframe(ANY_MAGIC, 1, TierProfile::Hot, b"tiny", &policy).unwrap();
  assert_eq!(raw_frame.len(), ANYFRAME_HDR_LEN + 4);
  let hdr = decode_header(&raw_frame, 0).unwrap();
  assert_eq!(hdr.comp_alg().unwrap(), CompAlg::Raw);
  with_local_tier_codec(|_| {
    assert_eq!(
      unpack_anyframe_exact(ANY_MAGIC, 1, &raw_frame, MAX_FRAME_RAW)?,
      b"tiny"
    );
    Ok(())
  })
  .unwrap();
}
