use std::ptr;

use tier_codec::{
  CodecError, CodecKind, DecodeDict, DefaultCodecPolicy, EncodeOpts, LocalTierCodec, PreparedDict,
  TierProfile, probe_entropy,
};

mod frame_tls;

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

#[test]
fn roundtrip_hot_warm_cold_and_negative_zstd() {
  let mut codec = LocalTierCodec::new().unwrap();
  let sample = b"anydb-tiered-codec-compressible-payload-row-data-0123456789abcdef".repeat(64);

  for (tier, want_codec) in [
    (TierProfile::Hot, CodecKind::Lz4Fast),
    (TierProfile::HotZstd, CodecKind::MzstdFrame),
    (TierProfile::Warm, CodecKind::MzstdFrame),
    (TierProfile::Cold, CodecKind::MzstdFrame),
  ] {
    let enc = codec.encode(&sample, tier, false).unwrap();
    assert_eq!(enc.codec, want_codec);
    assert!(!enc.high_entropy_hint);
    assert!(enc.payload.len() < sample.len());
    let dec = codec
      .decode_ref(enc.codec, &enc.payload, enc.raw_len, None)
      .unwrap();
    assert_eq!(dec, sample.as_slice());
  }
}

#[test]
fn media_magic_and_simd_entropy_bypass_and_inherited_hint() {
  let mut codec = LocalTierCodec::new().unwrap();
  let compressible_tail = vec![b'A'; 8192];

  // Media / archive magic headers trigger immediate Raw bypass.
  let magics: [&[u8]; 7] = [
    b"\xFF\xD8\xFF\xE0jpeg",
    b"\x89PNG\r\n\x1A\npng",
    b"RIFF1234WEBPvp8",
    b"\x00\x00\x00\x18ftypmp42",
    b"\x00\x00\x00\x18ftypheic",
    b"\x1F\x8B\x08\x00gzip",
    b"\x28\xB5\x2F\xFDzstd",
  ];
  for hdr in magics {
    let mut payload = hdr.to_vec();
    payload.extend_from_slice(&compressible_tail);
    let rep = probe_entropy(&payload);
    assert!(rep.magic_bypass && rep.high_entropy);
    let enc = codec.encode(&payload, TierProfile::Warm, false).unwrap();
    assert_eq!(enc.codec, CodecKind::Raw);
    assert!(enc.high_entropy_hint);
    assert_eq!(enc.payload, payload);
  }

  // High-entropy random payload >= 4 KiB bypassed via SIMD histogram probe.
  let random = lcg_random(16 * 1024);
  let rep = probe_entropy(&random);
  assert!(!rep.magic_bypass && rep.high_entropy);
  let enc_rand = codec.encode(&random, TierProfile::Cold, false).unwrap();
  assert_eq!(enc_rand.codec, CodecKind::Raw);
  assert!(enc_rand.high_entropy_hint);

  // Inherited high_entropy_hint skips probing and compression even for highly compressible bytes.
  let zeros = vec![0_u8; 8192];
  let enc_inh = codec.encode(&zeros, TierProfile::Cold, true).unwrap();
  assert_eq!(enc_inh.codec, CodecKind::Raw);
  assert!(enc_inh.high_entropy_hint);
  assert_eq!(enc_inh.payload, zeros);
}

#[test]
fn small_input_and_insufficient_savings_fallback_to_raw() {
  let mut codec = LocalTierCodec::new().unwrap();

  // < 64 B falls back to Raw.
  let tiny = b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let enc_tiny = codec.encode(tiny, TierProfile::Hot, false).unwrap();
  assert_eq!(enc_tiny.codec, CodecKind::Raw);
  assert!(!enc_tiny.high_entropy_hint);

  // 2 KiB incompressible random (< 4 KiB so entropy probe does not trigger, but savings < 3.125%)
  // falls back to Raw without setting high_entropy_hint.
  let hard = lcg_random(2048);
  let enc_hard = codec.encode(&hard, TierProfile::Hot, false).unwrap();
  assert_eq!(enc_hard.codec, CodecKind::Raw);
  assert_eq!(enc_hard.payload, hard);
}

#[test]
fn decompression_bomb_limit_and_shared_dictionary() {
  let mut codec = LocalTierCodec::with_limits(1024, 12).unwrap();
  let payload = b"0123456789abcdef".repeat(32);
  let enc = codec.encode(&payload, TierProfile::Warm, false).unwrap();
  assert_eq!(enc.codec, CodecKind::MzstdFrame);

  let err = codec
    .decode_ref(enc.codec, &enc.payload, 4096, None)
    .unwrap_err();
  assert!(matches!(
    err,
    CodecError::RawLenExceeded {
      raw_len: 4096,
      max_raw_bytes: 1024,
    }
  ));

  // Shared dictionary solid sub-block roundtrip.
  let dict_bytes = b"common-prefix-json-schema-fields-timestamp-tenant-region-".repeat(8);
  let prep = PreparedDict::new(42, &dict_bytes).unwrap();
  let dec_dict = DecodeDict::new(42, &dict_bytes).unwrap();
  let policy = DefaultCodecPolicy::new();
  let sub_data = b"common-prefix-json-schema-fields-timestamp-tenant-region-row-123".repeat(4);
  let enc_dict = codec
    .encode_with_policy(
      &sub_data,
      TierProfile::Custom {
        codec: CodecKind::MzstdSolidSubBlock,
        zstd_level: 3,
      },
      false,
      &policy,
      Some(&prep),
    )
    .unwrap();
  assert_eq!(enc_dict.codec, CodecKind::MzstdSolidSubBlock);
  assert_eq!(enc_dict.dict_id, 42);
  assert!(matches!(
    codec.decode_ref(enc_dict.codec, &enc_dict.payload, enc_dict.raw_len, None),
    Err(CodecError::DictRequired(_))
  ));
  let dec_sub = codec
    .decode_ref(
      enc_dict.codec,
      &enc_dict.payload,
      enc_dict.raw_len,
      Some(&dec_dict),
    )
    .unwrap();
  assert_eq!(dec_sub, sub_data.as_slice());
}

#[test]
fn encode_ref_zero_copy_bypass_and_roundtrip() {
  let mut codec = LocalTierCodec::new().unwrap();
  let sample = b"anydb-encode-ref-compressible-row-payload-0123456789abcdef".repeat(64);

  // Small / inherited / magic / high-entropy / insufficient-savings bypasses borrow caller input.
  let tiny = b"short-payload";
  let r_tiny = codec.encode_ref(tiny, TierProfile::Hot, false).unwrap();
  assert_eq!(r_tiny.codec, CodecKind::Raw);
  assert!(ptr::eq(r_tiny.payload.as_ptr(), tiny.as_ptr()));

  let r_inh = codec.encode_ref(&sample, TierProfile::Cold, true).unwrap();
  assert_eq!(r_inh.codec, CodecKind::Raw);
  assert!(r_inh.high_entropy_hint);
  assert!(ptr::eq(r_inh.payload.as_ptr(), sample.as_ptr()));

  let mut png = b"\x89PNG\r\n\x1A\n".to_vec();
  png.extend_from_slice(&vec![b'Z'; 4096]);
  let r_magic = codec.encode_ref(&png, TierProfile::Warm, false).unwrap();
  assert_eq!(r_magic.codec, CodecKind::Raw);
  assert!(r_magic.high_entropy_hint);
  assert!(ptr::eq(r_magic.payload.as_ptr(), png.as_ptr()));

  let rand_hi = lcg_random(8192);
  let r_hi = codec
    .encode_ref(&rand_hi, TierProfile::Cold, false)
    .unwrap();
  assert_eq!(r_hi.codec, CodecKind::Raw);
  assert!(r_hi.high_entropy_hint);
  assert!(ptr::eq(r_hi.payload.as_ptr(), rand_hi.as_ptr()));

  let rand_small = lcg_random(2048);
  let r_ns = codec
    .encode_ref(&rand_small, TierProfile::Hot, false)
    .unwrap();
  assert_eq!(r_ns.codec, CodecKind::Raw);
  assert!(!r_ns.high_entropy_hint);
  assert!(ptr::eq(r_ns.payload.as_ptr(), rand_small.as_ptr()));

  // Compressible tiers roundtrip cleanly via borrowed encode_ref + decode_ref.
  for (tier, want_codec) in [
    (TierProfile::Hot, CodecKind::Lz4Fast),
    (TierProfile::HotZstd, CodecKind::MzstdFrame),
    (TierProfile::Warm, CodecKind::MzstdFrame),
    (TierProfile::Cold, CodecKind::MzstdFrame),
  ] {
    let enc = codec.encode_ref(&sample, tier, false).unwrap();
    let (enc_codec, enc_raw_len) = (enc.codec, enc.raw_len);
    assert_eq!(enc_codec, want_codec);
    let saved = enc.payload.to_vec();
    let dec = codec
      .decode_ref(enc_codec, &saved, enc_raw_len, None)
      .unwrap();
    assert_eq!(dec, sample.as_slice());
  }

  // Shared dictionary solid sub-block via encode_ref_with_policy + decode_ref.
  let dict_bytes = b"shared-dict-prefix-fields-tenant-region-cluster-".repeat(8);
  let prep = PreparedDict::new(9, &dict_bytes).unwrap();
  let dec_dict = DecodeDict::new(9, &dict_bytes).unwrap();
  let policy = DefaultCodecPolicy::new();
  let sub = b"shared-dict-prefix-fields-tenant-region-cluster-row-456".repeat(8);
  let enc = codec
    .encode_ref_with_policy(
      &sub,
      TierProfile::Custom {
        codec: CodecKind::MzstdSolidSubBlock,
        zstd_level: 3,
      },
      false,
      &policy,
      Some(&prep),
    )
    .unwrap();
  let (enc_codec, enc_raw_len, enc_dict_id) = (enc.codec, enc.raw_len, enc.dict_id);
  assert_eq!(enc_codec, CodecKind::MzstdSolidSubBlock);
  assert_eq!(enc_dict_id, 9);
  let saved = enc.payload.to_vec();
  let dec = codec
    .decode_ref(enc_codec, &saved, enc_raw_len, Some(&dec_dict))
    .unwrap();
  assert_eq!(dec, sub.as_slice());
}

#[test]
fn encode_into_direct_and_tight_buffer_paths() {
  let mut codec = LocalTierCodec::new().unwrap();
  let policy = DefaultCodecPolicy::new();
  let sample = b"anydb-encode-into-direct-buffer-payload-0123456789abcdef".repeat(64);

  // dst smaller than raw_len must fail with OutputTooSmall.
  let mut too_small = vec![0_u8; sample.len() - 1];
  assert!(matches!(
    codec.encode_into(
      &sample,
      &mut too_small,
      EncodeOpts::new(TierProfile::Hot, &policy),
    ),
    Err(CodecError::OutputTooSmall)
  ));

  // Direct-write path (dst >= bound) and tight-buffer path (dst == raw_len).
  for tier in [
    TierProfile::Hot,
    TierProfile::HotZstd,
    TierProfile::Warm,
    TierProfile::Cold,
  ] {
    let mut direct_dst = vec![0_u8; sample.len() + 4096];
    let s_direct = codec
      .encode_into(&sample, &mut direct_dst, EncodeOpts::new(tier, &policy))
      .unwrap();
    assert_ne!(s_direct.codec, CodecKind::Raw);
    let d1 = codec
      .decode_ref(
        s_direct.codec,
        &direct_dst[..s_direct.stored_len],
        sample.len(),
        None,
      )
      .unwrap();
    assert_eq!(d1, sample.as_slice());

    let mut tight_dst = vec![0_u8; sample.len()];
    let s_tight = codec
      .encode_into(&sample, &mut tight_dst, EncodeOpts::new(tier, &policy))
      .unwrap();
    assert_eq!(s_tight.codec, s_direct.codec);
    assert_eq!(s_tight.stored_len, s_direct.stored_len);
    assert_eq!(
      &tight_dst[..s_tight.stored_len],
      &direct_dst[..s_direct.stored_len]
    );
  }

  // Raw bypass and insufficient savings fallback via encode_into.
  let inh_dst_len = sample.len() + 4096;
  let mut dst = vec![0_u8; inh_dst_len];
  let s_inh = codec
    .encode_into(
      &sample,
      &mut dst,
      EncodeOpts {
        tier: TierProfile::Warm,
        inherited_high_entropy: true,
        policy: &policy,
        dict: None,
      },
    )
    .unwrap();
  assert_eq!(s_inh.codec, CodecKind::Raw);
  assert!(s_inh.high_entropy_hint);
  assert_eq!(&dst[..s_inh.stored_len], sample.as_slice());

  let hard = lcg_random(2048);
  let s_hard = codec
    .encode_into(&hard, &mut dst, EncodeOpts::new(TierProfile::Hot, &policy))
    .unwrap();
  assert_eq!(s_hard.codec, CodecKind::Raw);
  assert!(!s_hard.high_entropy_hint);
  assert_eq!(&dst[..s_hard.stored_len], hard.as_slice());

  let mut tight_hard = vec![0_u8; hard.len()];
  let s_th = codec
    .encode_into(
      &hard,
      &mut tight_hard,
      EncodeOpts::new(TierProfile::Hot, &policy),
    )
    .unwrap();
  assert_eq!(s_th.codec, CodecKind::Raw);
  assert_eq!(&tight_hard[..s_th.stored_len], hard.as_slice());
}

#[test]
fn decode_ref_and_decode_to_vec_reuse_and_limits() {
  let mut codec = LocalTierCodec::with_limits(16 * 1024, 14).unwrap();
  let small = b"small-row-payload-".repeat(16);
  let large = b"larger-row-payload-0123456789abcdef-".repeat(256);

  // Raw decode_ref returns borrowed slice pointing directly into src.
  let raw_ref = codec
    .decode_ref(CodecKind::Raw, &small, small.len(), None)
    .unwrap();
  assert!(ptr::eq(raw_ref.as_ptr(), small.as_ptr()));

  // Enforce decompression bomb limit on decode_ref and decode_to_vec.
  let mut out_vec = Vec::new();
  assert!(matches!(
    codec.decode_ref(CodecKind::Lz4Fast, &small, 32_768, None),
    Err(CodecError::RawLenExceeded {
      raw_len: 32_768,
      max_raw_bytes: 16_384,
    })
  ));
  assert!(matches!(
    codec.decode_to_vec(CodecKind::MzstdFrame, &small, 32_768, &mut out_vec, None),
    Err(CodecError::RawLenExceeded {
      raw_len: 32_768,
      max_raw_bytes: 16_384,
    })
  ));

  // A failed LZ4 decode clears `out` instead of retaining unvalidated bytes.
  out_vec.reserve(64);
  out_vec.extend_from_slice(b"stale");
  assert!(
    codec
      .decode_to_vec(CodecKind::Lz4Fast, &[0xFF_u8; 16], 64, &mut out_vec, None)
      .is_err()
  );
  assert!(out_vec.is_empty());

  // Grow -> shrink -> grow reuse on decode_ref.
  let enc_small_lz4 = codec.encode(&small, TierProfile::Hot, false).unwrap();
  let enc_large_zstd = codec.encode(&large, TierProfile::Warm, false).unwrap();
  let enc_large_lz4 = codec.encode(&large, TierProfile::Hot, false).unwrap();

  assert_eq!(
    codec
      .decode_ref(
        enc_large_zstd.codec,
        &enc_large_zstd.payload,
        large.len(),
        None
      )
      .unwrap(),
    large.as_slice()
  );
  assert_eq!(
    codec
      .decode_ref(
        enc_small_lz4.codec,
        &enc_small_lz4.payload,
        small.len(),
        None
      )
      .unwrap(),
    small.as_slice()
  );
  assert_eq!(
    codec
      .decode_ref(
        enc_large_lz4.codec,
        &enc_large_lz4.payload,
        large.len(),
        None
      )
      .unwrap(),
    large.as_slice()
  );

  // decode_to_vec preserves capacity across repeated calls.
  codec
    .decode_to_vec(
      enc_large_zstd.codec,
      &enc_large_zstd.payload,
      large.len(),
      &mut out_vec,
      None,
    )
    .unwrap();
  assert_eq!(out_vec, large);
  let cap_after_large = out_vec.capacity();
  let ptr_after_large = out_vec.as_ptr();

  codec
    .decode_to_vec(
      enc_small_lz4.codec,
      &enc_small_lz4.payload,
      small.len(),
      &mut out_vec,
      None,
    )
    .unwrap();
  assert_eq!(out_vec, small);
  assert_eq!(out_vec.capacity(), cap_after_large);
  assert_eq!(out_vec.as_ptr(), ptr_after_large);

  codec
    .decode_to_vec(
      enc_large_lz4.codec,
      &enc_large_lz4.payload,
      large.len(),
      &mut out_vec,
      None,
    )
    .unwrap();
  assert_eq!(out_vec, large);
  assert_eq!(out_vec.capacity(), cap_after_large);
  assert_eq!(out_vec.as_ptr(), ptr_after_large);

  // decode_to_vec with shared dictionary roundtrip.
  let dict_bytes = b"reuse-dict-common-header-tenant-shard-".repeat(8);
  let prep = PreparedDict::new(7, &dict_bytes).unwrap();
  let dec_dict = DecodeDict::new(7, &dict_bytes).unwrap();
  let policy = DefaultCodecPolicy::new();
  let sub = b"reuse-dict-common-header-tenant-shard-value-789".repeat(8);
  let enc_sub = codec
    .encode_with_policy(
      &sub,
      TierProfile::Custom {
        codec: CodecKind::MzstdSolidSubBlock,
        zstd_level: 3,
      },
      false,
      &policy,
      Some(&prep),
    )
    .unwrap();
  codec
    .decode_to_vec(
      enc_sub.codec,
      &enc_sub.payload,
      sub.len(),
      &mut out_vec,
      Some(&dec_dict),
    )
    .unwrap();
  assert_eq!(out_vec, sub);
}

#[test]
fn dual_lz4_tables_and_entropy_stage1_early_exit() {
  let mut codec = LocalTierCodec::new().unwrap();
  let small = b"small-lz4-table-entry-0123456789abcdef-".repeat(208); // ~8 KiB < 64 KiB
  let large = b"large-lz4-table-chunk-0123456789abcdef-".repeat(10_100); // ~384 KiB >= 64 KiB
  assert!(small.len() < usize::from(u16::MAX));
  assert!(large.len() >= 384 * 1024);

  // Stage-1 early exit on structured compressible >= 4 KiB payload.
  let rep_low = probe_entropy(&large);
  assert!(!rep_low.high_entropy);
  assert!(!rep_low.magic_bypass);
  assert!(rep_low.unique_bytes < 180);

  // Stage-2 runs on uniform random >= 4 KiB and marks high entropy.
  let rand = lcg_random(8192);
  let rep_hi = probe_entropy(&rand);
  assert!(rep_hi.high_entropy);
  assert!(rep_hi.unique_bytes >= 232);

  // Interleaved large -> small -> large roundtrip across both LZ4 tables and decode_to_vec reuse.
  let enc_large = codec.encode(&large, TierProfile::Hot, false).unwrap();
  let enc_small = codec.encode(&small, TierProfile::Hot, false).unwrap();
  let enc_large2 = codec.encode(&large, TierProfile::Hot, false).unwrap();
  assert_eq!(enc_large.codec, CodecKind::Lz4Fast);
  assert_eq!(enc_small.codec, CodecKind::Lz4Fast);
  assert_eq!(enc_large2.codec, CodecKind::Lz4Fast);

  let mut reuse = Vec::new();
  codec
    .decode_to_vec(
      enc_large.codec,
      &enc_large.payload,
      large.len(),
      &mut reuse,
      None,
    )
    .unwrap();
  assert_eq!(reuse, large);
  let cap = reuse.capacity();
  let ptr = reuse.as_ptr();

  codec
    .decode_to_vec(
      enc_small.codec,
      &enc_small.payload,
      small.len(),
      &mut reuse,
      None,
    )
    .unwrap();
  assert_eq!(reuse, small);
  assert_eq!(reuse.capacity(), cap);
  assert_eq!(reuse.as_ptr(), ptr);

  codec
    .decode_to_vec(
      enc_large2.codec,
      &enc_large2.payload,
      large.len(),
      &mut reuse,
      None,
    )
    .unwrap();
  assert_eq!(reuse, large);
  assert_eq!(reuse.capacity(), cap);
  assert_eq!(reuse.as_ptr(), ptr);
}

#[test]
fn lazy_init_bounded_scratch_retention_and_shrink() {
  // Invalid window log must fail eagerly even with lazy Zstd decoder allocation.
  assert!(matches!(
    LocalTierCodec::with_limits(1024, 5),
    Err(CodecError::InvalidWindowLog(5))
  ));

  let mut codec = LocalTierCodec::new().unwrap();
  codec.set_scratch_retain_bytes(16 * 1024);
  assert_eq!(codec.scratch_retain_bytes(), 16 * 1024);

  // Oversized 1 MiB payload roundtrip via encode, encode_into (tight), encode_ref, decode_ref.
  let big = b"oversized-scratch-reclaim-payload-0123456789abcdef-".repeat(20_580);
  assert!(big.len() > 1024 * 1024);
  let enc = codec.encode(&big, TierProfile::Hot, false).unwrap();
  assert_eq!(
    codec
      .decode_ref(enc.codec, &enc.payload, big.len(), None)
      .unwrap(),
    big.as_slice()
  );

  let policy = DefaultCodecPolicy::new();
  let mut tight = vec![0_u8; big.len()];
  let s = codec
    .encode_into(
      &big,
      &mut tight,
      EncodeOpts::new(TierProfile::Warm, &policy),
    )
    .unwrap();
  let dec_ref = codec
    .decode_ref(s.codec, &tight[..s.stored_len], big.len(), None)
    .unwrap();
  assert_eq!(dec_ref, big.as_slice());

  // Subsequent small calls automatically trim oversized scratch back down to retention cap.
  let small = b"tiny-after-big-0123456789abcdef-".repeat(64);
  let enc_small = codec.encode_ref(&small, TierProfile::Hot, false).unwrap();
  let saved = enc_small.payload.to_vec();
  let enc_c = enc_small.codec;
  assert_eq!(
    codec.decode_ref(enc_c, &saved, small.len(), None).unwrap(),
    small.as_slice()
  );

  codec.shrink_scratch();
  assert_eq!(
    codec.decode_ref(enc_c, &saved, small.len(), None).unwrap(),
    small.as_slice()
  );
}

#[test]
fn entropy_probe_samples_head_middle_tail_on_large_payload() {
  let mut codec = LocalTierCodec::new().unwrap();

  // 48 KiB payload: 9,600 incompressible random bytes followed by zeros must not bypass compression.
  let mut mixed = lcg_random(9600);
  mixed.resize(48 * 1024, 0);
  let rep_mixed = probe_entropy(&mixed);
  assert!(!rep_mixed.magic_bypass);
  assert!(!rep_mixed.high_entropy);

  let enc_mixed = codec.encode(&mixed, TierProfile::Hot, false).unwrap();
  assert_eq!(enc_mixed.codec, CodecKind::Lz4Fast);
  assert!(!enc_mixed.high_entropy_hint);
  assert!(enc_mixed.payload.len() < mixed.len());
  assert_eq!(
    codec
      .decode_ref(enc_mixed.codec, &enc_mixed.payload, enc_mixed.raw_len, None)
      .unwrap(),
    mixed.as_slice()
  );

  // Pure random >= 8 KiB (and > 4 KiB multi-window boundary) still bypasses as Raw.
  for len in [4097_usize, 8192, 48 * 1024] {
    let rand = lcg_random(len);
    let rep_rand = probe_entropy(&rand);
    assert!(!rep_rand.magic_bypass);
    assert!(rep_rand.high_entropy);
    let enc_rand = codec.encode(&rand, TierProfile::Hot, false).unwrap();
    assert_eq!(enc_rand.codec, CodecKind::Raw);
    assert!(enc_rand.high_entropy_hint);
  }
}
