use std::error::Error as StdError;

use chunk_aead::{
  AAD_V2_DOMAIN, AAD_V2_KIND_CHUNK, AAD_V2_KIND_ENVELOPE, AeadAlg, CENV_V2_ALG_AES256_KWP,
  CENV_V2_FORMAT_VER, CENV_V2_MAGIC, CENV_V2_PREFIX_LEN, CHUNK_AAD_FLAG_FINAL, CHUNK_AAD_V2_LEN,
  CenvV2Header, CenvV2Wrapper, ChunkAadV2, Dek, EnvelopeAadV2, Error, KWP_WRAPPED_DEK_LEN,
  PIPELINE_HDR_LEN, PIPELINE_TRAILER_LEN, PipelineCompAlg, PipelineSealCfg, aad_v2, aes_kwp_unwrap,
  aes_kwp_unwrap_32, aes_kwp_wrap, aes_kwp_wrap_32, open_cenv_v2_secret, open_pipeline_plain,
  open_pipeline_with, seal_cenv_v2_secret, seal_pipeline_plain, seal_pipeline_with,
  verify_pipeline_crc32c,
};
use crc32c_simd::crc32c;

fn decode_hex(s: &str) -> Vec<u8> {
  assert_eq!(s.len() % 2, 0);
  (0..s.len())
    .step_by(2)
    .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
    .collect()
}

#[test]
fn rfc5649_aes256_kwp_kat_vectors_and_32b_dek_wrap() -> Result<(), Box<dyn StdError>> {
  // Deterministic RFC 5649 / NIST SP 800-38F AES-256-KWP KAT vectors (cross-verified via
  // OpenSSL EVP_aes_256_wrap_pad) covering single-block padded (n = 1), multi-block padded
  // (n >= 2), and 32-byte DEK wrap without padding.
  let kek: [u8; 32] =
    decode_hex("5840df6e29b02af1ab493b705bf16ea1ae8338f4dcc176a8d3c37371e2b8f5f0")
      .try_into()
      .unwrap();

  let kat_cases: [(&str, &str); 3] = [
    // 7-byte plaintext (n = 1 single-block W-1 path with 1 pad byte)
    ("466f7250617369", "3c0c5b27b7c5617700c12ea98bc27901"),
    // 20-byte plaintext (n >= 2 multi-block RFC 5649 Section 6 Example 1 payload with 4 pad bytes)
    (
      "c37b7e6492584340bed12207808941155068f738",
      "5eefef56e6cee61bd8dc2ae642c9cdab5d11c4ab4331de5158d3769679444740",
    ),
    // 32-byte DEK plaintext (zero pad bytes)
    (
      "abababababababababababababababababababababababababababababababab",
      "719eaabdce6dd612ba09a8cafb1e45e20fe861a685b4190caca092ba127b201882c0789f6e6e9b53",
    ),
  ];

  for (pt_hex, expected_ct_hex) in kat_cases {
    let pt = decode_hex(pt_hex);
    let expected_ct = decode_hex(expected_ct_hex);
    let wrapped = aes_kwp_wrap(&kek, &pt)?;
    assert_eq!(wrapped, expected_ct);
    let unwrapped = aes_kwp_unwrap(&kek, &expected_ct)?;
    assert_eq!(&*unwrapped, &pt);
  }

  for len in [1usize, 4, 7, 8, 9, 15, 16, 20, 31, 32, 48, 64] {
    let plain: Vec<u8> = (0..len).map(|i| ((i * 29 + 7) & 0xff) as u8).collect();
    let wrapped = aes_kwp_wrap(&kek, &plain)?;
    let want_len = 8 + len.next_multiple_of(8);
    assert_eq!(wrapped.len(), want_len);
    let unwrapped = aes_kwp_unwrap(&kek, &wrapped)?;
    assert_eq!(&*unwrapped, &plain);

    // Every single bit flip in wrapped output must fail authentication.
    for byte_idx in 0..wrapped.len() {
      let mut bad = wrapped.clone();
      bad[byte_idx] ^= 0x01;
      assert_eq!(aes_kwp_unwrap(&kek, &bad), Err(Error::AuthFailed));
    }
  }

  // Exact 40-byte compact DEK wrap/unwrap against known KAT output.
  let dek = [0xAB_u8; 32];
  let wrapped_32 = aes_kwp_wrap_32(&kek, &dek);
  assert_eq!(wrapped_32.len(), KWP_WRAPPED_DEK_LEN);
  assert_eq!(
    wrapped_32.as_slice(),
    decode_hex("719eaabdce6dd612ba09a8cafb1e45e20fe861a685b4190caca092ba127b201882c0789f6e6e9b53")
      .as_slice()
  );
  let unwrapped_32 = aes_kwp_unwrap_32(&kek, &wrapped_32)?;
  assert_eq!(unwrapped_32.as_bytes(), &dek);

  // Empty plaintext is rejected.
  assert_eq!(aes_kwp_wrap(&kek, &[]), Err(Error::InvalidEnvelope));
  Ok(())
}

#[test]
fn aad_v2_domain_separation_and_anti_tampering() -> Result<(), Box<dyn StdError>> {
  let cluster = [0x11_u8; 16];
  let blob = [0x22_u8; 16];
  let c_aad = ChunkAadV2 {
    cluster_id: cluster,
    tenant_id: 42,
    blob_or_obj_id: blob,
    incarnation: 3,
    chunk_or_off: 7,
    is_final_and_flags: 0,
  }
  .with_final(true);
  let encoded_chunk = aad_v2::chunk_aad_v2(&c_aad);
  assert_eq!(encoded_chunk.len(), CHUNK_AAD_V2_LEN);
  assert_eq!(&encoded_chunk[0..13], AAD_V2_DOMAIN);
  assert_eq!(encoded_chunk[13], AAD_V2_KIND_CHUNK);
  assert_eq!(
    u16::from_le_bytes([encoded_chunk[70], encoded_chunk[71]]),
    CHUNK_AAD_FLAG_FINAL
  );

  // Flipping any logical field produces distinct chunk AADv2.
  let mut other_tenant = c_aad;
  other_tenant.tenant_id = 43;
  assert_ne!(encoded_chunk, other_tenant.encode());

  let mut other_inc = c_aad;
  other_inc.incarnation = 4;
  assert_ne!(encoded_chunk, other_inc.encode());

  // Envelope AADv2 with embedded NUL bytes has zero delimiter ambiguity.
  let env_a = EnvelopeAadV2 {
    cluster_id: cluster,
    tenant_id: 42,
    bucket_or_table_id: 100,
    incarnation: 3,
    ver_seq_or_upload_id: 999,
    alg_flags: 1,
    key_bytes: b"dir/\0key",
    kek_id: 7,
  };
  let env_b = EnvelopeAadV2 {
    key_bytes: b"dir/",
    kek_id: u32::from_le_bytes(*b"key\0"),
    ..env_a
  };
  let enc_a = aad_v2::envelope_aad_v2(&env_a)?;
  let enc_b = aad_v2::envelope_aad_v2(&env_b)?;
  assert_eq!(&enc_a[0..13], AAD_V2_DOMAIN);
  assert_eq!(enc_a[13], AAD_V2_KIND_ENVELOPE);
  assert_ne!(enc_a, enc_b);

  // Long key (> 256 B stack threshold) also encodes identically via stack/heap paths.
  let long_key = vec![b'k'; 512];
  let env_long = EnvelopeAadV2 {
    key_bytes: &long_key,
    ..env_a
  };
  let vec_enc = env_long.encode()?;
  let with_enc = env_long.with_encoded(|bytes| bytes.to_vec())?;
  assert_eq!(vec_enc, with_enc);
  Ok(())
}

#[test]
fn cenv_v2_compact_wrap_rotation_and_secret_isolation() -> Result<(), Box<dyn StdError>> {
  let kek_v1 = [0x31_u8; 32];
  let kek_v2 = [0x57_u8; 32];
  let mut wrapper = CenvV2Wrapper::new(1001, 1, kek_v1);

  let env_aad = EnvelopeAadV2 {
    cluster_id: [0xAA_u8; 16],
    tenant_id: 888,
    bucket_or_table_id: 99,
    incarnation: 2,
    ver_seq_or_upload_id: 55,
    alg_flags: u16::from(CENV_V2_ALG_AES256_KWP),
    key_bytes: b"tenant/bucket/object\0name",
    kek_id: 1001,
  }
  .encode()?;

  let dek = Dek::generate()?;
  let hdr_v1 = wrapper.wrap_dek(888, &env_aad, dek.as_bytes())?;
  assert_eq!(hdr_v1.alg_tag, CENV_V2_ALG_AES256_KWP);
  assert_eq!(hdr_v1.tenant_id, 888);
  assert_eq!(hdr_v1.kek_id, 1001);
  assert_eq!(hdr_v1.enc_key_ver, 1);
  assert_eq!(hdr_v1.wrapped_dek.len(), KWP_WRAPPED_DEK_LEN);

  let wire = hdr_v1.encode()?;
  assert_eq!(wire.len(), CENV_V2_PREFIX_LEN + KWP_WRAPPED_DEK_LEN);
  assert_eq!(&wire[0..4], CENV_V2_MAGIC);
  assert_eq!(wire[4], CENV_V2_FORMAT_VER);

  let decoded = CenvV2Header::decode(&wire)?;
  assert_eq!(decoded, hdr_v1);
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &decoded)?.as_bytes(),
    dek.as_bytes()
  );

  // Cross-tenant, cross-AAD, or tampered header/ciphertext must fail closed.
  assert_eq!(
    wrapper.unwrap_dek(889, &env_aad, &decoded),
    Err(Error::AuthFailed)
  );
  let mut bad_aad = env_aad.clone();
  bad_aad[20] ^= 0x01;
  assert_eq!(
    wrapper.unwrap_dek(888, &bad_aad, &decoded),
    Err(Error::AuthFailed)
  );

  // Tampering with reserved `flags` fails both wire decode and direct wrapper unwrap.
  let mut bad_flags_wire = wire.clone();
  bad_flags_wire[6] ^= 0x01;
  assert_eq!(
    CenvV2Header::decode(&bad_flags_wire),
    Err(Error::InvalidEnvelope)
  );
  let mut bad_flags_hdr = decoded.clone();
  bad_flags_hdr.flags = 1;
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &bad_flags_hdr),
    Err(Error::AuthFailed)
  );

  // Key rotation across 32-bit kek_id and enc_key_ver (e.g. > u8::MAX).
  wrapper.set_active_key(2002, 70_000, kek_v2)?;
  assert_eq!(wrapper.active_kek_id(), 2002);
  assert_eq!(wrapper.active_key_ver(), 70_000);
  let hdr_v2 = wrapper.wrap_dek(888, &env_aad, dek.as_bytes())?;
  assert_eq!(hdr_v2.kek_id, 2002);
  assert_eq!(hdr_v2.enc_key_ver, 70_000);
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &hdr_v2)?.as_bytes(),
    dek.as_bytes()
  );
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &hdr_v1)?.as_bytes(),
    dek.as_bytes()
  );

  // Explicit wrap_dek_with, rewrap_dek, promote_key, retire_key, and fault cases.
  let hdr_re = wrapper.rewrap_dek(888, &env_aad, &env_aad, &hdr_v1, Some((2002, 70_000)))?;
  assert_eq!(hdr_re.kek_id, 2002);
  assert_eq!(hdr_re.enc_key_ver, 70_000);
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &hdr_re)?.as_bytes(),
    dek.as_bytes()
  );
  // Missing target KEK during rewrap fails closed.
  assert_eq!(
    wrapper.rewrap_dek(888, &env_aad, &env_aad, &hdr_v1, Some((9999, 1))),
    Err(Error::UnknownKeyVersion(1))
  );
  // Promote back to v1 and retire v2, then verify active-key retire guard & retired unwrap failure.
  wrapper.promote_key(1001, 1)?;
  assert_eq!(wrapper.active_kek_id(), 1001);
  assert_eq!(wrapper.retire_key(1001, 1), Err(Error::ActiveKeyVersion(1)));
  wrapper.retire_key(2002, 70_000)?;
  assert_eq!(
    wrapper.unwrap_dek(888, &env_aad, &hdr_re),
    Err(Error::UnknownKeyVersion(70_000))
  );

  // Boundary overflow, truncation, trailing bytes, unknown required flags, and legacy ver=1 rejection.
  for bad_flag in [1_u16, 0x0080, 0x8000, u16::MAX] {
    let mut bad_enc = decoded.clone();
    bad_enc.flags = bad_flag;
    assert_eq!(bad_enc.encode(), Err(Error::InvalidEnvelope));

    let mut bad_wire = wire.clone();
    bad_wire[6..8].copy_from_slice(&bad_flag.to_le_bytes());
    assert_eq!(CenvV2Header::decode(&bad_wire), Err(Error::InvalidEnvelope));
    assert_eq!(
      CenvV2Header::decode_prefix(&bad_wire),
      Err(Error::InvalidEnvelope)
    );
  }
  let overflow_hdr = CenvV2Header {
    alg_tag: CENV_V2_ALG_AES256_KWP,
    flags: 0,
    tenant_id: 888,
    kek_id: 1,
    enc_key_ver: 1,
    wrapped_dek: vec![0x11_u8; usize::from(u16::MAX) + 1],
  };
  assert_eq!(overflow_hdr.encode(), Err(Error::InvalidEnvelope));
  let empty_hdr = CenvV2Header {
    wrapped_dek: Vec::new(),
    ..overflow_hdr.clone()
  };
  assert_eq!(empty_hdr.encode(), Err(Error::InvalidEnvelope));
  let zero_alg_hdr = CenvV2Header {
    alg_tag: 0,
    wrapped_dek: vec![0x22_u8; 40],
    ..overflow_hdr
  };
  assert_eq!(zero_alg_hdr.encode(), Err(Error::InvalidEnvelope));

  for cut in 0..wire.len() {
    assert_eq!(
      CenvV2Header::decode(&wire[..cut]),
      Err(Error::Truncated),
      "cut={cut}"
    );
  }
  let mut trailing = wire.clone();
  trailing.push(0);
  assert_eq!(CenvV2Header::decode(&trailing), Err(Error::InvalidEnvelope));
  let mut zero_wlen = wire.clone();
  zero_wlen[24..26].copy_from_slice(&0_u16.to_le_bytes());
  assert_eq!(
    CenvV2Header::decode(&zero_wlen),
    Err(Error::InvalidEnvelope)
  );
  let mut legacy_v1_wire = wire.clone();
  legacy_v1_wire[4] = 1;
  assert_eq!(
    CenvV2Header::decode(&legacy_v1_wire),
    Err(Error::InvalidEnvelope)
  );
  let mut bad_alg_wire = wire.clone();
  bad_alg_wire[5] = 0;
  assert_eq!(
    CenvV2Header::decode(&bad_alg_wire),
    Err(Error::InvalidEnvelope)
  );

  // Control-plane secret envelope with 32-bit enc_key_ver and tenant binding.
  let secret_plain = b"dkim-rsa-private-key-material";
  let sealed = seal_cenv_v2_secret(&kek_v2, 888, 2002, 70_000, &env_aad, secret_plain)?;
  let opened = open_cenv_v2_secret(888, &env_aad, &sealed, |kek_id, ver| {
    (kek_id == 2002 && ver == 70_000).then_some(&kek_v2)
  })?;
  assert_eq!(&*opened, secret_plain);

  // Cross-tenant secret open fails.
  assert_eq!(
    open_cenv_v2_secret(889, &env_aad, &sealed, |kek_id, ver| {
      (kek_id == 2002 && ver == 70_000).then_some(&kek_v2)
    }),
    Err(Error::AuthFailed)
  );
  Ok(())
}

#[test]
fn four_stage_pipeline_compression_fallback_aead_and_bitrot() -> Result<(), Box<dyn StdError>> {
  let key = [0x6B_u8; 32];
  let chunk_aad = ChunkAadV2 {
    cluster_id: [0x01_u8; 16],
    tenant_id: 12,
    blob_or_obj_id: [0x09_u8; 16],
    incarnation: 1,
    chunk_or_off: 0,
    is_final_and_flags: CHUNK_AAD_FLAG_FINAL,
  }
  .encode();

  // Simple deterministic RLE compressor for testing stage-1 shrink vs Plain fallback.
  let rle_compress = |plain: &[u8], out: &mut Vec<u8>| -> Result<PipelineCompAlg, Error> {
    let mut i = 0usize;
    while i < plain.len() {
      let b = plain[i];
      let mut run = 1u8;
      while i + usize::from(run) < plain.len() && plain[i + usize::from(run)] == b && run < 255 {
        run += 1;
      }
      out.push(run);
      out.push(b);
      i += usize::from(run);
    }
    Ok(PipelineCompAlg::Lz4)
  };
  let rle_decompress =
    |_alg: PipelineCompAlg, src: &[u8], _raw_len: usize, out: &mut Vec<u8>| -> Result<(), Error> {
      if src.len() % 2 != 0 {
        return Err(Error::CorruptFrame);
      }
      for pair in src.as_chunks::<2>().0 {
        out.resize(out.len() + usize::from(pair[0]), pair[1]);
      }
      Ok(())
    };

  // Case 1: Highly compressible payload retains compressed form before AEAD + CRC32C.
  let compressible = vec![b'A'; 400];
  let sealed_comp = seal_pipeline_with(
    PipelineSealCfg {
      aead_alg: AeadAlg::Aes256Gcm,
      target_comp: PipelineCompAlg::Lz4,
    },
    &key,
    &chunk_aad,
    &compressible,
    rle_compress,
  )?;
  assert_eq!(sealed_comp.comp_alg, PipelineCompAlg::Lz4);
  assert_eq!(
    verify_pipeline_crc32c(&sealed_comp.frame)?,
    sealed_comp.ciphertext_crc32c
  );
  let opened_comp = open_pipeline_with(&key, &chunk_aad, &sealed_comp.frame, 1024, rle_decompress)?;
  assert_eq!(opened_comp, compressible);

  // Case 2: Incompressible payload where compressed >= plain automatically falls back to Raw.
  let incompressible: Vec<u8> = (0..64).map(|i| (i * 37) as u8).collect();
  let sealed_fallback = seal_pipeline_with(
    PipelineSealCfg {
      aead_alg: AeadAlg::ChaCha20Poly1305,
      target_comp: PipelineCompAlg::Lz4,
    },
    &key,
    &chunk_aad,
    &incompressible,
    rle_compress,
  )?;
  assert_eq!(sealed_fallback.comp_alg, PipelineCompAlg::Raw);
  assert_eq!(
    open_pipeline_plain(&key, &chunk_aad, &sealed_fallback.frame, 1024)?,
    incompressible
  );

  // Stage-3 keyless bitrot detection catches ciphertext flip BEFORE AEAD/key is used.
  let mut bitrot = sealed_comp.frame.clone();
  bitrot[PIPELINE_HDR_LEN + 2] ^= 0x01;
  assert_eq!(verify_pipeline_crc32c(&bitrot), Err(Error::CorruptFrame));
  assert_eq!(
    open_pipeline_with(&key, &chunk_aad, &bitrot, 1024, rle_decompress),
    Err(Error::CorruptFrame)
  );

  // Repairing CRC32C after tampering with header raw_len still fails AEAD AuthFailed.
  let mut forged_hdr = sealed_comp.frame.clone();
  forged_hdr[8..12].copy_from_slice(&500_u32.to_le_bytes());
  let crc_end = forged_hdr.len() - PIPELINE_TRAILER_LEN;
  let repaired_crc = crc32c(&forged_hdr[..crc_end]);
  forged_hdr[crc_end..].copy_from_slice(&repaired_crc.to_le_bytes());
  assert_eq!(verify_pipeline_crc32c(&forged_hdr), Ok(repaired_crc));
  assert_eq!(
    open_pipeline_with(&key, &chunk_aad, &forged_hdr, 1024, rle_decompress),
    Err(Error::AuthFailed)
  );

  // Bomb guard rejects oversized raw_len before AEAD or decompression.
  assert_eq!(
    open_pipeline_with(&key, &chunk_aad, &sealed_comp.frame, 100, rle_decompress),
    Err(Error::InvalidRange)
  );

  // Plain pipeline roundtrip works with empty input.
  let empty_sealed = seal_pipeline_plain(AeadAlg::Aes256Gcm, &key, &chunk_aad, &[])?;
  assert_eq!(empty_sealed.comp_alg, PipelineCompAlg::Raw);
  assert_eq!(
    open_pipeline_plain(&key, &chunk_aad, &empty_sealed.frame, 64)?,
    &[]
  );
  Ok(())
}
