use chunk_aead::{
  AeadAlg, Dek, ENV_FORMAT_VER, ENV_HDR_PREFIX_LEN, EnvelopeHeader, Error, KeyWrapper,
  LocalKeyWrapper, MP_ENTRY_LEN, MP_MIN_HDR_LEN, MP_TRAILER_LEN, MpTrailer, PartSpan, WRAP_DEK_LEN,
  decode_mp_header, decode_mp_index, decode_mp_trailer, encode_mp_header, encode_mp_index_trailer,
  mp_header_len, open_chunk_into, open_chunked_all, seal_chunk_into, seal_chunked_into,
  verify_mp_header_trailer,
};
use crc32c_simd::Crc32cHasher;

fn pattern_bytes(len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len);
  for i in 0..len {
    out.push(((i.wrapping_mul(31) ^ (i >> 5)) & 0xff) as u8);
  }
  out
}

fn test_key(seed: u8) -> [u8; 32] {
  let mut key = [0u8; 32];
  for (i, b) in key.iter_mut().enumerate() {
    *b = seed.wrapping_add((i as u8).wrapping_mul(17));
  }
  key
}

#[test]
fn multipart_index_container_roundtrip_and_integrity_checks() -> Result<(), Error> {
  assert_eq!(MP_MIN_HDR_LEN, 10);
  assert_eq!(MP_ENTRY_LEN, 20);

  let tag = b"upload-id-9f8e7d6c";
  let part_cnt = 3u32;
  let hdr_bytes = encode_mp_header(tag)?;
  assert_eq!(mp_header_len(&hdr_bytes[..10])?, hdr_bytes.len());
  assert_eq!(hdr_bytes.len(), MP_MIN_HDR_LEN + tag.len());
  let (decoded_tag, hdr_len) = decode_mp_header(&hdr_bytes)?;
  assert_eq!(decoded_tag, tag);
  assert_eq!(hdr_len, hdr_bytes.len());

  let mut blob = hdr_bytes.clone();
  let part1 = pattern_bytes(100);
  let part2 = pattern_bytes(250);
  let part3 = pattern_bytes(80);
  let parts = [&part1[..], &part2[..], &part3[..]];
  let mut entries = Vec::new();
  let mut plain_off = 0u64;

  for (idx, p) in parts.iter().enumerate() {
    let data_off = blob.len() as u64;
    seal_chunked_into(AeadAlg::Aes256Gcm, 64, &test_key(0x55), tag, p, &mut blob)?;
    let stored_len = blob.len() as u64 - data_off;
    entries.push(PartSpan {
      part_num: (idx + 1) as u32,
      data_off,
      stored_len,
      plain_off,
      plain_len: p.len() as u64,
    });
    plain_off += p.len() as u64;
  }

  let index_off = blob.len() as u64;
  let idx_trailer = encode_mp_index_trailer(&hdr_bytes, &entries, index_off)?;
  assert_eq!(
    idx_trailer.len(),
    entries.len() * MP_ENTRY_LEN + MP_TRAILER_LEN
  );
  blob.extend_from_slice(&idx_trailer);

  let total_len = blob.len() as u64;
  let trailer_slice = &blob[blob.len() - MP_TRAILER_LEN..];
  let tr = decode_mp_trailer(trailer_slice, total_len, MP_MIN_HDR_LEN as u64, 10_000)?;
  assert_eq!(tr.index_off, index_off);
  assert_eq!(tr.part_cnt, part_cnt);
  assert_eq!(
    verify_mp_header_trailer(&hdr_bytes, &tr)?,
    (&tag[..], hdr_len)
  );

  assert_eq!(
    decode_mp_trailer(trailer_slice, total_len, MP_MIN_HDR_LEN as u64, 2),
    Err(Error::TooManyParts {
      count: 3,
      max_parts: 2,
    })
  );

  let idx_slice = &blob[tr.index_off as usize..blob.len() - MP_TRAILER_LEN];
  let decoded_entries = decode_mp_index(&hdr_bytes, idx_slice, &tr)?;
  assert_eq!(decoded_entries, entries);

  // DF2_03: verify 10,000-part index + trailer occupies 200,024 bytes.
  let hdr_10k = encode_mp_header(b"up-10k")?;
  let mut entries_10k = Vec::with_capacity(10_000);
  let mut off_10k = hdr_10k.len() as u64;
  let mut poff_10k = 0u64;
  for i in 1..=10_000u32 {
    entries_10k.push(PartSpan {
      part_num: i,
      data_off: off_10k,
      stored_len: 100,
      plain_off: poff_10k,
      plain_len: 64,
    });
    off_10k += 100;
    poff_10k += 64;
  }
  let idx_10k = encode_mp_index_trailer(&hdr_10k, &entries_10k, off_10k)?;
  assert_eq!(idx_10k.len(), 200_024);

  // DF2_03: tampering 1 bit of CHKMP001 header tag must fail index CRC check.
  let mut bad_hdr = hdr_bytes.clone();
  bad_hdr[10] ^= 0x01;
  assert_eq!(
    decode_mp_index(&bad_hdr, idx_slice, &tr),
    Err(Error::CorruptIndex)
  );

  // Header exceeding trailer.index_off must return InvalidTrailer.
  let overlap_tr = MpTrailer {
    index_off: (hdr_len - 1) as u64,
    ..tr
  };
  assert_eq!(
    verify_mp_header_trailer(&hdr_bytes, &overlap_tr),
    Err(Error::InvalidTrailer)
  );
  assert_eq!(
    decode_mp_index(&hdr_bytes, idx_slice, &overlap_tr),
    Err(Error::InvalidTrailer)
  );

  // DF2_03: injecting a 1-byte gap between parts or before index_off must be rejected.
  let mut gap_entries = entries.clone();
  gap_entries[1].data_off += 1;
  assert_eq!(
    encode_mp_index_trailer(&hdr_bytes, &gap_entries, index_off + 1),
    Err(Error::CorruptIndex)
  );
  assert_eq!(
    encode_mp_index_trailer(&hdr_bytes, &entries, index_off + 1),
    Err(Error::CorruptIndex)
  );

  let mut short_stored = entries.clone();
  short_stored[2].stored_len -= 1;
  let mut raw_gap_idx = Vec::new();
  for e in &short_stored {
    raw_gap_idx.extend_from_slice(&e.part_num.to_be_bytes());
    raw_gap_idx.extend_from_slice(&e.stored_len.to_be_bytes());
    raw_gap_idx.extend_from_slice(&e.plain_len.to_be_bytes());
  }
  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr_bytes);
  hasher.update(&raw_gap_idx);
  hasher.update(&index_off.to_be_bytes());
  hasher.update(&part_cnt.to_be_bytes());
  let gap_tr = MpTrailer {
    index_off,
    part_cnt,
    index_crc: hasher.finalize(),
  };
  assert_eq!(
    decode_mp_index(&hdr_bytes, &raw_gap_idx, &gap_tr),
    Err(Error::CorruptIndex)
  );

  // Reject zero/duplicate part_num.
  let mut dup_part = entries.clone();
  dup_part[1].part_num = dup_part[0].part_num;
  assert_eq!(
    encode_mp_index_trailer(&hdr_bytes, &dup_part, index_off),
    Err(Error::CorruptIndex)
  );
  dup_part[0].part_num = 0;
  assert_eq!(
    encode_mp_index_trailer(&hdr_bytes, &dup_part, index_off),
    Err(Error::CorruptIndex)
  );

  // Tamper index CRC check.
  let mut bad_idx = idx_slice.to_vec();
  bad_idx[0] ^= 1;
  assert_eq!(
    decode_mp_index(&hdr_bytes, &bad_idx, &tr),
    Err(Error::CorruptIndex)
  );

  Ok(())
}

#[test]
fn envelope_hkdf_wrapping_rotation_retire_and_tamper() -> Result<(), Error> {
  assert_eq!(ENV_FORMAT_VER, 1);
  assert_eq!(ENV_HDR_PREFIX_LEN, 12);

  let k1 = test_key(0xa1);
  let k2 = test_key(0xb2);
  let aad_obj1 = b"bucket=42\0key=secrets/payroll.csv\0alg=AES256";
  let aad_obj2 = b"bucket=42\0key=secrets/other.csv\0alg=AES256";

  let mut wrapper = LocalKeyWrapper::new(AeadAlg::Aes256Gcm, 1, k1)?;
  let dek1 = Dek::generate()?;
  assert_eq!(format!("{dek1:?}"), "Dek([REDACTED])");

  // AR93_02: salt(32) || ct(32) || tag(16) = 80B; two wraps produce distinct salt & ct.
  let env1_a = wrapper.wrap_dek(aad_obj1, &dek1)?;
  let env1_b = wrapper.wrap_dek(aad_obj1, &dek1)?;
  assert_eq!(env1_a.key_ver, 1);
  assert_eq!(env1_a.alg_tag, AeadAlg::Aes256Gcm.tag());
  assert_eq!(env1_a.wrapped_dek.len(), WRAP_DEK_LEN);
  assert_ne!(env1_a.wrapped_dek, env1_b.wrapped_dek);

  // DF2_04: EnvelopeHeader encode/decode roundtrip, version check, and consistent alg_tag contract.
  let encoded_env = env1_a.encode()?;
  assert_eq!(encoded_env.len(), ENV_HDR_PREFIX_LEN + WRAP_DEK_LEN);
  assert_eq!(encoded_env[4], ENV_FORMAT_VER);
  let decoded_env = EnvelopeHeader::decode(&encoded_env)?;
  assert_eq!(decoded_env, env1_a);

  // Flipping format version byte or supplying legacy 11-byte header must fail decode.
  let mut bad_fmt_ver = encoded_env.clone();
  bad_fmt_ver[4] ^= 0x01;
  assert_eq!(
    EnvelopeHeader::decode(&bad_fmt_ver),
    Err(Error::InvalidEnvelope)
  );
  let legacy_11b = b"CENV\x01\0\0\0\x01\0\x00";
  assert_eq!(
    EnvelopeHeader::decode(legacy_11b),
    Err(Error::InvalidEnvelope)
  );

  // alg_tag == 0 and empty wrapped_dek rejected symmetrically in encode and decode.
  let zero_alg_env = EnvelopeHeader {
    alg_tag: 0,
    key_ver: 1,
    wrapped_dek: vec![0xaa; 16],
  };
  assert_eq!(zero_alg_env.encode(), Err(Error::InvalidEnvelope));
  assert_eq!(
    EnvelopeHeader::decode(b"CENV\x01\x00\0\0\0\x01\0\x01\xaa"),
    Err(Error::InvalidEnvelope)
  );
  let empty_env = EnvelopeHeader {
    alg_tag: 1,
    key_ver: 1,
    wrapped_dek: Vec::new(),
  };
  assert_eq!(empty_env.encode(), Err(Error::InvalidEnvelope));
  assert_eq!(
    EnvelopeHeader::decode(b"CENV\x01\x01\0\0\0\x01\0\x00"),
    Err(Error::InvalidEnvelope)
  );

  // Non-zero external KMS scheme tag (e.g. 7) encodes and decodes symmetrically,
  // while LocalKeyWrapper still rejects unsupported alg_tag.
  let kms_env = EnvelopeHeader {
    alg_tag: 7,
    key_ver: 3,
    wrapped_dek: vec![0x5au8; 32],
  };
  let kms_raw = kms_env.encode()?;
  assert_eq!(EnvelopeHeader::decode(&kms_raw)?, kms_env);
  assert_eq!(
    wrapper.unwrap_dek(aad_obj1, &kms_env),
    Err(Error::InvalidEnvelope)
  );

  // Rotate master key to v2 while retaining v1 for historical unwraps, then promote/retire.
  assert_eq!(
    wrapper.add_legacy_key(1, k1),
    Err(Error::DuplicateKeyVersion(1))
  );
  wrapper.set_active_key(2, k2)?;
  assert_eq!(wrapper.active_ver(), 2);

  let unwrapped1 = wrapper.unwrap_dek(aad_obj1, &decoded_env)?;
  assert_eq!(unwrapped1.as_bytes(), dek1.as_bytes());

  wrapper.promote_key(1)?;
  assert_eq!(wrapper.active_ver(), 1);
  wrapper.promote_key(2)?;
  assert_eq!(wrapper.active_ver(), 2);

  let dek2 = Dek::generate()?;
  let env2 = wrapper.wrap_dek(aad_obj2, &dek2)?;
  assert_eq!(env2.key_ver, 2);
  assert_eq!(
    wrapper.unwrap_dek(aad_obj2, &env2)?.as_bytes(),
    dek2.as_bytes()
  );

  // Tamper salt, ct, tag, aad, key_ver, alg_tag -> all rejected.
  assert_eq!(
    wrapper.unwrap_dek(aad_obj2, &env1_a),
    Err(Error::AuthFailed)
  );
  let mut bad_ver = env1_a.clone();
  bad_ver.key_ver = 2;
  assert_eq!(
    wrapper.unwrap_dek(aad_obj1, &bad_ver),
    Err(Error::AuthFailed)
  );
  let mut bad_alg = env1_a.clone();
  bad_alg.alg_tag = AeadAlg::ChaCha20Poly1305.tag();
  assert_eq!(
    wrapper.unwrap_dek(aad_obj1, &bad_alg),
    Err(Error::InvalidEnvelope)
  );
  for pos in [0usize, 15, 31, 32, 48, WRAP_DEK_LEN - 1] {
    let mut bad_ct = env1_a.clone();
    bad_ct.wrapped_dek[pos] ^= 0x01;
    assert_eq!(
      wrapper.unwrap_dek(aad_obj1, &bad_ct),
      Err(Error::AuthFailed)
    );
  }

  // Retiring active key fails; retiring historical v1 removes it.
  assert_eq!(wrapper.retire_key(2), Err(Error::ActiveKeyVersion(2)));
  wrapper.retire_key(1)?;
  assert_eq!(
    wrapper.unwrap_dek(aad_obj1, &env1_a),
    Err(Error::UnknownKeyVersion(1))
  );

  // End-to-end envelope payload sealing and opening using unwrapped DEK.
  let payload = b"confidential ledger rows";
  let mut sealed = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    64 * 1024,
    &dek2,
    aad_obj2,
    payload,
    &mut sealed,
  )?;
  let recovered_dek = wrapper.unwrap_dek(aad_obj2, &env2)?;
  let mut plain = Vec::new();
  open_chunked_all(&recovered_dek, aad_obj2, &sealed, &mut plain)?;
  assert_eq!(plain, payload);

  // Standalone single chunk helper smoke check.
  let mut single = Vec::new();
  seal_chunk_into(
    AeadAlg::ChaCha20Poly1305,
    &dek2,
    aad_obj2,
    7,
    payload,
    &mut single,
  )?;
  let mut single_dec = Vec::new();
  open_chunk_into(
    AeadAlg::ChaCha20Poly1305,
    &dek2,
    aad_obj2,
    7,
    &single,
    &mut single_dec,
  )?;
  assert_eq!(single_dec, payload);

  Ok(())
}
