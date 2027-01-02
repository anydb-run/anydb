use std::error::Error as StdError;

use blob_pack::{
  Error, MAX_DIGEST_ALG, NEEDLE_FLAG_COMPRESSED, NEEDLE_HDR_V2_LEN, NeedleAlgFlags,
  PACK_FLAG_COMPRESSED_NEEDLES, PACK_FLAG_CONTENT_DIGEST, PACK_FLAG_ENCRYPTED_NEEDLES,
  PACK_FLAG_HAS_ENVELOPE, PACK_INCOMPAT_ENVELOPE_REQUIRED, PACK_INCOMPAT_NEEDLE_ALG, PackBuilderV2,
  PackTrailerV2, PackV2Opts, PackViewV2, TRAILER_V2_LEN, VERSION_V2, decode_needle_record_v2,
  decode_needle_record_v2_checked,
};
use crc32c_simd::crc32c;

#[test]
fn blpk_v2_needle_alg_flags_content_digest_and_envelope_tail() -> Result<(), Box<dyn StdError>> {
  let mut builder = PackBuilderV2::new(404, 6)?;
  let alg_lz4_aes = NeedleAlgFlags::new(1, 1, 1, 0);
  let alg_zstd_raw = NeedleAlgFlags::new(2, 0, 1, 0);

  let span1 = builder.push(10, b"raw-needle-payload")?;
  let span2 = builder.push_encoded(20, 4096, b"compressed-and-encrypted-body", alg_lz4_aes)?;
  let span3 = builder.push_encoded(30, 2048, b"zstd-body", alg_zstd_raw)?;

  assert_eq!(span1.offset % 64, 0);
  assert_eq!(span2.offset % 64, 0);
  assert_eq!(span3.offset % 64, 0);
  assert_eq!(span2.raw_len, 4096);
  assert_eq!(
    span2.record_len as usize - span2.stored_len as usize,
    NEEDLE_HDR_V2_LEN
  );
  assert_eq!(span2.alg_flags, alg_lz4_aes);

  let envelope = b"CENVv2-wrapped-pack-dek-metadata";
  let digest = [0xAB_u8; 16];
  let raw = builder.finish(PackV2Opts {
    digest_alg: 1,
    content_digest: digest,
    envelope_tail: envelope,
    flags: 0,
    incompat_flags: PACK_INCOMPAT_ENVELOPE_REQUIRED,
  })?;

  let view = PackViewV2::from_bytes(&raw)?;
  let tr = view.trailer();
  assert_eq!(tr.version, VERSION_V2);
  assert_eq!(tr.digest_alg, 1);
  assert_eq!(tr.content_digest, digest);
  assert_eq!(view.envelope(), Some(envelope.as_slice()));
  assert_ne!(tr.flags & PACK_FLAG_HAS_ENVELOPE, 0);
  assert_ne!(tr.flags & PACK_FLAG_COMPRESSED_NEEDLES, 0);
  assert_ne!(tr.flags & PACK_FLAG_ENCRYPTED_NEEDLES, 0);
  assert_ne!(tr.flags & PACK_FLAG_CONTENT_DIGEST, 0);
  assert_ne!(tr.incompat_flags & PACK_INCOMPAT_ENVELOPE_REQUIRED, 0);
  assert_ne!(tr.incompat_flags & PACK_INCOMPAT_NEEDLE_ALG, 0);

  let (h1, p1) = view.get(10)?.unwrap();
  assert_eq!(h1.raw_len, b"raw-needle-payload".len() as u32);
  assert_eq!(h1.alg_flags, NeedleAlgFlags::RAW);
  assert_eq!(p1, b"raw-needle-payload");

  let (h2, p2) = view.get(20)?.unwrap();
  assert_eq!(h2.raw_len, 4096);
  assert_eq!(h2.alg_flags.comp_alg(), 1);
  assert_eq!(h2.alg_flags.enc_alg(), 1);
  assert_eq!(h2.alg_flags.digest_alg(), 1);
  assert_eq!(p2, b"compressed-and-encrypted-body");

  let (h3, p3) = view.get(30)?.unwrap();
  assert_eq!(h3.raw_len, 2048);
  assert_eq!(h3.alg_flags.comp_alg(), 2);
  assert_eq!(h3.alg_flags.enc_alg(), 0);
  assert_eq!(p3, b"zstd-body");

  assert_eq!(view.get(999)?, None);

  // Single-IO needle verification catches bitflip in header or payload.
  let rec2_off = span2.offset as usize;
  let rec2_end = rec2_off + span2.record_len as usize;
  let mut bad_needle = raw[rec2_off..rec2_end].to_vec();
  bad_needle[16] ^= 0x01; // flip alg_flags byte
  assert_eq!(
    decode_needle_record_v2(&bad_needle, 20, span2.raw_len, span2.stored_len),
    Err(Error::ChecksumMismatch)
  );

  // Corrupt envelope tail fails ChecksumMismatch.
  let mut bad_env = raw.clone();
  let env_byte = bad_env.len() - TRAILER_V2_LEN - 1;
  bad_env[env_byte] ^= 0x01;
  assert!(matches!(
    PackViewV2::from_bytes(&bad_env),
    Err(Error::ChecksumMismatch)
  ));

  // Unknown incompat_flags bit with repaired trailer CRC32C is rejected.
  let mut bad_incompat = raw;
  let t_off = bad_incompat.len() - TRAILER_V2_LEN;
  let bad_bits = tr.incompat_flags | (1 << 7);
  bad_incompat[t_off + 8..t_off + 10].copy_from_slice(&bad_bits.to_le_bytes());
  let crc = crc32c(&bad_incompat[t_off..t_off + TRAILER_V2_LEN - 4]);
  bad_incompat[t_off + TRAILER_V2_LEN - 4..].copy_from_slice(&crc.to_le_bytes());
  assert_eq!(
    PackTrailerV2::decode(&bad_incompat[t_off..]),
    Err(Error::InvalidFormat)
  );
  Ok(())
}

#[test]
fn blpk_v2_sets_incompat_needle_alg_when_only_later_needle_sets_digest_alg()
-> Result<(), Box<dyn StdError>> {
  let mut builder = PackBuilderV2::new(405, 6)?;
  let digest_only = NeedleAlgFlags::new(0, 0, 1, 0);

  let span0 = builder.push(1, b"needle-zero-raw")?;
  let span1 = builder.push_encoded(2, 16, b"needle-one-digst", digest_only)?;
  assert_eq!(span0.alg_flags, NeedleAlgFlags::RAW);
  assert_eq!(span1.alg_flags, digest_only);

  let raw = builder.finish(PackV2Opts::default())?;
  let view = PackViewV2::from_bytes(&raw)?;
  let tr = view.trailer();
  assert_ne!(tr.incompat_flags & PACK_INCOMPAT_NEEDLE_ALG, 0);

  let (h0, p0) = view.get(1)?.unwrap();
  assert_eq!(h0.alg_flags, NeedleAlgFlags::RAW);
  assert_eq!(p0, b"needle-zero-raw");

  let (h1, p1) = view.get(2)?.unwrap();
  assert_eq!(h1.alg_flags, digest_only);
  assert_eq!(p1, b"needle-one-digst");
  Ok(())
}

#[test]
fn blpk_v2_trailer_and_needle_alg_consistency_rejects_tampering() -> Result<(), Box<dyn StdError>> {
  let mut builder = PackBuilderV2::new(406, 6)?;
  let comp_alg = NeedleAlgFlags::new(1, 0, 1, 0);
  let span = builder.push_encoded(7, 128, b"compressed-body", comp_alg)?;
  let raw = builder.finish(PackV2Opts::default())?;
  let t_off = raw.len() - TRAILER_V2_LEN;
  let base_trailer = PackTrailerV2::decode(&raw[t_off..])?;

  let mut bad_digest = base_trailer;
  bad_digest.digest_alg = MAX_DIGEST_ALG + 1;
  assert_eq!(bad_digest.encode(), Err(Error::InvalidFormat));

  let mut bad_digest_flag = base_trailer;
  bad_digest_flag.flags |= PACK_FLAG_CONTENT_DIGEST;
  assert_eq!(bad_digest_flag.encode(), Err(Error::InvalidFormat));

  let mut bad_digest_bytes = base_trailer;
  bad_digest_bytes.content_digest = [1_u8; 16];
  assert_eq!(bad_digest_bytes.encode(), Err(Error::InvalidFormat));

  let mut bad_env_crc = base_trailer;
  bad_env_crc.envelope_crc32c = 0x1234_5678;
  assert_eq!(bad_env_crc.encode(), Err(Error::InvalidFormat));

  let mut bad_env_flag = base_trailer;
  bad_env_flag.flags |= PACK_FLAG_HAS_ENVELOPE;
  assert_eq!(bad_env_flag.encode(), Err(Error::InvalidFormat));

  let mut bad_incompat_flag = base_trailer;
  bad_incompat_flag.incompat_flags &= !PACK_INCOMPAT_NEEDLE_ALG;
  assert_eq!(bad_incompat_flag.encode(), Err(Error::InvalidFormat));

  // Verify `decode` catches raw trailer violations even with valid CRC32C.
  let mut raw_bad_crc = raw.clone();
  raw_bad_crc[t_off + 5] = MAX_DIGEST_ALG + 1;
  let tcrc = crc32c(&raw_bad_crc[t_off..t_off + TRAILER_V2_LEN - 4]);
  raw_bad_crc[t_off + TRAILER_V2_LEN - 4..].copy_from_slice(&tcrc.to_le_bytes());
  assert_eq!(
    PackTrailerV2::decode(&raw_bad_crc[t_off..]),
    Err(Error::InvalidFormat)
  );

  let mut raw_bad_env_crc = raw.clone();
  raw_bad_env_crc[t_off + 40..t_off + 44].copy_from_slice(&0xdead_beef_u32.to_le_bytes());
  let ecrc = crc32c(&raw_bad_env_crc[t_off..t_off + TRAILER_V2_LEN - 4]);
  raw_bad_env_crc[t_off + TRAILER_V2_LEN - 4..].copy_from_slice(&ecrc.to_le_bytes());
  assert_eq!(
    PackTrailerV2::decode(&raw_bad_env_crc[t_off..]),
    Err(Error::InvalidFormat)
  );

  // Rewrite needle header `alg_flags` to a different valid value with repaired needle CRC32C:
  // `PackViewV2::get` must reject the index/header mismatch as `Error::InvalidLayout`.
  let rec_off = span.offset as usize;
  let rec_end = rec_off + span.record_len as usize;
  let mut tampered = raw;
  let swapped_alg = NeedleAlgFlags::new(2, 0, 1, 0);
  tampered[rec_off + 16..rec_off + 18].copy_from_slice(&swapped_alg.0.to_le_bytes());
  let mut hc = crc32c(&tampered[rec_off..rec_off + 20]);
  hc = crc32c_simd::crc32c_append(hc, &tampered[rec_off + NEEDLE_HDR_V2_LEN..rec_end]);
  tampered[rec_off + 20..rec_off + 24].copy_from_slice(&hc.to_le_bytes());

  assert_eq!(
    decode_needle_record_v2_checked(
      &tampered[rec_off..rec_end],
      7,
      span.raw_len,
      span.stored_len,
      comp_alg,
    ),
    Err(Error::InvalidLayout)
  );
  let view = PackViewV2::from_bytes(&tampered)?;
  assert_eq!(view.get(7), Err(Error::InvalidLayout));

  // Inconsistent NeedleAlgFlags (compressed flag without comp_alg) is rejected by builder.
  let mut bad_builder = PackBuilderV2::new(407, 6)?;
  assert_eq!(
    bad_builder.push_encoded(1, 10, b"x", NeedleAlgFlags(NEEDLE_FLAG_COMPRESSED)),
    Err(Error::InvalidFormat)
  );
  Ok(())
}
