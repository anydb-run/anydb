use chunk_aead::{
  AeadAlg, CHUNK_HDR_LEN, CHUNK_TAG_LEN, ChunkCfg, ChunkCoalescer, ChunkHeader,
  DEFAULT_CHUNK_PLAIN_LEN, DEFAULT_OUT_COALESCE_LEN, Error, MAX_CHUNK_PLAIN_LEN,
  MAX_OUT_COALESCE_LEN, SliceReq, open_chunked_all, open_chunked_slice, seal_chunked_into,
};
use crc32c_simd::crc32c;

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
fn boundary_roundtrip_both_algs() -> Result<(), Error> {
  let key = test_key(0x42);
  let aad = b"tenant-1/bucket-alpha/object-key";
  let sizes = [
    0usize,
    1,
    64 * 1024 - 1,
    64 * 1024,
    64 * 1024 + 1,
    192 * 1024 + 777,
  ];

  for alg in [AeadAlg::Aes256Gcm, AeadAlg::ChaCha20Poly1305] {
    for &sz in &sizes {
      let plain = pattern_bytes(sz);
      let mut sealed = Vec::new();
      seal_chunked_into(alg, DEFAULT_CHUNK_PLAIN_LEN, &key, aad, &plain, &mut sealed)?;

      let hdr = ChunkHeader::decode(&sealed)?;
      assert_eq!(hdr.alg, alg);
      assert_eq!(hdr.chunk_plain_len, DEFAULT_CHUNK_PLAIN_LEN);
      assert_eq!(hdr.plain_len, sz as u64);
      assert_eq!(hdr.total_sealed_len()?, sealed.len() as u64);

      let mut dec = Vec::new();
      open_chunked_all(&key, aad, &sealed, &mut dec)?;
      assert_eq!(dec, plain);
    }
  }
  Ok(())
}

#[test]
fn cross_chunk_range_slice_and_single_chunk_direct() -> Result<(), Error> {
  let key = test_key(0x9a);
  let aad = b"range-aad";
  let chunk_len = 1024u32;
  let plain = pattern_bytes(4500);

  for alg in [AeadAlg::Aes256Gcm, AeadAlg::ChaCha20Poly1305] {
    let mut sealed = Vec::new();
    seal_chunked_into(alg, chunk_len, &key, aad, &plain, &mut sealed)?;
    let hdr = ChunkHeader::decode(&sealed)?;

    let ranges = [
      (0u64, 0u64),
      (0, 1023),
      (1024, 2047),
      (100, 900),
      (900, 1200),
      (1023, 3072),
      (4096, 4499),
      (0, 4499),
    ];

    for (start, end) in ranges {
      let (req, span) = hdr.slice_req(start, end)?;
      let s_off = span.sealed_off as usize;
      let s_end = s_off + span.sealed_len as usize;
      let mut out = Vec::new();
      open_chunked_slice(&key, aad, req, &sealed[s_off..s_end], &mut out)?;
      assert_eq!(out, &plain[start as usize..=end as usize]);
    }
  }
  Ok(())
}

#[test]
fn tamper_and_header_truncation_attacks_are_rejected() -> Result<(), Error> {
  let key = test_key(0x11);
  let wrong_key = test_key(0x12);
  let aad = b"integrity-aad";
  let plain = pattern_bytes(192 * 1024);

  let mut sealed = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    DEFAULT_CHUNK_PLAIN_LEN,
    &key,
    aad,
    &plain,
    &mut sealed,
  )?;

  // Flip header bytes (magic, alg, reserved, chunk_plain_len, plain_len, nonce_prefix) and chunk bytes.
  let mut positions: Vec<usize> = (0..CHUNK_HDR_LEN).collect();
  positions.extend(CHUNK_HDR_LEN..CHUNK_HDR_LEN + 20);
  positions.extend([
    CHUNK_HDR_LEN + 32_768,
    CHUNK_HDR_LEN + 65_536 + 5,
    sealed.len() - 1,
    sealed.len() - 16,
  ]);
  for pos in positions {
    let mut tampered = sealed.clone();
    tampered[pos] ^= 0x01;
    let mut out = b"keep-prefix".to_vec();
    let res = open_chunked_all(&key, aad, &tampered, &mut out);
    assert!(res.is_err(), "tamper at byte {pos} should fail");
    assert_eq!(out, b"keep-prefix");
  }

  // Attack 1 (AR93_01): silent chunk-boundary truncation (rewrite plain_len to 1 or 2 chunks + truncate).
  for keep_chunks in [1u64, 2u64] {
    let new_plain_len = keep_chunks * u64::from(DEFAULT_CHUNK_PLAIN_LEN);
    let trunc_len =
      CHUNK_HDR_LEN + (keep_chunks as usize) * (DEFAULT_CHUNK_PLAIN_LEN as usize + CHUNK_TAG_LEN);
    let mut truncated = sealed[..trunc_len].to_vec();
    truncated[16..24].copy_from_slice(&new_plain_len.to_be_bytes());
    let mut out = b"prefix".to_vec();
    assert_eq!(
      open_chunked_all(&key, aad, &truncated, &mut out),
      Err(Error::AuthFailed)
    );
    assert_eq!(out, b"prefix");
  }

  // Attack 2 (AR93_01): zero-byte container forgery (header-only 36B and wrong-key/aad 52B).
  let fake_hdr = ChunkHeader::new(AeadAlg::Aes256Gcm, DEFAULT_CHUNK_PLAIN_LEN, 0)?.encode();
  let mut out = Vec::new();
  assert_eq!(
    open_chunked_all(&wrong_key, b"wrong", &fake_hdr, &mut out),
    Err(Error::CorruptFrame)
  );
  let mut empty_sealed = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    DEFAULT_CHUNK_PLAIN_LEN,
    &key,
    aad,
    &[],
    &mut empty_sealed,
  )?;
  assert_eq!(empty_sealed.len(), CHUNK_HDR_LEN + CHUNK_TAG_LEN);
  assert_eq!(
    open_chunked_all(&wrong_key, aad, &empty_sealed, &mut out),
    Err(Error::AuthFailed)
  );
  assert_eq!(
    open_chunked_all(&key, b"wrong-aad", &empty_sealed, &mut out),
    Err(Error::AuthFailed)
  );

  // Attack 3 (AR93_01): single-chunk header chunk_plain_len amplification.
  let mut small_sealed = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    DEFAULT_CHUNK_PLAIN_LEN,
    &key,
    aad,
    &[0x55u8; 100],
    &mut small_sealed,
  )?;
  small_sealed[12..16].copy_from_slice(&(131_072u32).to_be_bytes());
  assert_eq!(
    open_chunked_all(&key, aad, &small_sealed, &mut out),
    Err(Error::AuthFailed)
  );

  // Attack 4 (AR93_01): is_final boundary forgery via SliceReq.
  let hdr = ChunkHeader::decode(&sealed)?;
  let chunk0_end = CHUNK_HDR_LEN + DEFAULT_CHUNK_PLAIN_LEN as usize + CHUNK_TAG_LEN;
  let mut fake_final_req = SliceReq {
    alg: hdr.alg,
    chunk_plain_len: hdr.chunk_plain_len,
    plain_len: u64::from(DEFAULT_CHUNK_PLAIN_LEN),
    nonce_prefix: hdr.nonce_prefix,
    first_chunk: 0,
    start: 0,
    end: u64::from(DEFAULT_CHUNK_PLAIN_LEN) - 1,
  };
  let mut prefix_out = b"stay".to_vec();
  assert_eq!(
    open_chunked_slice(
      &key,
      aad,
      fake_final_req,
      &sealed[CHUNK_HDR_LEN..chunk0_end],
      &mut prefix_out,
    ),
    Err(Error::AuthFailed)
  );
  assert_eq!(prefix_out, b"stay");

  // Middle chunk claimed non-final on final chunk slice must also fail.
  fake_final_req.plain_len = 256 * 1024;
  fake_final_req.first_chunk = 2;
  fake_final_req.start = 2 * u64::from(DEFAULT_CHUNK_PLAIN_LEN);
  fake_final_req.end = fake_final_req.start + u64::from(DEFAULT_CHUNK_PLAIN_LEN) - 1;
  let chunk2_start = CHUNK_HDR_LEN + 2 * (DEFAULT_CHUNK_PLAIN_LEN as usize + CHUNK_TAG_LEN);
  assert_eq!(
    open_chunked_slice(
      &key,
      aad,
      fake_final_req,
      &sealed[chunk2_start..],
      &mut prefix_out,
    ),
    Err(Error::AuthFailed)
  );
  assert_eq!(prefix_out, b"stay");

  // Wrong key, wrong AAD, truncation, trailing byte, and partial error rollback on multi-chunk slice.
  assert_eq!(
    open_chunked_all(&wrong_key, aad, &sealed, &mut out),
    Err(Error::AuthFailed)
  );
  assert_eq!(
    open_chunked_all(&key, b"wrong-aad", &sealed, &mut out),
    Err(Error::AuthFailed)
  );
  assert!(open_chunked_all(&key, aad, &sealed[..sealed.len() - 1], &mut out).is_err());

  let mut extended = sealed.clone();
  extended.push(0);
  assert_eq!(
    open_chunked_all(&key, aad, &extended, &mut out),
    Err(Error::CorruptFrame)
  );

  // Tamper chunk 1 in a 2-chunk slice: chunk 0 plaintext must be scrubbed from `out`.
  let mut bad_multi = sealed.clone();
  let last = bad_multi.len() - 1;
  bad_multi[last] ^= 0x80;
  let (req, span) = hdr.slice_req(100, 192 * 1024 - 100)?;
  let mut keep = b"preserve".to_vec();
  assert_eq!(
    open_chunked_slice(
      &key,
      aad,
      req,
      &bad_multi[span.sealed_off as usize..span.sealed_off as usize + span.sealed_len as usize],
      &mut keep,
    ),
    Err(Error::AuthFailed)
  );
  assert_eq!(keep, b"preserve");

  Ok(())
}

#[test]
fn chunk_size_bounds_and_coalescer_len_guards() -> Result<(), Error> {
  let key = test_key(0x22);
  let aad = b"bounds-aad";

  // AR93_03: ChunkHeader::new / decode / ChunkCfg::validate upper bounds.
  assert_eq!(
    ChunkHeader::new(AeadAlg::Aes256Gcm, 0, 10),
    Err(Error::InvalidChunkSize)
  );
  assert_eq!(
    ChunkHeader::new(AeadAlg::Aes256Gcm, MAX_CHUNK_PLAIN_LEN + 1, 10),
    Err(Error::InvalidChunkSize)
  );
  assert_eq!(
    ChunkHeader::new(AeadAlg::Aes256Gcm, u32::MAX, 10),
    Err(Error::InvalidChunkSize)
  );

  let mut raw_bad = ChunkHeader::new(AeadAlg::Aes256Gcm, 64 * 1024, 10)?.encode();
  raw_bad[12..16].copy_from_slice(&(MAX_CHUNK_PLAIN_LEN + 1).to_be_bytes());
  assert_eq!(ChunkHeader::decode(&raw_bad), Err(Error::InvalidChunkSize));
  raw_bad[12..16].copy_from_slice(&u32::MAX.to_be_bytes());
  assert_eq!(ChunkHeader::decode(&raw_bad), Err(Error::InvalidChunkSize));

  let cfg_bad_chunk = ChunkCfg {
    alg: AeadAlg::Aes256Gcm,
    chunk_plain_len: MAX_CHUNK_PLAIN_LEN + 1,
    out_coalesce_len: DEFAULT_OUT_COALESCE_LEN,
  };
  assert_eq!(cfg_bad_chunk.validate(), Err(Error::InvalidChunkSize));

  let cfg_bad_win = ChunkCfg {
    alg: AeadAlg::Aes256Gcm,
    chunk_plain_len: DEFAULT_CHUNK_PLAIN_LEN,
    out_coalesce_len: MAX_OUT_COALESCE_LEN + 1,
  };
  assert_eq!(cfg_bad_win.validate(), Err(Error::InvalidChunkSize));

  // AR93_03: ChunkCoalescer rejects under-push and over-push against expected_plain_len.
  let mut co_over = ChunkCoalescer::new(ChunkCfg::default(), Some((&key, aad)), 100)?;
  assert_eq!(
    co_over.push_plain_step(&[1u8; 101]),
    Err(Error::PlainLenMismatch)
  );
  assert_eq!(
    co_over.push_owned_chunk(vec![1u8; 101]),
    Err(Error::PlainLenMismatch)
  );

  let mut co_short = ChunkCoalescer::new(ChunkCfg::default(), Some((&key, aad)), 100)?;
  assert_eq!(co_short.push_plain_step(&[2u8; 90])?, 90);
  assert_eq!(co_short.finish(), Err(Error::PlainLenMismatch));
  assert!(!co_short.is_eof());
  assert_eq!(co_short.push_plain_step(&[2u8; 10])?, 10);
  co_short.finish()?;
  assert!(co_short.is_eof());

  // Empty stream via ChunkCoalescer produces authenticated 52-byte container.
  let mut co_empty = ChunkCoalescer::new(ChunkCfg::default(), Some((&key, aad)), 0)?;
  assert_eq!(co_empty.push_plain_step(&[1]), Err(Error::PlainLenMismatch));
  co_empty.finish()?;
  let mut sealed_empty = Vec::new();
  while let Some(c) = co_empty.pop_ready_chunk() {
    sealed_empty.extend_from_slice(&c);
  }
  assert_eq!(sealed_empty.len(), CHUNK_HDR_LEN + CHUNK_TAG_LEN);
  let mut dec_empty = Vec::new();
  open_chunked_all(&key, aad, &sealed_empty, &mut dec_empty)?;
  assert!(dec_empty.is_empty());

  Ok(())
}

#[test]
fn coalescer_exact_capacity_and_5mib_roundtrip() -> Result<(), Error> {
  let key = test_key(0x73);
  let aad = b"stream-coalescer-aad";
  let plain_len = 5 * 1024 * 1024 + 13_579;
  let plain = pattern_bytes(plain_len);
  let cfg = ChunkCfg::default();

  let mut coalescer = ChunkCoalescer::new(cfg, Some((&key, aad)), plain_len as u64)?;
  let mut stored = Vec::with_capacity(plain_len + 4096);
  let mut popped_chunks = Vec::new();

  let step_sizes = [7usize, 1024, 65_537, 300_000, 1_048_576, 511];
  let mut off = 0usize;
  let mut step_i = 0usize;
  while off < plain.len() {
    while let Some(chunk) = coalescer.pop_ready_chunk() {
      assert_eq!(chunk.len(), DEFAULT_OUT_COALESCE_LEN);
      assert_eq!(chunk.capacity(), DEFAULT_OUT_COALESCE_LEN);
      stored.extend_from_slice(&chunk);
      popped_chunks.push(chunk.len());
    }
    if coalescer.pump_pending()? {
      continue;
    }
    let step = step_sizes[step_i % step_sizes.len()].min(plain.len() - off);
    step_i += 1;
    coalescer.push_owned_chunk(plain[off..off + step].to_vec())?;
    off += step;
  }

  while coalescer.pump_pending()? {
    while let Some(chunk) = coalescer.pop_ready_chunk() {
      assert_eq!(chunk.len(), DEFAULT_OUT_COALESCE_LEN);
      assert_eq!(chunk.capacity(), DEFAULT_OUT_COALESCE_LEN);
      stored.extend_from_slice(&chunk);
      popped_chunks.push(chunk.len());
    }
  }

  coalescer.finish()?;
  while let Some(chunk) = coalescer.pop_ready_chunk() {
    assert!(chunk.len() <= DEFAULT_OUT_COALESCE_LEN);
    assert!(chunk.capacity() <= DEFAULT_OUT_COALESCE_LEN);
    stored.extend_from_slice(&chunk);
    popped_chunks.push(chunk.len());
  }

  assert!(coalescer.is_eof());
  assert!(!popped_chunks.is_empty());
  let stats = coalescer.into_stats();
  assert_eq!(stats.plain_total, plain_len as u64);
  assert_eq!(stats.stored_total, stored.len() as u64);
  assert_eq!(stats.crc32c, crc32c(&stored));

  let hdr = ChunkHeader::decode(&stored)?;
  assert_eq!(hdr.total_sealed_len()?, stats.stored_total);

  let mut decrypted = Vec::new();
  open_chunked_all(&key, aad, &stored, &mut decrypted)?;
  assert_eq!(decrypted, plain);
  Ok(())
}

#[test]
fn coalescer_passthrough_and_tiny_window() -> Result<(), Error> {
  let plain = pattern_bytes(600_000);
  let mut co = ChunkCoalescer::new(ChunkCfg::default(), None, plain.len() as u64)?;
  let mut out = Vec::new();
  for piece in plain.chunks(100_000) {
    co.push_owned_chunk(piece.to_vec())?;
    while co.pump_pending()? {
      while let Some(c) = co.pop_ready_chunk() {
        assert_eq!(c.len(), DEFAULT_OUT_COALESCE_LEN);
        assert_eq!(c.capacity(), DEFAULT_OUT_COALESCE_LEN);
        out.extend_from_slice(&c);
      }
    }
  }
  co.finish()?;
  while let Some(c) = co.pop_ready_chunk() {
    out.extend_from_slice(&c);
  }
  let stats = co.into_stats();
  assert_eq!(out, plain);
  assert_eq!(stats.plain_total, plain.len() as u64);
  assert_eq!(stats.stored_total, plain.len() as u64);

  // Tiny coalescing window smaller than CHUNK_HDR_LEN (36 bytes) and chunk size.
  let key = test_key(0x33);
  let tiny_plain = pattern_bytes(100);
  let tiny_cfg = ChunkCfg {
    alg: AeadAlg::ChaCha20Poly1305,
    chunk_plain_len: 32,
    out_coalesce_len: 16,
  };
  let mut tiny_co = ChunkCoalescer::new(tiny_cfg, Some((&key, b"tiny")), tiny_plain.len() as u64)?;
  tiny_co.push_owned_chunk(tiny_plain.clone())?;
  let mut sealed = Vec::new();
  while tiny_co.pump_pending()? {
    while let Some(c) = tiny_co.pop_ready_chunk() {
      assert_eq!(c.len(), 16);
      assert_eq!(c.capacity(), 16);
      sealed.extend_from_slice(&c);
    }
  }
  tiny_co.finish()?;
  while let Some(c) = tiny_co.pop_ready_chunk() {
    assert!(c.len() <= 16);
    assert!(c.capacity() <= 16);
    sealed.extend_from_slice(&c);
  }
  let mut dec = Vec::new();
  open_chunked_all(&key, b"tiny", &sealed, &mut dec)?;
  assert_eq!(dec, tiny_plain);

  Ok(())
}
