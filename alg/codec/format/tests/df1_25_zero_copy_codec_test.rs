//! Regression tests for DF1_25 zero-copy Cow payload codec paths and explicit FormatCodec state.

use std::{borrow::Cow, error::Error};

use anydb_kv_format::{
  BlockBuilder, COMPRESS_MIN_BYTES, CodecKind, DataBlock, EntryKind, FormatCodec, FormatErr,
  SstStreamBuilder, WalOp, WalRecord, crc32c, decode_payload, decode_wal_stream, encode_payload,
  encode_wal_frame_with, peek_block_codec,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn pseudo_random(len: usize) -> Vec<u8> {
  let mut state = 0xD1B5_4A32_D192_ED03_u64;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out.push((state & 0xff) as u8);
  }
  out
}

fn patch_block_crc(buf: &mut [u8]) {
  let end = buf.len() - 4;
  let sum = crc32c(&buf[..end]);
  buf[end..].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn df1_25_encode_and_decode_payload_return_cow_borrowed_on_raw_and_bypass() -> TestResult {
  let tiny = vec![b't'; COMPRESS_MIN_BYTES - 1];
  for req in [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (actual, encoded) = encode_payload(req, &tiny)?;
    assert_eq!(actual, CodecKind::Raw);
    assert!(matches!(encoded, Cow::Borrowed(_)));
    assert_eq!(encoded.as_ptr(), tiny.as_ptr());

    let decoded = decode_payload(actual, &encoded, tiny.len(), 4096)?;
    assert!(matches!(decoded, Cow::Borrowed(_)));
    assert_eq!(decoded.as_ptr(), tiny.as_ptr());
  }

  let large_raw = vec![b'r'; 2048];
  let (actual_raw, encoded_raw) = encode_payload(CodecKind::Raw, &large_raw)?;
  assert_eq!(actual_raw, CodecKind::Raw);
  assert!(matches!(encoded_raw, Cow::Borrowed(_)));
  assert_eq!(encoded_raw.as_ptr(), large_raw.as_ptr());

  let decoded_raw = decode_payload(CodecKind::Raw, &large_raw, large_raw.len(), 4096)?;
  assert!(matches!(decoded_raw, Cow::Borrowed(_)));
  assert_eq!(decoded_raw.as_ptr(), large_raw.as_ptr());

  let noise = pseudo_random(2048);
  for req in [CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (actual, encoded) = encode_payload(req, &noise)?;
    assert_eq!(actual, CodecKind::Raw);
    assert!(matches!(encoded, Cow::Borrowed(_)));
    assert_eq!(encoded.as_ptr(), noise.as_ptr());
  }
  Ok(())
}

#[test]
fn df1_25_explicit_format_codec_reuses_state_across_wal_and_blocks() -> TestResult {
  let mut ctx = FormatCodec::new()?;
  let compressible = vec![b'z'; 2048];
  let tiny = vec![b'k'; 64];

  let (raw_kind, raw_ref) = ctx.encode_payload_ref(CodecKind::Lz4Fast, &tiny)?;
  assert_eq!(raw_kind, CodecKind::Raw);
  assert_eq!(raw_ref.as_ptr(), tiny.as_ptr());

  for req in [CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (kind, comp_bytes) = {
      let (kind, comp_ref) = ctx.encode_payload_ref(req, &compressible)?;
      assert_eq!(kind, req);
      (kind, comp_ref.to_vec())
    };
    let decoded = ctx.decode_payload(kind, &comp_bytes, compressible.len(), 4096)?;
    assert!(matches!(decoded, Cow::Owned(_)));
    assert_eq!(decoded.as_ref(), compressible.as_slice());
  }

  let mut builder = BlockBuilder::new();
  for i in 0..64_u32 {
    let key = format!("k_{i:04}");
    let val = format!("value-{i:04}-{}", "a".repeat(32));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let block_bytes = builder.finish_with_codec(CodecKind::Lz4Fast, &mut ctx)?;
  let block = DataBlock::decode(&block_bytes)?;
  assert_eq!(block.codec(), CodecKind::Lz4Fast);

  // Mixed Raw + Lz4Fast + MzstdFrame WAL stream decodes cleanly without thread_local state.
  let rec1 = WalRecord::new(1, vec![WalOp::put(b"a".to_vec(), b"1".to_vec())])?;
  let rec2 = WalRecord::new(2, vec![WalOp::put(b"b".to_vec(), vec![b'v'; 2048])])?;
  let rec3 = WalRecord::new(3, vec![WalOp::put(b"c".to_vec(), vec![b'w'; 2048])])?;
  let mut stream = Vec::new();
  stream.extend_from_slice(&encode_wal_frame_with(&rec1, CodecKind::Raw)?);
  stream.extend_from_slice(&encode_wal_frame_with(&rec2, CodecKind::Lz4Fast)?);
  stream.extend_from_slice(&encode_wal_frame_with(&rec3, CodecKind::MzstdFrame)?);

  let recovery = decode_wal_stream(&stream)?;
  assert_eq!(recovery.record_li, vec![rec1, rec2, rec3]);
  assert!(!recovery.truncated_tail);
  Ok(())
}

#[test]
fn sf18_codec_kind_wire_tags_and_rejections() -> TestResult {
  assert_eq!(CodecKind::Raw.tag(), 0);
  assert_eq!(CodecKind::Lz4Fast.tag(), 1);
  assert_eq!(CodecKind::MzstdFrame.tag(), 2);

  for (tag, expected) in [
    (0_u8, CodecKind::Raw),
    (1_u8, CodecKind::Lz4Fast),
    (2_u8, CodecKind::MzstdFrame),
  ] {
    assert_eq!(CodecKind::from_tag(tag)?, expected);
  }

  let payload = vec![b'x'; 512];
  assert_eq!(
    decode_payload(CodecKind::MzstdSolidSubBlock, &payload, payload.len(), 4096).err(),
    Some(FormatErr::UnsupportedCodec(3))
  );

  // Solid sub-block frames and unknown tags stay outside the SST block wire format.
  let mut builder = BlockBuilder::new();
  for i in 0..32_u32 {
    let key = format!("tag:{i:04}");
    let val = format!("payload-{i:04}-{}", "w".repeat(24));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let block = builder.finish_with(CodecKind::Lz4Fast)?;
  for tag in [3_u8, 7_u8, u8::MAX] {
    let mut bad = block.clone();
    bad[2] = tag;
    assert!(
      matches!(
        DataBlock::from_verified(&bad).err(),
        Some(FormatErr::UnsupportedCodec(t)) if t == tag
      ),
      "tag {tag} must be rejected by from_verified"
    );
    patch_block_crc(&mut bad);
    assert!(
      matches!(
        peek_block_codec(&bad).err(),
        Some(FormatErr::UnsupportedCodec(t)) if t == tag
      ),
      "tag {tag} must be rejected by peek_block_codec"
    );
  }
  Ok(())
}

#[test]
fn sf18_data_block_from_verified_skips_crc_but_keeps_header_checks() -> TestResult {
  let mut builder = BlockBuilder::new();
  for i in 0..32_u32 {
    let key = format!("vf:{i:04}");
    let val = format!("payload-{i:04}-{}", "q".repeat(24));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let raw = builder.finish_with(CodecKind::Lz4Fast)?;
  let verified = DataBlock::from_verified(&raw)?;
  let decoded = DataBlock::decode(&raw)?;
  assert_eq!(verified.codec(), decoded.codec());
  assert_eq!(verified.entry_li()?, decoded.entry_li()?);
  assert_eq!(verified.entry_li()?.len(), 32);
  assert_eq!(
    DataBlock::from_verified_with_limit(&raw, 64 * 1024)?.codec(),
    decoded.codec()
  );

  // A stale trailing CRC32C is skipped by `from_verified` but rejected by `decode`.
  let mut bad_crc = raw.clone();
  let last = bad_crc.len() - 1;
  bad_crc[last] ^= 0xff;
  assert!(DataBlock::from_verified(&bad_crc).is_ok());
  assert!(matches!(
    DataBlock::decode(&bad_crc).err(),
    Some(FormatErr::CorruptCrc { .. })
  ));

  // Header version and codec tags are still validated without recomputing CRC32C.
  let mut bad_ver = raw.clone();
  bad_ver[0] = 0xff;
  assert!(matches!(
    DataBlock::from_verified(&bad_ver).err(),
    Some(FormatErr::UnsupportedVer(_))
  ));
  let mut bad_tag = raw.clone();
  bad_tag[2] = 3;
  assert!(matches!(
    DataBlock::from_verified(&bad_tag).err(),
    Some(FormatErr::UnsupportedCodec(3))
  ));
  Ok(())
}

#[test]
fn sf18_sst_stream_builder_reuses_codec_context_across_blocks() -> TestResult {
  let mut builder = SstStreamBuilder::new(4 * 1024).with_compression(CodecKind::Lz4Fast);
  // Streaming builder exposes `Debug` through the lazily created reusable codec context.
  assert!(format!("{builder:?}").contains("codec_ctx"));

  let rep = "sst-stream-compressible-payload-".repeat(4);
  let mut expected = Vec::new();
  let mut blocks: Vec<Vec<u8>> = Vec::new();
  for i in 0..96_u32 {
    let key = format!("st:{i:04}").into_bytes();
    let val = format!("v{i:04}:{rep}").into_bytes();
    if let Some(block) = builder.push(&key, EntryKind::Put, &val)? {
      blocks.push(block);
    }
    expected.push((key, val));
  }
  let tail = builder.finish()?;
  if let Some(last) = tail.last_block {
    blocks.push(last);
  }
  assert!(blocks.len() > 1, "expected multiple SST blocks");

  let mut compressed = 0_usize;
  let mut got = Vec::new();
  for block_bytes in &blocks {
    let block = DataBlock::decode(block_bytes)?;
    if block.codec() == CodecKind::Lz4Fast {
      compressed += 1;
    }
    for entry in block.entry_li()? {
      assert_eq!(entry.kind, EntryKind::Put);
      got.push((entry.key, entry.val));
    }
  }
  assert!(compressed > 0, "expected Lz4Fast compressed blocks");
  assert_eq!(got, expected);
  Ok(())
}
