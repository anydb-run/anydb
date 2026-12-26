//! Regression tests for DF1_25 zero-copy Cow payload codec paths and explicit FormatCodec state.

use std::{borrow::Cow, error::Error};

use anydb_kv_format::{
  BlockBuilder, COMPRESS_MIN_BYTES, CompressionKind, DataBlock, EntryKind, FormatCodec, WalOp,
  WalRecord, decode_payload, decode_wal_stream, encode_payload, encode_wal_frame_with,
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

#[test]
fn df1_25_encode_and_decode_payload_return_cow_borrowed_on_raw_and_bypass() -> TestResult {
  let tiny = vec![b't'; COMPRESS_MIN_BYTES - 1];
  for req in [
    CompressionKind::Raw,
    CompressionKind::Lz4Frame,
    CompressionKind::Mzstd,
  ] {
    let (actual, encoded) = encode_payload(req, &tiny)?;
    assert_eq!(actual, CompressionKind::Raw);
    assert!(matches!(encoded, Cow::Borrowed(_)));
    assert_eq!(encoded.as_ptr(), tiny.as_ptr());

    let decoded = decode_payload(actual, &encoded, tiny.len(), 4096)?;
    assert!(matches!(decoded, Cow::Borrowed(_)));
    assert_eq!(decoded.as_ptr(), tiny.as_ptr());
  }

  let large_raw = vec![b'r'; 2048];
  let (actual_raw, encoded_raw) = encode_payload(CompressionKind::Raw, &large_raw)?;
  assert_eq!(actual_raw, CompressionKind::Raw);
  assert!(matches!(encoded_raw, Cow::Borrowed(_)));
  assert_eq!(encoded_raw.as_ptr(), large_raw.as_ptr());

  let decoded_raw = decode_payload(CompressionKind::Raw, &large_raw, large_raw.len(), 4096)?;
  assert!(matches!(decoded_raw, Cow::Borrowed(_)));
  assert_eq!(decoded_raw.as_ptr(), large_raw.as_ptr());

  let noise = pseudo_random(2048);
  for req in [CompressionKind::Lz4Frame, CompressionKind::Mzstd] {
    let (actual, encoded) = encode_payload(req, &noise)?;
    assert_eq!(actual, CompressionKind::Raw);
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

  let (raw_kind, raw_ref) = ctx.encode_payload_ref(CompressionKind::Lz4Frame, &tiny)?;
  assert_eq!(raw_kind, CompressionKind::Raw);
  assert_eq!(raw_ref.as_ptr(), tiny.as_ptr());

  for req in [CompressionKind::Lz4Frame, CompressionKind::Mzstd] {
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
  let block_bytes = builder.finish_with_codec(CompressionKind::Lz4Frame, &mut ctx)?;
  let block = DataBlock::decode(&block_bytes)?;
  assert_eq!(block.codec(), CompressionKind::Lz4Frame);

  // Mixed Raw + Lz4Frame + Mzstd WAL stream decodes cleanly without thread_local state.
  let rec1 = WalRecord::new(1, vec![WalOp::put(b"a".to_vec(), b"1".to_vec())])?;
  let rec2 = WalRecord::new(2, vec![WalOp::put(b"b".to_vec(), vec![b'v'; 2048])])?;
  let rec3 = WalRecord::new(3, vec![WalOp::put(b"c".to_vec(), vec![b'w'; 2048])])?;
  let mut stream = Vec::new();
  stream.extend_from_slice(&encode_wal_frame_with(&rec1, CompressionKind::Raw)?);
  stream.extend_from_slice(&encode_wal_frame_with(&rec2, CompressionKind::Lz4Frame)?);
  stream.extend_from_slice(&encode_wal_frame_with(&rec3, CompressionKind::Mzstd)?);

  let recovery = decode_wal_stream(&stream)?;
  assert_eq!(recovery.record_li, vec![rec1, rec2, rec3]);
  assert!(!recovery.truncated_tail);
  Ok(())
}
