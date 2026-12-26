//! Regression tests for `DF1_24`: 32B WAL frame header, zero redundant per-record seq bytes in
//! contiguous batches, compact `WalOp` encoding, torn-tail recovery, and CRC integrity.

use core::error::Error;

use anydb_kv_format::{
  CompressionKind, FormatErr, WAL_HEADER_LEN, WalOp, WalRecord, decode_wal_stream,
  encode_wal_batch, encode_wal_batch_ref, encode_wal_frame, encode_wal_frame_with,
};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn df1_24_header_is_at_most_32_bytes_and_single_put_is_compact() -> TestResult {
  const {
    assert!(WAL_HEADER_LEN <= 32);
  }
  assert_eq!(WAL_HEADER_LEN, 32);

  let rec = WalRecord::new(100, vec![WalOp::put(b"k".to_vec(), b"v".to_vec())])?;
  let frame = encode_wal_frame(&rec)?;
  // 32B header + op_cnt(1) + kind(1) + key_len(1) + key(1) + val_len(1) + val(1) = 38B.
  assert_eq!(frame.len(), WAL_HEADER_LEN + 6);
  let recovered = decode_wal_stream(&frame)?;
  assert_eq!(recovered.record_li, vec![rec]);
  assert!(!recovered.truncated_tail);

  // Delete omits value length and value bytes cleanly.
  let del = WalRecord::new(101, vec![WalOp::delete(b"k".to_vec())])?;
  let del_frame = encode_wal_frame_with(&del, CompressionKind::Raw)?;
  // 32B header + op_cnt(1) + kind(1) + key_len(1) + key(1) = 36B.
  assert_eq!(del_frame.len(), WAL_HEADER_LEN + 4);
  assert_eq!(decode_wal_stream(&del_frame)?.record_li, vec![del]);
  Ok(())
}

#[test]
fn df1_24_contiguous_128_batch_omits_redundant_seq_and_supports_sparse_and_torn_tail() -> TestResult
{
  let records: Vec<WalRecord> = (1000_u64..1128)
    .map(|seq| {
      WalRecord::new(
        seq,
        vec![WalOp::put(
          format!("k{seq:04}").into_bytes(),
          format!("v{seq:04}").into_bytes(),
        )],
      )
    })
    .collect::<Result<Vec<_>, _>>()?;

  // Expected payload per record: op_cnt(1) + kind(1) + key_len(1) + 5 + val_len(1) + 5 = 14B.
  // Zero 8B per-record seq overhead across 128 records: 32B + 128 * 14B = 1824B.
  let raw_batch = encode_wal_batch(&records, CompressionKind::Raw)?;
  assert_eq!(raw_batch.len(), WAL_HEADER_LEN + 128 * 14);
  let decoded = decode_wal_stream(&raw_batch)?;
  assert_eq!(decoded.record_li, records);

  // Sparse non-contiguous ascending batch also round-trips exact seq values cleanly.
  let op0 = vec![WalOp::put(b"a".to_vec(), b"1".to_vec())];
  let op1 = vec![WalOp::delete(b"b".to_vec())];
  let op2 = vec![WalOp::put(b"c".to_vec(), b"3".to_vec())];
  let sparse = encode_wal_batch_ref(
    &[(10, &op0), (15, &op1), (1000, &op2)],
    CompressionKind::Raw,
  )?;
  let sparse_rec = decode_wal_stream(&sparse)?;
  assert_eq!(
    sparse_rec
      .record_li
      .iter()
      .map(|r| r.seq)
      .collect::<Vec<_>>(),
    vec![10, 15, 1000]
  );
  assert_eq!(sparse_rec.record_li[0].op_li(), op0.as_slice());
  assert_eq!(sparse_rec.record_li[1].op_li(), op1.as_slice());
  assert_eq!(sparse_rec.record_li[2].op_li(), op2.as_slice());

  // CRC bitflip is rejected while a torn trailing second frame recovers cleanly.
  let mut bad_crc = raw_batch.clone();
  let last = bad_crc.len() - 1;
  bad_crc[last] ^= 0x01;
  assert!(matches!(
    decode_wal_stream(&bad_crc),
    Err(FormatErr::CorruptCrc { .. })
  ));

  let mut stream = raw_batch.clone();
  stream.extend_from_slice(&sparse[..sparse.len() - 1]);
  let torn = decode_wal_stream(&stream)?;
  assert!(torn.truncated_tail);
  assert_eq!(torn.valid_byte, raw_batch.len());
  assert_eq!(torn.record_li, records);
  Ok(())
}
