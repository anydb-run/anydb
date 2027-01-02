//! Regression tests for LR1_08 consensus WAL torn-tail classification and truncation.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, WAL_FRAME_HEADER_LEN, WalIdentity,
  decode_wal_stream_with, encode_wal_frame,
};
use quepaxa_io::PersistRecord;

fn make_tmp_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("lr1_08_{tag}_{}_{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn encode_frame(
  id: WalIdentity,
  frame_seq: u64,
  parent_crc: u32,
  records: &[PersistRecord],
) -> (Vec<u8>, u32) {
  encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq,
      parent_crc,
      identity: id,
      is_checkpoint: false,
    },
    records,
  )
  .unwrap()
}

fn write_wal(dir: &Path, bytes: &[u8]) {
  fs::write(dir.join("wal.log"), bytes).unwrap();
}

fn wal_len(dir: &Path) -> u64 {
  fs::metadata(dir.join("wal.log")).unwrap().len()
}

#[hio::test]
async fn lr1_08_eof_last_frame_sector_tears_recover_without_last_record() {
  let dir = make_tmp_dir("sector_tears");
  let id = WalIdentity::new(81, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 11 }]);
  let last_records: Vec<PersistRecord> = (0..8000_u64)
    .map(|i| PersistRecord::Seq {
      next_seq: 20_000 + i,
    })
    .collect();
  let (f1, _) = encode_frame(id, 1, crc0, &last_records);
  assert!(
    f1.len() > 2 * 4096,
    "last frame must span multiple sectors, got {} bytes",
    f1.len()
  );
  let last_off = f0.len();
  let mut tear_points = Vec::new();
  let mut sec = ((last_off / 4096) + 1) * 4096;
  while sec < last_off + f1.len() {
    let split = sec - last_off;
    if split > 0 && split < f1.len() {
      tear_points.push(split);
    }
    sec += 4096;
  }
  assert!(
    tear_points.len() >= 2,
    "expected multiple sector boundaries inside the last frame, got {tear_points:?}"
  );

  for (idx, &split) in tear_points.iter().enumerate() {
    let mut zero_tail = f0.clone();
    zero_tail.extend_from_slice(&f1[..split]);
    zero_tail.resize(last_off + f1.len(), 0);

    let mut stale_tail = zero_tail.clone();
    stale_tail[last_off + split..].fill(0xA5);

    write_wal(&dir, &zero_tail);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    let recs = log.load().await.unwrap();
    assert_eq!(
      recs,
      vec![PersistRecord::Seq { next_seq: 11 }],
      "zero tear at boundary {idx} (offset {split}) must drop the last frame"
    );
    log.close().await.unwrap();
    assert_eq!(wal_len(&dir), last_off as u64);

    // Non-zero stale tail after a sector boundary must fail closed instead of silently truncating.
    write_wal(&dir, &stale_tail);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    assert!(
      matches!(log.load().await, Err(DriverErr::CorruptRecord(_))),
      "stale tear at boundary {idx} (offset {split}) must fail with CorruptRecord"
    );
    log.close().await.unwrap();
  }

  for partial in [1_usize, 4, 16, 32, 63] {
    let mut bytes = f0.clone();
    bytes.extend_from_slice(&f1[..partial]);
    write_wal(&dir, &bytes);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    let recs = log.load().await.unwrap();
    assert_eq!(
      recs,
      vec![PersistRecord::Seq { next_seq: 11 }],
      "partial header of {partial} bytes must drop the last frame"
    );
    log.close().await.unwrap();
    assert_eq!(wal_len(&dir), last_off as u64);
  }
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr1_08_zero_region_with_old_residual_rejects_and_pure_zero_truncates() {
  let dir = make_tmp_dir("zero_residual");
  let id = WalIdentity::new(82, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let (old_residual, _) = encode_frame(
    id,
    3,
    crc0 ^ 0x5555_5555,
    &[PersistRecord::Seq { next_seq: 999 }],
  );
  let mut bytes = f0.clone();
  bytes.extend_from_slice(&vec![0_u8; 8192]);
  bytes.extend_from_slice(&old_residual);
  write_wal(&dir, &bytes);

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  // CS1_01: higher-seq / non-zero dirty tail after zero region must fail closed without truncation.
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  assert_eq!(wal_len(&dir), bytes.len() as u64);

  let mut pure_zero = f0.clone();
  pure_zero.extend_from_slice(&vec![0_u8; 8192]);
  write_wal(&dir, &pure_zero);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recs = log.load().await.unwrap();
  assert_eq!(recs, vec![PersistRecord::Seq { next_seq: 1 }]);
  assert_eq!(wal_len(&dir), f0.len() as u64);

  log
    .append_batch(&[PersistRecord::Seq { next_seq: 42 }])
    .await
    .unwrap();
  log.close().await.unwrap();

  let mut reopened = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recs = reopened.load().await.unwrap();
  assert_eq!(
    recs,
    vec![
      PersistRecord::Seq { next_seq: 1 },
      PersistRecord::Seq { next_seq: 42 }
    ]
  );
  reopened.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr1_08_zero_region_followed_by_chained_frame_is_rejected() {
  let dir = make_tmp_dir("zero_chain");
  let id = WalIdentity::new(83, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let (f1, _) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 2 }]);
  let mut bytes = f0.clone();
  bytes.extend_from_slice(&vec![0_u8; 4096]);
  bytes.extend_from_slice(&f1);
  write_wal(&dir, &bytes);

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr1_08_middle_frame_bitflip_returns_corrupt_record() {
  let dir = make_tmp_dir("middle_bitflip");
  let id = WalIdentity::new(84, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let (f1, crc1) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 2 }]);
  let (f2, _) = encode_frame(id, 2, crc1, &[PersistRecord::Seq { next_seq: 3 }]);
  let mid_off = f0.len();

  for (label, offset) in [
    ("payload", mid_off + WAL_FRAME_HEADER_LEN),
    ("header", mid_off + 8),
  ] {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&f0);
    bytes.extend_from_slice(&f1);
    bytes.extend_from_slice(&f2);
    bytes[offset] ^= 0xFF;
    write_wal(&dir, &bytes);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    assert!(
      matches!(log.load().await, Err(DriverErr::CorruptRecord(_))),
      "{label} bitflip in middle frame must fail with CorruptRecord"
    );
    log.close().await.unwrap();
  }
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn lr1_08_slice_decoder_truncates_zero_and_stale_torn_tails() {
  let id = WalIdentity::new(85, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 11 }]);
  let last_records: Vec<PersistRecord> = (0..8000_u64)
    .map(|i| PersistRecord::Seq {
      next_seq: 30_000 + i,
    })
    .collect();
  let (f1, _) = encode_frame(id, 1, crc0, &last_records);
  let last_off = f0.len();
  let split = 4096 - (last_off % 4096);
  assert!(split < f1.len());

  let mut zero_tail = f0.clone();
  zero_tail.extend_from_slice(&f1[..split]);
  zero_tail.resize(last_off + f1.len(), 0);
  let out = decode_wal_stream_with(&zero_tail, 0, id).unwrap();
  assert_eq!(out.valid_len, last_off);
  assert_eq!(out.records, vec![PersistRecord::Seq { next_seq: 11 }]);

  let mut stale_tail = zero_tail;
  stale_tail[last_off + split..].fill(0xA5);
  assert!(matches!(
    decode_wal_stream_with(&stale_tail, 0, id),
    Err(DriverErr::CorruptRecord(_))
  ));
}

#[hio::test]
async fn lr1_08_middle_hdr_crc_flip_and_last_frame_bitflip_reject() {
  let dir = make_tmp_dir("crc_reject");
  let id = WalIdentity::new(86, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let last_records: Vec<PersistRecord> = (0..8000_u64)
    .map(|i| PersistRecord::Seq {
      next_seq: 40_000 + i,
    })
    .collect();
  let (f1, crc1) = encode_frame(id, 1, crc0, &last_records);
  let (f2, _) = encode_frame(id, 2, crc1, &[PersistRecord::Seq { next_seq: 3 }]);

  // Flip the stored AnyFrame hdr_crc (bytes 20..24) of the middle frame.
  let mut mid_hdr_crc = Vec::new();
  mid_hdr_crc.extend_from_slice(&f0);
  mid_hdr_crc.extend_from_slice(&f1);
  mid_hdr_crc.extend_from_slice(&f2);
  mid_hdr_crc[f0.len() + 20] ^= 0x01;
  write_wal(&dir, &mid_hdr_crc);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();

  // 24..63B torn header prefix with flipped AnyFrame hdr_crc / payload_crc / compat_flags must fail closed.
  for corrupt_off in [8_usize, 16, 20] {
    let mut torn_bad_hdr = f0.clone();
    let mut tail = f1[..32].to_vec();
    tail[corrupt_off] ^= 0x01;
    torn_bad_hdr.extend_from_slice(&tail);
    assert!(matches!(
      decode_wal_stream_with(&torn_bad_hdr, 0, id),
      Err(DriverErr::CorruptRecord(_))
    ));
    write_wal(&dir, &torn_bad_hdr);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
    log.close().await.unwrap();
  }

  // Single-bit flip in final frame spanning 4 KiB boundary must fail closed.
  let mut last_flip = Vec::new();
  last_flip.extend_from_slice(&f0);
  last_flip.extend_from_slice(&f1);
  let flip_pos = last_flip.len() - 1;
  last_flip[flip_pos] ^= 0x01;
  write_wal(&dir, &last_flip);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr1_08_multi_window_gt_64kib_zero_tail_detects_later_frame() {
  let dir = make_tmp_dir("multi_window");
  let id = WalIdentity::new(87, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let (f1, _) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 2 }]);
  let mut bytes = f0.clone();
  bytes.extend_from_slice(&vec![0_u8; 72 * 1024]);
  bytes.extend_from_slice(&f1);
  write_wal(&dir, &bytes);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}
