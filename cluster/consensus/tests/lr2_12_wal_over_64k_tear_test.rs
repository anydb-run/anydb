//! LR2_12 regression tests: bounded 64 KiB streaming `scan_wal_tail` verifies
//! both no later frame and all-zero tail through true EOF for >64 KiB tails.

use std::{
  cell::Cell,
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, WAL_FRAME_HEADER_LEN, WalIdentity,
  encode_wal_frame,
};
use quepaxa_io::{PersistRecord, Slot, Snapshot};

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

fn make_tmp_dir(tag: &str) -> PathBuf {
  let seq = SEQ.with(|c| {
    let cur = c.get();
    c.set(cur + 1);
    cur
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("lr2_12_{tag}_{}_{nanos}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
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
async fn lr2_12_torn_header_with_over_64k_zero_tail_truncates_cleanly() {
  let dir = make_tmp_dir("lr2_12_zero");
  let id = WalIdentity::new(212, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 11 }]);
  let (f1, _) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 12 }]);

  let mut bytes = f0.clone();
  bytes.extend_from_slice(&f1[..32]);
  bytes.resize(f0.len() + 96 * 1024, 0);
  write_wal(&dir, &bytes);

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recs = log.load().await.unwrap();
  assert_eq!(recs, vec![PersistRecord::Seq { next_seq: 11 }]);
  assert_eq!(wal_len(&dir), f0.len() as u64);
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_12_torn_header_with_nonzero_garbage_past_64k_fails_closed() {
  let dir = make_tmp_dir("lr2_12_garbage");
  let id = WalIdentity::new(212, 2).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 21 }]);
  let (f1, _) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 22 }]);

  let mut bytes = f0.clone();
  bytes.extend_from_slice(&f1[..32]);
  bytes.resize(f0.len() + 96 * 1024, 0);
  // Place a single non-zero byte strictly beyond the first 64 KiB read window.
  let garbage_off = f0.len() + 80 * 1024;
  bytes[garbage_off] = 0xA5;
  write_wal(&dir, &bytes);

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(
    matches!(log.load().await, Err(DriverErr::CorruptRecord(_))),
    "non-zero tail beyond 64 KiB must fail closed with CorruptRecord"
  );
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_12_corrupt_header_followed_by_over_64k_payload_fails_closed() {
  let dir = make_tmp_dir("lr2_12_corrupt_hdr");
  let id = WalIdentity::new(212, 3).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 31 }]);
  let mut state = 0x9E37_79B9_7F4A_7C15_u64;
  let mut noise = Vec::with_capacity(80 * 1024);
  for _ in 0..(80 * 1024) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    noise.push((state >> 32) as u8);
  }
  let (f1, _) = encode_frame(
    id,
    1,
    crc0,
    &[PersistRecord::Snapshot(Snapshot::new(Slot(0), noise))],
  );
  assert!(f1.len() > 64 * 1024 + WAL_FRAME_HEADER_LEN);

  let mut bytes = f0.clone();
  bytes.extend_from_slice(&f1);
  // Flip AnyFrame hdr_crc (bytes 20..24) in f1 while valid payload spans beyond 64 KiB.
  bytes[f0.len() + 20] ^= 0x01;
  write_wal(&dir, &bytes);

  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}
