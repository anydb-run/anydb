//! GV3_44 regression test: dropping the spooled checkpoint stream mid-flight must
//! fence the durable log through the persist cancel fence.

mod support;

use std::{cell::Cell, fs, rc::Rc};

use anydb_cluster_consensus::{DriverErr, DurableLog, HioFsDurableLog, SnapSpoolStore};
use crc32c_simd::Crc32cHasher;
use hio::{current_driver, select, spawn_local};
use hio_sync::Notify;
use quepaxa_io::{ConsensusErr, PersistRecord, Slot, SnapshotMeta};
use support::{FaultFsDriver, make_tmp_dir};

const WRITE_CHUNK_BYTE: usize = 8 * 1024;
const SNAPSHOT_TOTAL_BYTE: usize = 3 * WRITE_CHUNK_BYTE + 7;

#[hio::test]
async fn gv3_44_spooled_checkpoint_stream_drop_fences_log() {
  let dir = make_tmp_dir("gv3_44_spooled_cancel");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let mut log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  assert!(log.load().await.unwrap().is_empty());

  let spool = log.snap_spool();
  let mut spool_file = spool.create_spool(SNAPSHOT_TOTAL_BYTE).await.unwrap();
  let mut hasher = Crc32cHasher::new();
  let mut off = 0_usize;
  while off < SNAPSHOT_TOTAL_BYTE {
    let take = (SNAPSHOT_TOTAL_BYTE - off).min(WRITE_CHUNK_BYTE);
    let chunk: Vec<u8> = (0..take)
      .map(|idx| (((off + idx).wrapping_mul(31) ^ ((off + idx) >> 7)) & 0xFF) as u8)
      .collect();
    hasher.update(&chunk);
    spool.write_chunk(&mut spool_file, chunk).await.unwrap();
    off += take;
  }
  let meta = SnapshotMeta {
    through_slot: Slot(0),
    total_bytes: SNAPSHOT_TOTAL_BYTE as u64,
    crc32: hasher.finalize(),
    voter_cfg: None,
    pending_cfg: None,
    origin_watermarks: Vec::new(),
  };
  let records = [PersistRecord::SnapshotMeta(meta)];
  let reader = spool.open_reader(spool_file).unwrap();

  // Pause the first spool read issued by `stream_spool_to_snapshot_file` so the
  // streaming future can be cancelled while the snapshot copy is in flight.
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let cancel = Rc::new(Notify::new());
  fault.update(|h| h.pause_read = Some((Rc::clone(&entered), Rc::clone(&release))));

  let cancel_task = Rc::clone(&cancel);
  let job = spawn_local(async move {
    let cleanup_errs = Cell::new(0_u64);
    let _ = select(
      log.replace_checkpoint_spooled(&records, reader, &cleanup_errs),
      cancel_task.notified(),
    )
    .await;
    log
  });

  entered.notified().await;
  cancel.notify_one();
  let mut log = job.await.unwrap();
  release.notify_one();

  assert!(log.is_fenced(), "spooled stream drop must fence the log");
  assert_eq!(log.epoch(), 0, "in-memory epoch must not advance");
  assert!(matches!(
    log
      .replace_checkpoint(&[PersistRecord::Seq { next_seq: 1 }])
      .await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(log);
  let _ = fs::remove_dir_all(&dir);
}
