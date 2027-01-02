//! Regression tests for RV34_02: atomic catalog reload on error/cancel and tail CRC32C checks.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Waker},
};
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CatalogEntry, CatalogIndex, CheckpointMeta, DiskCfg, DiskObjStore,
  STANDALONE_VOL_ID, SyncPolicy,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, StreamClass,
};
use anydb_spi_type::Epoch;
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-rv34-02-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(unix)]
unsafe fn libc_euid() -> u32 {
  unsafe extern "C" {
    fn geteuid() -> u32;
  }
  // SAFETY: POSIX `geteuid()` has no preconditions and always succeeds.
  unsafe { geteuid() }
}

#[cfg(unix)]
#[test]
fn failed_reload_must_preserve_fence_cache_and_reject_stale_epoch() {
  // SAFETY: `libc_euid()` wraps POSIX `geteuid()`.
  if unsafe { libc_euid() } == 0 {
    return;
  }

  let dir = CleanDir(temp_root("reload-atomic"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg::new(dir.0.clone());
    let s1 = DiskObjStore::open(cfg.clone()).await.unwrap();
    let s2 = DiskObjStore::open(cfg.clone()).await.unwrap();

    let key = ObjKey::parse("rv34/fence-key").unwrap();
    s1.put(&key, b"init", PutCond::if_absent()).await.unwrap();
    assert_eq!(s1.fence_epoch("scope-a", Epoch(5)).await.unwrap(), Epoch(5));
    s1.checkpoint_catalog().await.unwrap();

    let cat_dir = dir.0.join(CATALOG_DIR);
    let man_path = cat_dir.join("catalog.man");
    let man_gen1_backup = fs::read(&man_path).unwrap();

    // Advance on-disk index generation on s2 so s1 enters full reload path, then corrupt
    // the new L0 segment tail (keeping the 64-byte footer intact so CatalogIndex::open fails).
    let k2 = ObjKey::parse("rv34/other").unwrap();
    s2.put(&k2, b"v2", PutCond::if_absent()).await.unwrap();
    s2.checkpoint_catalog().await.unwrap();

    let lsm2_path = cat_dir.join("lsm_000002.idx");
    let mut idx2_bytes = fs::read(&lsm2_path).unwrap();
    // Corrupt the EliasFano / fence tail region just before the 80-byte CATX v7 footer.
    let tail_probe = idx2_bytes.len().saturating_sub(90);
    idx2_bytes[tail_probe] ^= 0xFF;
    fs::write(&lsm2_path, &idx2_bytes).unwrap();

    let err = s1.catalog_entry(&key).await.unwrap_err();
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected Corrupt error, got {err:?}"
    );

    // Restore original manifest (gen=1) matching s1's synced meta.
    fs::write(&man_path, &man_gen1_backup).unwrap();
    let _ = fs::remove_file(&lsm2_path);

    // s1's fence_cache must NOT have been wiped during the failed reload.
    let stale_res = s1
      .put(&key, b"stale-write", PutCond::fence("scope-a", Epoch(4)))
      .await;
    assert!(
      matches!(
        stale_res,
        Err(ObjErr::StaleEpoch {
          expected: Epoch(5),
          actual: Epoch(4),
        })
      ),
      "failed reload wiped fence_cache and allowed stale Epoch(4): {stale_res:?}"
    );
  }));
}

#[test]
fn catalog_index_rejects_silent_fence_tail_bitflip() {
  let dir = CleanDir(temp_root("tail-crc"));
  let catalog_dir = dir.0.join(CATALOG_DIR);
  fs::create_dir_all(&catalog_dir).unwrap();

  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let entry = CatalogEntry {
      vol_id: STANDALONE_VOL_ID,
      offset: 0,
      size_byte: 16,
      stored_len: 16,
      key_len: 6,
      obj_gen: 1,
      etag: 42,
      checksum: Checksum::new(ChecksumAlg::Crc32c, 0x1234_5678),
      epoch: Epoch(1),
      lsn: 1,
      content_digest: [0x77_u8; 16],
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    };
    let fences = vec![("scope-a".to_owned(), 100_u64)];
    let idx = CatalogIndex::write_sorted_checkpoint(
      &catalog_dir,
      vec![("k/0001".to_owned(), entry)],
      &fences,
      CheckpointMeta {
        checkpoint_lsn: 1,
        max_version: 1,
        idx_gen: 1,
      },
      SyncPolicy::Buffered,
    )
    .await
    .unwrap();
    let idx_path = idx.path().to_path_buf();
    drop(idx);

    let mut raw = fs::read(&idx_path).unwrap();
    // Locate the encoded epoch value `100` (0x64) inside the fence tail before EliasFano/footer
    // and mutate it to `1` (0x01) — valid icode encoding, regressed epoch!
    let search_start = raw.len().saturating_sub(256);
    let needle = b"scope-a";
    let scope_pos = raw[search_start..]
      .windows(needle.len())
      .position(|w| w == needle)
      .map(|p| search_start + p)
      .expect("fence scope name must appear in index tail");
    let epoch_pos = raw[scope_pos + needle.len()..]
      .iter()
      .position(|&b| b == 100)
      .map(|p| scope_pos + needle.len() + p)
      .expect("encoded epoch 100 must appear in fence tail");
    raw[epoch_pos] = 1;
    fs::write(&idx_path, &raw).unwrap();

    let err = CatalogIndex::open(idx_path).await.err();
    assert!(
      matches!(err, Some(ObjErr::Corrupt { .. })),
      "bit-flipped fence tail must return ObjErr::Corrupt, got {err:?}"
    );
  }));
}

#[test]
fn cancelled_reload_future_preserves_fence_cache_and_catalog_state() {
  let dir = CleanDir(temp_root("cancel-reload"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg::new(dir.0.clone());
    let s1 = DiskObjStore::open(cfg.clone()).await.unwrap();
    let s2 = DiskObjStore::open(cfg).await.unwrap();

    let k1 = ObjKey::parse("rv34/cancel/k1").unwrap();
    s1.put(&k1, b"v1", PutCond::if_absent()).await.unwrap();
    assert_eq!(
      s1.fence_epoch("scope-cancel", Epoch(5)).await.unwrap(),
      Epoch(5)
    );
    s1.checkpoint_catalog().await.unwrap();

    let cat_dir = dir.0.join(CATALOG_DIR);
    let man_path = cat_dir.join("catalog.man");
    let man1_backup = fs::read(&man_path).unwrap();

    // Advance on-disk index on s2 so s1's next read enters full reload.
    let k2 = ObjKey::parse("rv34/cancel/k2").unwrap();
    s2.put(&k2, b"v2", PutCond::if_absent()).await.unwrap();
    s2.checkpoint_catalog().await.unwrap();

    // Poll `s1.catalog_entry` once and drop immediately to simulate Future cancellation.
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    {
      let mut fut = pin!(s1.catalog_entry(&k1));
      let _ = fut.as_mut().poll(&mut cx);
    }

    // Even if disk manifest were rolled back to man1, s1 must still reject Epoch(4).
    fs::write(&man_path, &man1_backup).unwrap();
    let res = s1
      .put(&k1, b"stale", PutCond::fence("scope-cancel", Epoch(4)))
      .await;
    assert!(
      matches!(
        res,
        Err(ObjErr::StaleEpoch {
          expected: Epoch(5),
          actual: Epoch(4),
        })
      ),
      "cancelled reload future leaked cleared fence_cache: {res:?}"
    );
  }));
}
