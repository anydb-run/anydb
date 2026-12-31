//! Regression tests for SF02: SealFooter v3 bounds, `meta_crc32c`, and reclaim boundary recovery.

use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, ReclaimBudget, SyncPolicy,
  seal::SEAL_FOOTER_LEN,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SealFooter, SealMetaExt, SegProtoErr},
};
use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, VolStore};
use hio::Runtime;

const SEG_BYTES: u64 = 64 * 1024;
const SEG_HDR_LEN: u64 = 64;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-sf02-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

async fn seed_checkpointed_sealed_seg0(
  dir: &CleanDir,
) -> (DiskObjStore<MemVolStore>, MemVolStore, Vec<ObjKey>) {
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * SEG_BYTES, 4096).unwrap();
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), SEG_BYTES)
    .await
    .unwrap();
  let mut keys = Vec::new();
  for i in 0..8_u32 {
    let k = ObjKey::parse(&format!("seal/k/{i:02}")).unwrap();
    store
      .put(
        &k,
        format!("payload-{i:02}").as_bytes(),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    keys.push(k);
  }
  assert_eq!(store.seal_active_segment().await.unwrap(), 0);
  // Checkpoint clears `sealed_committed_end`, forcing reclaim to read segment 0's SealFooter.
  store.checkpoint_catalog().await.unwrap();
  (store, mem, keys)
}

async fn read_seg0(mem: &MemVolStore) -> Vec<u8> {
  let mut seg_buf = vec![0_u8; SEG_BYTES as usize];
  mem
    .read_at(SUPERBLOCK_GUARD_SIZE as u64, &mut seg_buf)
    .await
    .unwrap();
  seg_buf
}

async fn rewrite_seg0_footer(mem: &MemVolStore, base_seg: &[u8], mut footer: SealFooter) {
  let footer_start = SEG_BYTES as usize - SEAL_FOOTER_LEN;
  let mut mutated = base_seg.to_vec();
  mutated[footer_start..].copy_from_slice(&footer.to_bytes_sealed());
  mem
    .write_at(SUPERBLOCK_GUARD_SIZE as u64, &mutated)
    .await
    .unwrap();
}

#[test]
fn seal_footer_v3_validates_ext_crc_and_recovers_committed_end_on_reclaim() {
  let dir = CleanDir(temp_root("seal-recover-ok"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (store, mem, keys) = seed_checkpointed_sealed_seg0(&dir).await;

    let seg_buf = read_seg0(&mem).await;
    let footer_start = SEG_BYTES as usize - SEAL_FOOTER_LEN;
    let footer = SealFooter::decode(&seg_buf[footer_start..]).unwrap();
    let (meta_start, meta_len) = footer.validate_bounds(SEG_BYTES).unwrap();
    assert_eq!(footer.seg_id.get(), 0);
    assert_eq!(footer.seg_gen.get(), 0);
    assert_eq!(footer.live_count.get(), keys.len() as u32);
    assert!(footer.committed_end.get() >= SEG_HDR_LEN);
    assert!(footer.committed_end.get() <= meta_start);
    assert!(meta_len > 0 && meta_len == footer.ext_len.get() as usize);

    let ext_slice = &seg_buf[meta_start as usize..footer_start];
    assert_eq!(Checksum::crc32c(ext_slice).value, footer.meta_crc32c.get());
    assert_eq!(
      SealMetaExt::decode(ext_slice).unwrap(),
      SealMetaExt {
        tier_id: Some(0),
        dict_id: None,
      }
    );

    // Reclaim recovers `committed_end` purely from segment 0's SealFooter and relocates all keys.
    let stats = store
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await
      .unwrap();
    assert_eq!(stats.segments_reclaimed, 1);
    assert_eq!(stats.items_relocated, keys.len());
    for (i, k) in keys.iter().enumerate() {
      assert_eq!(
        store.get(k).await.unwrap().data,
        format!("payload-{i:02}").as_bytes()
      );
    }
  }));
}

#[test]
fn seal_footer_v3_reclaim_rejects_gen_mismatch_and_oob_bounds_without_panic() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    // 1. Mismatched seg_gen must return ObjErr::Corrupt.
    let dir_gen = CleanDir(temp_root("seal-gen-mismatch"));
    let (store_gen, mem_gen, _) = seed_checkpointed_sealed_seg0(&dir_gen).await;
    let seg_gen = read_seg0(&mem_gen).await;
    let footer_start = SEG_BYTES as usize - SEAL_FOOTER_LEN;
    let mut bad_gen = SealFooter::decode(&seg_gen[footer_start..]).unwrap();
    bad_gen.seg_gen.set(bad_gen.seg_gen.get() + 1);
    rewrite_seg0_footer(&mem_gen, &seg_gen, bad_gen).await;
    let res_gen = store_gen
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await;
    assert!(
      matches!(res_gen, Err(ObjErr::Corrupt { .. })),
      "seg_gen mismatch must return ObjErr::Corrupt, got {res_gen:?}"
    );
    drop(store_gen);

    // 2. committed_end < SEGMENT_HEADER_LEN must return ObjErr::Corrupt.
    let dir_low = CleanDir(temp_root("seal-end-low"));
    let (store_low, mem_low, _) = seed_checkpointed_sealed_seg0(&dir_low).await;
    let seg_low = read_seg0(&mem_low).await;
    let mut bad_low = SealFooter::decode(&seg_low[footer_start..]).unwrap();
    bad_low.committed_end.set(SEG_HDR_LEN - 1);
    rewrite_seg0_footer(&mem_low, &seg_low, bad_low).await;
    let res_low = store_low
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await;
    assert!(
      matches!(res_low, Err(ObjErr::Corrupt { .. })),
      "committed_end below header must return ObjErr::Corrupt, got {res_low:?}"
    );
    drop(store_low);

    // 3. committed_end > meta_start must return ObjErr::Corrupt.
    let dir_high = CleanDir(temp_root("seal-end-high"));
    let (store_high, mem_high, _) = seed_checkpointed_sealed_seg0(&dir_high).await;
    let seg_high = read_seg0(&mem_high).await;
    let mut bad_high = SealFooter::decode(&seg_high[footer_start..]).unwrap();
    bad_high.committed_end.set(bad_high.meta_start.get() + 1);
    rewrite_seg0_footer(&mem_high, &seg_high, bad_high).await;
    let res_high = store_high
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await;
    assert!(
      matches!(res_high, Err(ObjErr::Corrupt { .. })),
      "committed_end past meta_start must return ObjErr::Corrupt, got {res_high:?}"
    );
    drop(store_high);

    // 4. Forged out-of-bounds meta_start fails validate_bounds and reclaim without panic.
    let dir_oob = CleanDir(temp_root("seal-meta-oob"));
    let (store_oob, mem_oob, _) = seed_checkpointed_sealed_seg0(&dir_oob).await;
    let seg_oob = read_seg0(&mem_oob).await;
    let mut forged = SealFooter::decode(&seg_oob[footer_start..]).unwrap();
    forged.meta_start.set(SEG_BYTES + 4096);
    assert_eq!(
      forged.validate_bounds(SEG_BYTES),
      Err(SegProtoErr::InvalidField("meta_bounds"))
    );
    rewrite_seg0_footer(&mem_oob, &seg_oob, forged).await;
    let res_forged = store_oob
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await;
    assert!(
      matches!(res_forged, Err(ObjErr::Corrupt { .. })),
      "forged out-of-bounds meta_start must return ObjErr::Corrupt without panic, got {res_forged:?}"
    );
  }));
}
