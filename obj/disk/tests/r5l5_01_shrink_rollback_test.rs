//! Regression tests for R5L5_01: shrink_to preflight, rollback, and EVACUATING self-heal.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::{
    SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS,
    Superblock,
  },
};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, VolStore};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-r5l5-01-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

async fn read_quorum_sb(mem: &MemVolStore) -> Result<Superblock, Box<dyn Error>> {
  let mut buf = vec![0_u8; 4096];
  for &off in &SUPERBLOCK_SLOT_OFFSETS {
    mem.read_at(off, &mut buf).await?;
    if let Ok(sb) = Superblock::decode(&buf) {
      return Ok(sb);
    }
  }
  Err("no valid superblock found".into())
}

async fn write_evacuating_sb(mem: &MemVolStore, target_seg: u64) -> Result<(), Box<dyn Error>> {
  let mut sb = read_quorum_sb(mem).await?;
  sb.seq.set(sb.seq.get() + 1);
  sb.parent_checksum = sb.checksum;
  sb.shrink_state.set(SHRINK_STATE_EVACUATING);
  sb.shrink_target_seg.set(target_seg);
  let mut page = [0_u8; 4096];
  for (idx, &off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    let raw = sb.to_bytes_for_copy(idx as u16);
    page[..256].copy_from_slice(&raw);
    mem.write_at(off, &page).await?;
  }
  Ok(())
}

#[test]
fn shrink_to_multi_object_head_overflow_fails_before_sb_and_reopens() -> TestResult {
  let dir = CleanDir(temp_root("head-overflow"));
  let seg_bytes = 64 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let raw_cond = PutCond {
      codec: CodecKind::Raw,
      ..PutCond::if_absent()
    };

    // Occupy segment 0, leave segment 1 free (64 KiB), and place 3 x 30 KiB live objects in
    // segments 2..4 so partial head packing would have succeeded on the first two objects
    // before failing on the third.
    let k0 = ObjKey::parse("r5l5_01/head0")?;
    let v0 = vec![0x11_u8; 54 * 1024];
    store.put(&k0, &v0, raw_cond.clone()).await?;
    store.seal_active_segment().await?; // active = seg 1 (empty)
    store.seal_active_segment().await?; // active = seg 2

    let k1 = ObjKey::parse("r5l5_01/tail_a")?;
    let v1 = vec![0x22_u8; 30 * 1024];
    store.put(&k1, &v1, raw_cond.clone()).await?;
    let k2 = ObjKey::parse("r5l5_01/tail_b")?;
    let v2 = vec![0x33_u8; 30 * 1024];
    store.put(&k2, &v2, raw_cond.clone()).await?;
    store.seal_active_segment().await?; // active = seg 3

    let k3 = ObjKey::parse("r5l5_01/tail_c")?;
    let v3 = vec![0x44_u8; 30 * 1024];
    store.put(&k3, &v3, raw_cond.clone()).await?;

    let target = SUPERBLOCK_GUARD_SIZE as u64 + 2 * seg_bytes;
    let err = store.shrink_to_generic(target).await.err();
    assert!(
      matches!(err, Some(ObjErr::Backend(_))),
      "expected Backend capacity failure, got {err:?}"
    );

    // Every superblock slot must stay untouched at SHRINK_STATE_NONE.
    let mut slot_buf = vec![0_u8; 4096];
    for &off in &SUPERBLOCK_SLOT_OFFSETS {
      mem.read_at(off, &mut slot_buf).await?;
      let sb = Superblock::decode(&slot_buf)?;
      assert_eq!(sb.shrink_state.get(), SHRINK_STATE_NONE);
      assert_eq!(sb.shrink_target_seg.get(), u64::MAX);
      assert_eq!(sb.vol_bytes.get(), total_bytes);
    }

    // Continued writes and reads on the open handle still work cleanly without leaked buffers.
    let k_after = ObjKey::parse("r5l5_01/after_fail")?;
    let v_after = vec![0x55_u8; 8 * 1024];
    store.put(&k_after, &v_after, raw_cond).await?;
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(reopened.get(&k0).await?.data, v0);
    assert_eq!(reopened.get(&k1).await?.data, v1);
    assert_eq!(reopened.get(&k2).await?.data, v2);
    assert_eq!(reopened.get(&k3).await?.data, v3);
    assert_eq!(reopened.get(&k_after).await?.data, v_after);
    Ok(())
  })
}

#[test]
fn shrink_to_crash_injected_evacuating_self_heals_on_open() -> TestResult {
  let dir = CleanDir(temp_root("crash-heal"));
  let seg_bytes = 64 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let raw_cond = PutCond {
      codec: CodecKind::Raw,
      ..PutCond::if_absent()
    };
    let k0 = ObjKey::parse("r5l5_01/h0")?;
    let v0 = vec![0xA1_u8; 54 * 1024];
    store.put(&k0, &v0, raw_cond.clone()).await?;
    store.seal_active_segment().await?;
    store.seal_active_segment().await?;
    let k1 = ObjKey::parse("r5l5_01/t1")?;
    let v1 = vec![0xB2_u8; 45 * 1024];
    store.put(&k1, &v1, raw_cond.clone()).await?;
    store.seal_active_segment().await?;
    let k2 = ObjKey::parse("r5l5_01/t2")?;
    let v2 = vec![0xC3_u8; 45 * 1024];
    store.put(&k2, &v2, raw_cond).await?;
    drop(store);

    // Case 1: Infeasible target_seg (2 segments cannot hold 90 KiB of tail objects).
    write_evacuating_sb(&mem, 2).await?;
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let sb1 = read_quorum_sb(&mem).await?;
    assert_eq!(sb1.shrink_state.get(), SHRINK_STATE_NONE);
    assert_eq!(sb1.shrink_target_seg.get(), u64::MAX);
    assert_eq!(sb1.vol_bytes.get(), total_bytes);
    assert_eq!(reopened.get(&k0).await?.data, v0);
    assert_eq!(reopened.get(&k1).await?.data, v1);
    assert_eq!(reopened.get(&k2).await?.data, v2);
    drop(reopened);

    // Case 2: target_seg >= current usable segment count (no-op shrink after crash before discard).
    write_evacuating_sb(&mem, 6).await?;
    let reopened2 = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let sb2 = read_quorum_sb(&mem).await?;
    assert_eq!(sb2.shrink_state.get(), SHRINK_STATE_NONE);
    assert_eq!(sb2.shrink_target_seg.get(), u64::MAX);
    assert_eq!(sb2.vol_bytes.get(), total_bytes);
    assert_eq!(reopened2.get(&k0).await?.data, v0);
    assert_eq!(reopened2.get(&k1).await?.data, v1);
    assert_eq!(reopened2.get(&k2).await?.data, v2);
    Ok(())
  })
}
