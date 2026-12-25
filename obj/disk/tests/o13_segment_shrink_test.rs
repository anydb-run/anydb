use std::{
  env::temp_dir,
  fs::{File, create_dir_all, remove_dir_all},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::{
    SHRINK_STATE_EVACUATING, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_SLOT_SIZE,
    Superblock, select_superblock_quorum,
  },
  vol::{DirSegVol, RawBlockVol},
};
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond, StreamClass, VolKind, VolStore};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-o13-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

#[test]
fn o13_compression_passthrough_seal_and_filter_lookup() {
  let dir = CleanDir(temp_root("seal-codec"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // 64 KiB segments over 512 KiB MemVolStore (6 usable segments after 256 KiB header).
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes, 4096).unwrap();
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: anydb_spi_obj::ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes)
      .await
      .unwrap();

    // 1. Compressible payload with Lz4Fast compresses transparently and roundtrips.
    let rep_data = vec![b'A'; 16 * 1024];
    let k_lz4 = ObjKey::parse("tier/compressible").unwrap();
    let m_lz4 = store
      .put(
        &k_lz4,
        &rep_data,
        PutCond::if_absent()
          .with_codec(CodecKind::Lz4Fast)
          .with_stream_class(StreamClass::Fresh),
      )
      .await
      .unwrap();
    assert_eq!(m_lz4.codec, CodecKind::Lz4Fast);
    assert!(!m_lz4.high_entropy_hint);
    assert_eq!(m_lz4.size_byte, rep_data.len() as u64);
    assert_eq!(store.get(&k_lz4).await.unwrap().data, rep_data);

    // 2. High-entropy incompressible payload with Lz4Fast auto-probes and falls back to Raw + hint.
    let mut state = 0x1234_5678_9abc_def0_u64;
    let mut noise = vec![0_u8; 8192];
    for b in &mut noise {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      *b = (state >> 24) as u8;
    }
    let k_noise = ObjKey::parse("tier/noise").unwrap();
    let m_noise = store
      .put(
        &k_noise,
        &noise,
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await
      .unwrap();
    assert_eq!(m_noise.codec, CodecKind::Raw);
    assert!(m_noise.high_entropy_hint);
    assert_eq!(store.get(&k_noise).await.unwrap().data, noise);

    // 3. EC shard passthrough: Raw + high_entropy_hint=true stays Raw without probing.
    let k_ec = ObjKey::parse("ec/shard/0").unwrap();
    let m_ec = store
      .put(
        &k_ec,
        &rep_data,
        PutCond::if_absent()
          .with_codec(CodecKind::Raw)
          .with_high_entropy_hint(true)
          .with_stream_class(StreamClass::ColdRepack),
      )
      .await
      .unwrap();
    assert_eq!(m_ec.codec, CodecKind::Raw);
    assert!(m_ec.high_entropy_hint);
    assert_eq!(m_ec.stream_class, StreamClass::ColdRepack);

    // 4. Seal segment 0 and verify Bf8Ref negative filter + PtrMphRef slot index.
    let sealed_id = store.seal_active_segment().await.unwrap();
    assert_eq!(sealed_id, 0);
    assert_eq!(store.active_seg_id(), 1);
    let off_lz4 = store
      .lookup_sealed_segment(0, &k_lz4)
      .await
      .unwrap()
      .expect("k_lz4 must be indexed in sealed segment 0");
    let off_noise = store
      .lookup_sealed_segment(0, &k_noise)
      .await
      .unwrap()
      .expect("k_noise must be indexed in sealed segment 0");
    assert_ne!(off_lz4, off_noise);
    let missing = ObjKey::parse("tier/definitely-absent").unwrap();
    assert_eq!(
      store.lookup_sealed_segment(0, &missing).await.unwrap(),
      None
    );

    // 5. Online expansion via MemVolStore::grow_to + refresh_capacity.
    let new_cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
    mem.grow_to(new_cap).unwrap();
    assert_eq!(store.refresh_capacity().await.unwrap(), new_cap);
  });
}

#[test]
fn o13_shrink_evacuates_tail_and_discards_across_dir_and_mem() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // Part A: DirSegVol shrink deletes tail segment files and preserves tail objects.
    let dir = CleanDir(temp_root("dir-shrink"));
    let seg_bytes = 64 * 1024_u64;
    let store = DiskObjStore::open_with_raw_probe(DiskCfg::new(dir.0.clone()), None, seg_bytes)
      .await
      .unwrap();
    assert_eq!(store.vol().vol_kind(), VolKind::DirSeg);

    // Put object in seg 0, rotate to seg 1, seg 2, put tail objects on seg 2.
    let k0 = ObjKey::parse("head/k0").unwrap();
    store
      .put(&k0, b"head-v0", PutCond::if_absent())
      .await
      .unwrap();
    store.seal_active_segment().await.unwrap(); // seg 0 sealed -> active 1
    store.seal_active_segment().await.unwrap(); // seg 1 sealed -> active 2 (empty seg 1 has 0 live!)

    let tail_payload = vec![0x6B_u8; 4096];
    let k_tail = ObjKey::parse("tail/k2").unwrap();
    store
      .put(&k_tail, &tail_payload, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(store.active_seg_id(), 2);

    // Shrink to 2 usable segments (256 KiB + 2 * 64 KiB = 384 KiB).
    let target = SUPERBLOCK_GUARD_SIZE as u64 + 2 * seg_bytes;
    store.shrink_to(target).await.unwrap();
    assert_eq!(store.vol().capacity_byte(), target);
    assert_eq!(store.get(&k0).await.unwrap().data, b"head-v0");
    assert_eq!(store.get(&k_tail).await.unwrap().data, tail_payload);
    assert!(store.active_seg_id() < 2);
    drop(store);

    // Reopen shrunk store and confirm data intact.
    let reopened = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    assert_eq!(reopened.get(&k0).await.unwrap().data, b"head-v0");
    assert_eq!(reopened.get(&k_tail).await.unwrap().data, tail_payload);
    drop(reopened);

    // Verify zero-config DirSegVol shrink removes tail file segment indices >= 6 (384 KiB / 64 KiB).
    let seg_dir = dir.0.join("segments");
    let dv = DirSegVol::open(&seg_dir, 4096, seg_bytes, target)
      .await
      .unwrap();
    assert_eq!(dv.capacity_byte(), target);
    assert!(!seg_dir.join("seg_000010.dat").exists());

    // Part B: Simulate crash mid-shrink (EVACUATING superblock persisted), verify reopen resumes shrink!
    let dir_c = CleanDir(temp_root("mem-crash-shrink"));
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let cfg_c = DiskCfg::new(dir_c.0.clone());
    let s_c = DiskObjStore::open_with_vol_and_seg(cfg_c.clone(), mem.clone(), seg_bytes)
      .await
      .unwrap();
    s_c.put(&k0, b"stay-0", PutCond::if_absent()).await.unwrap();
    s_c.seal_active_segment().await.unwrap();
    s_c.seal_active_segment().await.unwrap(); // active = 2
    s_c
      .put(&k_tail, &tail_payload, PutCond::if_absent())
      .await
      .unwrap();
    drop(s_c);

    // Inject SHRINK_STATE_EVACUATING on 4-slot superblock quorum before tail discard.
    let mut raw_slots = [
      vec![0u8; 4096],
      vec![0u8; 4096],
      vec![0u8; 4096],
      vec![0u8; 4096],
    ];
    for (idx, off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
      mem.read_at(*off, &mut raw_slots[idx]).await.unwrap();
    }
    let mut sb =
      select_superblock_quorum([&raw_slots[0], &raw_slots[1], &raw_slots[2], &raw_slots[3]])
        .unwrap()
        .sb;
    sb.shrink_target_seg.set(2);
    sb.shrink_state.set(SHRINK_STATE_EVACUATING);
    sb.advance_chain();
    let mut blk = vec![0u8; SUPERBLOCK_SLOT_SIZE];
    for (idx, off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
      blk[..256].copy_from_slice(&sb.to_bytes_for_copy(idx as u16));
      mem.write_at(*off, &blk).await.unwrap();
    }
    mem.flush().await.unwrap();

    // Reopen must automatically resume evacuation + tail discard!
    let resumed = DiskObjStore::open_with_vol_and_seg(cfg_c, mem.clone(), seg_bytes)
      .await
      .unwrap();
    assert_eq!(resumed.get(&k0).await.unwrap().data, b"stay-0");
    assert_eq!(resumed.get(&k_tail).await.unwrap().data, tail_payload);
    assert!(!mem.discard_li().is_empty());
  });
}

#[test]
fn o13_raw_format_guard_blocks_gpt_dirty_volume() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let dir = CleanDir(temp_root("guard-block"));
    let img = dir.0.join("foreign_gpt.img");
    create_dir_all(&dir.0).unwrap();
    let f = File::create(&img).unwrap();
    f.set_len(1024 * 1024).unwrap();
    drop(f);

    let raw = RawBlockVol::open(&img).await.unwrap();
    let mut gpt = vec![0u8; raw.align_byte() as usize];
    gpt[512..520].copy_from_slice(b"EFI PART");
    raw.write_at(0, &gpt).await.unwrap();
    raw.flush().await.unwrap();

    let err = DiskObjStore::open_with_vol(DiskCfg::new(dir.0.clone()), raw)
      .await
      .err()
      .unwrap();
    let msg = err.to_string();
    assert!(msg.contains("GPT") || msg.contains("foreign"), "got {msg}");
  });
}

#[test]
fn o13_superblock_survives_single_slot_corruption() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let dir = CleanDir(temp_root("sb-fallback"));
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let cfg = DiskCfg::new(dir.0.clone());
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes)
      .await
      .unwrap();
    let key = ObjKey::parse("sb/key").unwrap();
    store
      .put(&key, b"sb-val", PutCond::if_absent())
      .await
      .unwrap();
    store.seal_active_segment().await.unwrap();
    drop(store);

    // Corrupt one 64 KiB superblock slot; 3/4 remaining slots mount and auto-repair!
    let mut bad = vec![0xFFu8; SUPERBLOCK_SLOT_SIZE];
    bad[0] ^= 0x55;
    mem
      .write_at(SUPERBLOCK_SLOT_OFFSETS[2], &bad)
      .await
      .unwrap();
    mem.flush().await.unwrap();

    // Must mount seamlessly using the intact 3/4 superblock quorum and auto-repair slot 2.
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes)
      .await
      .unwrap();
    assert_eq!(reopened.get(&key).await.unwrap().data, b"sb-val");

    let mut repaired_buf = vec![0u8; 4096];
    mem
      .read_at(SUPERBLOCK_SLOT_OFFSETS[2], &mut repaired_buf)
      .await
      .unwrap();
    let repaired = Superblock::decode_slot(&repaired_buf, 2).unwrap();
    assert_eq!(repaired.vol_uuid, reopened.vol_uuid());
  });
}
