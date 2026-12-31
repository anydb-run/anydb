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
  seal::SEAL_FOOTER_LEN,
  seg_proto::{
    SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_SLOT_SIZE, SealFooter, Superblock,
  },
  vol::RawBlockVol,
};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjKey, ObjStore, PutCond, StreamClass, VolStore};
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
  rt.block_on(Box::pin(async {
    // 64 KiB segments over 512 KiB MemVolStore (6 usable segments after 256 KiB header).
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes, 4096).unwrap();
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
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

    // 4. Seal segment 0 and verify footer metadata + catalog reads remain intact.
    let sealed_id = store.seal_active_segment().await.unwrap();
    assert_eq!(sealed_id, 0);
    assert_eq!(store.active_seg_id(), 1);
    let mut tail_blk = vec![0_u8; 4096];
    mem
      .read_at(
        SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes - 4096,
        &mut tail_blk,
      )
      .await
      .unwrap();
    let footer = SealFooter::decode(&tail_blk[4096 - SEAL_FOOTER_LEN..]).unwrap();
    assert_eq!(footer.seg_id.get(), 0);
    assert_eq!(footer.seg_gen.get(), 0);
    assert_eq!(footer.live_count.get(), 3);
    assert_eq!(store.get(&k_lz4).await.unwrap().data, rep_data);
    assert_eq!(store.get(&k_noise).await.unwrap().data, noise);
    assert_eq!(store.get(&k_ec).await.unwrap().data, rep_data);

    // 5. Online expansion via MemVolStore::grow_to + refresh_capacity.
    let new_cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
    mem.grow_to(new_cap).unwrap();
    assert_eq!(store.refresh_capacity().await.unwrap(), new_cap);
  }));
}

#[test]
fn o13_raw_format_guard_blocks_gpt_dirty_volume() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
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
  }));
}

#[test]
fn o13_superblock_survives_single_slot_corruption() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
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
  }));
}
