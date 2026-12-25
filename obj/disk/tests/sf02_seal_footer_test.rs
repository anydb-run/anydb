//! Regression tests for SF02: SealFooter full-body meta_crc32c, zero-copy slots, and checked bounds.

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
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SealFooter},
};
use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, VolStore};
use hio::Runtime;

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

#[test]
fn seal_footer_rejects_all_section_bitflips_and_forged_meta_bounds_without_panic() {
  let dir = CleanDir(temp_root("seal-meta-crc"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes)
      .await
      .unwrap();

    let mut keys = Vec::new();
    for i in 0..8_u32 {
      let k = ObjKey::parse(&format!("seal/k/{i:02}")).unwrap();
      store
        .put(&k, format!("payload-{i:02}").as_bytes(), PutCond::if_absent())
        .await
        .unwrap();
      keys.push(k);
    }
    let sealed_id = store.seal_active_segment().await.unwrap();
    assert_eq!(sealed_id, 0);

    let seg_base = SUPERBLOCK_GUARD_SIZE as u64;
    let mut seg_buf = vec![0_u8; seg_bytes as usize];
    mem.read_at(seg_base, &mut seg_buf).await.unwrap();

    let footer_start = seg_bytes as usize - 64;
    let footer = SealFooter::decode(&seg_buf[footer_start..]).unwrap();
    let meta_start = footer.meta_start.get() as usize;
    let f_len = footer.filter_len.get() as usize;
    let m_len = footer.mph_len.get() as usize;
    let e_len = footer.entries_len.get() as usize;
    let x_len = footer.ext_len.get() as usize;
    assert!(f_len > 0 && m_len > 0 && e_len > 0 && x_len > 0);

    // Flip 1 bit in each of Bf8, PtrMph, SealSlot table, and SealMetaExt -> all return Corrupt!
    let section_offsets = [
      ("Bf8", meta_start + f_len / 2),
      ("PtrMph", meta_start + f_len + m_len / 2),
      ("SealSlots", meta_start + f_len + m_len + e_len / 2),
      ("SealMetaExt", meta_start + f_len + m_len + e_len + x_len - 1),
    ];
    for (name, byte_off) in section_offsets {
      let mut mutated = seg_buf.clone();
      mutated[byte_off] ^= 0x01;
      mem.write_at(seg_base, &mutated).await.unwrap();
      let res = store.lookup_sealed_segment(0, &keys[0]).await;
      assert!(
        matches!(res, Err(ObjErr::Corrupt { .. })),
        "bitflip in {name} at {byte_off} must return ObjErr::Corrupt, got {res:?}"
      );
    }

    // Forge out-of-bounds meta_start (bytes 24..32) and recompute footer crc32c:
    // must return Err(ObjErr::Corrupt) with zero underflow panic.
    let mut forged = seg_buf;
    let bogus_off = seg_bytes + 4096;
    forged[footer_start + 24..footer_start + 32].copy_from_slice(&bogus_off.to_le_bytes());
    let new_crc = Checksum::crc32c(&forged[footer_start..footer_start + 60]).value;
    forged[footer_start + 60..footer_start + 64].copy_from_slice(&new_crc.to_le_bytes());
    mem.write_at(seg_base, &forged).await.unwrap();

    let res_forged = store.lookup_sealed_segment(0, &keys[0]).await;
    assert!(
      matches!(res_forged, Err(ObjErr::Corrupt { .. })),
      "forged out-of-bounds meta_start must return ObjErr::Corrupt without panic, got {res_forged:?}"
    );
  });
}
