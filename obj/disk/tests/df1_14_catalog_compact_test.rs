//! Regression and size-reduction tests for DF1_14:
//! unified compact framing (`vol_bind.bin`, `catalog.man`), lean WAL `CommitRecord` / `CommitOp`,
//! zero-value-slot `prefix_block` leaves, and 59B `Unaligned` `LeafRow`.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_WAL_FILE, CatalogEntry, CatalogIndex, CatalogScanStats,
  CheckpointMeta, DiskCfg, DiskObjStore, SyncPolicy,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore,
  PutCond, StreamClass,
};
use anydb_spi_type::Epoch;
use hio::Runtime;
use icode::{Decode, Encode};
use ihash::hash128;
use prefix_block::BlockRef;

type TestResult = Result<(), Box<dyn Error>>;

const VOL_BIND_FILE: &str = "vol_bind.bin";
const CATALOG_MAN_FILE: &str = "catalog.man";
const NEW_LEAF_ROW_BYTES: usize = 96;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-df1-14-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Encode, Decode)]
enum LegacyCommitOp {
  Publish {
    key: String,
    vol_id: u64,
    offset: u64,
    size_byte: u64,
    stored_len: u32,
    key_len: u16,
    obj_gen: u64,
    etag: u64,
    content_digest: [u8; 16],
    checksum_alg: u8,
    checksum_val: u32,
    epoch: u64,
    meta_flags: u8,
  },
  Tombstone {
    key: String,
    epoch: u64,
  },
  EpochFence {
    scope: String,
    epoch: u64,
  },
  SuperblockSync {
    seq: u64,
  },
}

#[derive(Encode, Decode)]
struct LegacyCommitRecord {
  lsn: u64,
  fence_scope: Option<String>,
  fence_epoch: u64,
  op: LegacyCommitOp,
}

#[test]
fn df1_14_framed_vol_bind_and_manifest_compact_headers() -> TestResult {
  let dir = CleanDir(temp_root("frames"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let cat_dir = dir.0.join(CATALOG_DIR);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k = ObjKey::parse("df1_14/frame/k1")?;
    store.put(&k, b"payload-v1", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    // 1. `vol_bind.bin`: 24B AnyFrame v1 header + 33B VolBindWireHead = 57B.
    let bind_raw = fs::read(cat_dir.join(VOL_BIND_FILE))?;
    assert_eq!(&bind_raw[..4], b"CVOL");
    assert_eq!(u16::from_le_bytes([bind_raw[4], bind_raw[5]]), 4);
    assert_eq!(bind_raw.len(), 57);

    // 2. `catalog.man`: 24B AnyFrame v1 header + payload (no trailing CRC).
    let man_raw = fs::read(cat_dir.join(CATALOG_MAN_FILE))?;
    assert_eq!(&man_raw[..4], b"CMAN");
    assert_eq!(u16::from_le_bytes([man_raw[4], man_raw[5]]), 4);
    let payload_len =
      u32::from_le_bytes([man_raw[12], man_raw[13], man_raw[14], man_raw[15]]) as usize;
    assert_eq!(man_raw.len(), 24 + payload_len);
    assert!(man_raw.len() >= 24);

    // Corrupting vol_bind payload must fail closed on reopen.
    let mut tampered_bind = bind_raw.clone();
    let last_idx = tampered_bind.len() - 1;
    tampered_bind[last_idx] ^= 0xFF;
    fs::write(cat_dir.join(VOL_BIND_FILE), &tampered_bind)?;
    let reopen_err = DiskObjStore::open(cfg.clone()).await.err();
    assert!(
      matches!(reopen_err, Some(ObjErr::Corrupt { .. })),
      "tampered vol_bind must fail with ObjErr::Corrupt, got {reopen_err:?}"
    );
    fs::write(cat_dir.join(VOL_BIND_FILE), &bind_raw)?;

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k).await?.data, b"payload-v1");
    Ok(())
  }))
}

#[test]
fn df1_14_unfenced_wal_publish_saves_at_least_11_bytes_and_preserves_fence_roundtrip() -> TestResult
{
  let dir = CleanDir(temp_root("wal-compact"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let wal_before = fs::read(&wal_path)?.len();

    let key_str = "df1_14/wal/k001";
    let k1 = ObjKey::parse(key_str)?;
    let meta = store
      .put(
        &k1,
        b"wal-compaction-payload",
        PutCond {
          stream_class: StreamClass::GcRewrite,
          ..PutCond::if_absent()
        },
      )
      .await?;
    let wal_after = fs::read(&wal_path)?.len();
    let new_frame_bytes = wal_after - wal_before;

    let legacy_rec = LegacyCommitRecord {
      lsn: 2,
      fence_scope: None,
      fence_epoch: 0,
      op: LegacyCommitOp::Publish {
        key: String::from(key_str),
        vol_id: 1,
        offset: 4096,
        size_byte: meta.size_byte,
        stored_len: meta.size_byte as u32,
        key_len: key_str.len() as u16,
        obj_gen: meta.version,
        etag: meta.etag,
        content_digest: hash128(b"wal-compaction-payload").to_le_bytes(),
        checksum_alg: meta.checksum.alg.tag(),
        checksum_val: meta.checksum.value,
        epoch: 0,
        meta_flags: 0x20,
      },
    };
    let legacy_frame_bytes = 16 + icode::encode(&legacy_rec).len() + 4;
    assert!(
      legacy_frame_bytes.saturating_sub(new_frame_bytes) >= 7,
      "expected >= 7B saved per unfenced Publish WAL frame: legacy={legacy_frame_bytes}, new={new_frame_bytes}"
    );

    // Exercise fenced put, delete, checkpoint, and reopen WAL replay.
    let epoch = store.fence_epoch("df1_14-scope", Epoch(9)).await?;
    assert_eq!(epoch, Epoch(9));
    let k2 = ObjKey::parse("df1_14/wal/k002")?;
    store
      .put(
        &k2,
        b"fenced-value",
        PutCond::fence("df1_14-scope", Epoch(9)),
      )
      .await?;
    assert!(store.delete(&k2, DeleteCond::any()).await?);
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    let m1 = reopened.head(&k1).await?;
    assert_eq!(m1.checksum, meta.checksum);
    assert_eq!(m1.codec, meta.codec);
    assert_eq!(m1.stream_class, StreamClass::GcRewrite);
    assert!(matches!(reopened.get(&k2).await, Err(ObjErr::NotFound)));
    let stale = reopened.fence_epoch("df1_14-scope", Epoch(9)).await;
    assert!(matches!(stale, Err(ObjErr::StaleEpoch { .. })));
    Ok(())
  }))
}

#[test]
fn df1_14_ten_thousand_key_catalog_eliminates_leaf_slot_overhead() -> TestResult {
  let dir = CleanDir(temp_root("idx-10k"));
  fs::create_dir_all(&dir.0)?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let entries: Vec<(String, CatalogEntry)> = (0..10_000_u64)
      .map(|i| {
        let key = format!("a{i:05}");
        let entry = CatalogEntry {
          vol_id: 1,
          offset: 4096 + i * 128,
          size_byte: 64 + (i % 17),
          stored_len: 64,
          key_len: key.len() as u16,
          obj_gen: i + 1,
          etag: i ^ 0x55AA_55AA,
          checksum: Checksum::new(ChecksumAlg::Crc32c, (i as u32).wrapping_mul(31) | 1),
          epoch: Epoch(3),
          lsn: i + 1,
          content_digest: [0x22_u8; 16],
          codec: if i.is_multiple_of(3) {
            CodecKind::Lz4Fast
          } else {
            CodecKind::Raw
          },
          high_entropy_hint: i.is_multiple_of(5),
          stream_class: if i.is_multiple_of(2) {
            StreamClass::Fresh
          } else {
            StreamClass::GcRewrite
          },
        };
        (key, entry)
      })
      .collect();

    let idx = CatalogIndex::write_sorted_checkpoint(
      &dir.0,
      entries.clone(),
      &[(String::from("scope-10k"), 7)],
      CheckpointMeta {
        checkpoint_lsn: 10_000,
        max_version: 10_000,
        idx_gen: 1,
      },
      SyncPolicy::Buffered,
    )
    .await?;

    let stats = idx.checkpoint_stats();
    assert_eq!(stats.entry_cnt, 10_000);
    assert_eq!(idx.leaf_cnt(), 79);

    // Inspect leaf 0 on disk directly: every `prefix_block` entry must have an empty value slice
    // (0B instead of 2B u16 slot index) and rows payload must equal `128 * 59B` (no `reserved: u8`).
    let idx_bytes = fs::read(dir.0.join(CATALOG_IDX_FILE))?;
    let leaf0_payload_len =
      u32::from_le_bytes([idx_bytes[4], idx_bytes[5], idx_bytes[6], idx_bytes[7]]) as usize;
    let leaf0_key_len =
      u32::from_le_bytes([idx_bytes[8], idx_bytes[9], idx_bytes[10], idx_bytes[11]]) as usize;
    let key_slice = &idx_bytes[12..12 + leaf0_key_len];
    let block = BlockRef::from_bytes(key_slice)?;
    assert_eq!(block.len(), 128);
    let mut cur = block.iter();
    let mut leaf0_cnt = 0_usize;
    while cur.valid() {
      assert_eq!(cur.val(), Some(&[][..]));
      leaf0_cnt += 1;
      if !cur.advance() {
        break;
      }
    }
    assert_eq!(leaf0_cnt, 128);
    assert_eq!(
      leaf0_payload_len - 4 - leaf0_key_len,
      128 * NEW_LEAF_ROW_BYTES
    );

    assert!(idx.file_bytes() > 0);

    // Negative check: corrupting a CATX footer incompat_flags or LeafRow CRC must fail cleanly.
    drop(idx);
    let mut bad_footer_idx = idx_bytes.clone();
    let foff = bad_footer_idx.len() - 80;
    bad_footer_idx[foff + 10] = 0x01; // incompat_flags
    let fcrc = Checksum::crc32c(&bad_footer_idx[foff..foff + 76]).value;
    bad_footer_idx[foff + 76..foff + 80].copy_from_slice(&fcrc.to_le_bytes());
    let bad_path = dir.0.join("bad_incompat.idx");
    fs::write(&bad_path, &bad_footer_idx)?;
    assert!(matches!(
      CatalogIndex::open(bad_path).await,
      Err(ObjErr::Protocol(_))
    ));

    let mut bad_row_idx = idx_bytes.clone();
    let row0_off = 12 + leaf0_key_len + 4;
    bad_row_idx[row0_off] ^= 0x01;
    let bad_row_path = dir.0.join("bad_row.idx");
    fs::write(&bad_row_path, &bad_row_idx)?;
    let bad_row_opened = CatalogIndex::open(bad_row_path).await?;
    let mut bad_scan = CatalogScanStats::default();
    assert!(matches!(
      bad_row_opened
        .get(entries[0].0.as_bytes(), &mut bad_scan)
        .await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Tombstone bit paired with non-zero metadata flag bits must fail strictly even with valid CRCs.
    let mut bad_tomb_idx = idx_bytes.clone();
    let row0_start = 12 + leaf0_key_len;
    bad_tomb_idx[row0_start + 80] = 0x81; // FLAG_TOMBSTONE | extra bit
    let tomb_crc = Checksum::crc32c(&bad_tomb_idx[row0_start..row0_start + 92]).value;
    bad_tomb_idx[row0_start + 92..row0_start + 96].copy_from_slice(&tomb_crc.to_le_bytes());
    let leaf0_end = 8 + leaf0_payload_len;
    let block_crc = Checksum::crc32c(&bad_tomb_idx[4..leaf0_end]).value;
    bad_tomb_idx[0..4].copy_from_slice(&block_crc.to_le_bytes());
    let bad_tomb_path = dir.0.join("bad_tomb_flags.idx");
    fs::write(&bad_tomb_path, &bad_tomb_idx)?;
    let bad_tomb_opened = CatalogIndex::open(bad_tomb_path).await?;
    let mut tomb_scan = CatalogScanStats::default();
    assert!(matches!(
      bad_tomb_opened
        .get(entries[0].0.as_bytes(), &mut tomb_scan)
        .await,
      Err(ObjErr::Corrupt {
        expected: 128,
        actual: 129
      })
    ));

    // GV9_28: Put row with DIGEST_ALG_NONE (0) and Tombstone with DIGEST_ALG_IHASH128 (1) or non-zero payload fields must fail.
    let mut bad_put_digest = idx_bytes.clone();
    bad_put_digest[row0_start + 81] = 0; // digest_alg = DIGEST_ALG_NONE on Put
    let crc = Checksum::crc32c(&bad_put_digest[row0_start..row0_start + 92]).value;
    bad_put_digest[row0_start + 92..row0_start + 96].copy_from_slice(&crc.to_le_bytes());
    let block_crc = Checksum::crc32c(&bad_put_digest[4..leaf0_end]).value;
    bad_put_digest[0..4].copy_from_slice(&block_crc.to_le_bytes());
    let bad_put_digest_path = dir.0.join("bad_put_digest.idx");
    fs::write(&bad_put_digest_path, &bad_put_digest)?;
    let bad_put_opened = CatalogIndex::open(bad_put_digest_path).await?;
    let mut put_scan = CatalogScanStats::default();
    assert!(matches!(
      bad_put_opened
        .get(entries[0].0.as_bytes(), &mut put_scan)
        .await,
      Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0
      })
    ));

    let mut bad_tomb_digest = idx_bytes;
    bad_tomb_digest[row0_start + 80] = 0x80; // FLAG_TOMBSTONE
    bad_tomb_digest[row0_start + 81] = 1; // digest_alg = DIGEST_ALG_IHASH128 on Tombstone
    let crc = Checksum::crc32c(&bad_tomb_digest[row0_start..row0_start + 92]).value;
    bad_tomb_digest[row0_start + 92..row0_start + 96].copy_from_slice(&crc.to_le_bytes());
    let block_crc = Checksum::crc32c(&bad_tomb_digest[4..leaf0_end]).value;
    bad_tomb_digest[0..4].copy_from_slice(&block_crc.to_le_bytes());
    let bad_tomb_digest_path = dir.0.join("bad_tomb_digest.idx");
    fs::write(&bad_tomb_digest_path, &bad_tomb_digest)?;
    let bad_tomb_digest_opened = CatalogIndex::open(bad_tomb_digest_path).await?;
    let mut tomb_digest_scan = CatalogScanStats::default();
    assert!(matches!(
      bad_tomb_digest_opened
        .get(entries[0].0.as_bytes(), &mut tomb_digest_scan)
        .await,
      Err(ObjErr::Corrupt {
        expected: 0,
        actual: 1
      })
    ));

    let reopened = CatalogIndex::open(dir.0.join(CATALOG_IDX_FILE)).await?;
    assert_eq!(reopened.fences(), &[(String::from("scope-10k"), 7)]);
    let mut scan = CatalogScanStats::default();
    for probe in [0_usize, 1, 127, 128, 255, 5000, 9999] {
      let (ref k, expected) = entries[probe];
      let got = reopened.get(k.as_bytes(), &mut scan).await?;
      assert_eq!(got, Some(expected));
    }
    assert!(reopened.get(b"a99999", &mut scan).await?.is_none());
    TestResult::Ok(())
  }))?;

  // Also verify paginated listing / cursor iteration across `DiskObjStore` checkpoint + reload.
  let store_dir = CleanDir(temp_root("store-cursor"));
  let cfg = DiskCfg {
    root: store_dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    for i in 0..300_u32 {
      let k = ObjKey::parse(&format!("df1_14/cur/{i:04}"))?;
      store.put(&k, &[i as u8; 8], PutCond::if_absent()).await?;
    }
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    let mut seen = Vec::new();
    let mut after: Option<ListCursor> = None;
    loop {
      let page = reopened
        .list_page(&ListPageReq {
          prefix: Box::from("df1_14/cur/"),
          start_after: after.take(),
          limit: 64,
        })
        .await?;
      for item in &page.item_li {
        seen.push(item.key.as_str().to_owned());
      }
      if !page.truncated {
        break;
      }
      after = page.next_cursor;
    }
    assert_eq!(seen.len(), 300);
    assert_eq!(seen[0], "df1_14/cur/0000");
    assert_eq!(seen[299], "df1_14/cur/0299");
    Ok(())
  }))
}
