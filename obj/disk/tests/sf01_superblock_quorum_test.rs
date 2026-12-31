//! Acceptance tests for SF01: 4-slot 64 KiB Superblock quorum, chain verify, cluster UUID, and zero-RMW writes.

#[path = "sf01_superblock_quorum_test/new_raw.rs"]
mod new_raw;

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs::{self, File},
  io::{Seek, SeekFrom, Write},
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, PreparedRawVolumes, SyncPolicy,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_SLOT_SIZE, Superblock},
  vol::RawBlockVol,
};
use anydb_spi_obj::{
  ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-sf01-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

type WriteSpans = Rc<RefCell<Vec<(u64, usize)>>>;

#[derive(Clone)]
struct FaultVol {
  inner: MemVolStore,
  misdirect_slot1_to_slot0: Rc<Cell<bool>>,
  misdirect_all_to_slot0: Rc<Cell<bool>>,
  read_offsets: Rc<RefCell<Vec<u64>>>,
  write_spans: WriteSpans,
  flushes: Rc<Cell<usize>>,
}

impl FaultVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      misdirect_slot1_to_slot0: Rc::new(Cell::new(false)),
      misdirect_all_to_slot0: Rc::new(Cell::new(false)),
      read_offsets: Rc::new(RefCell::new(Vec::new())),
      write_spans: Rc::new(RefCell::new(Vec::new())),
      flushes: Rc::new(Cell::new(0)),
    }
  }

  fn reset_io(&self) {
    self.read_offsets.borrow_mut().clear();
    self.write_spans.borrow_mut().clear();
    self.flushes.set(0);
  }

  fn assert_read_only(&self) {
    assert!(self.write_spans.borrow().is_empty());
    assert_eq!(self.flushes.get(), 0);
  }
}

impl VolStore for FaultVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.read_offsets.borrow_mut().push(offset);
    let is_misdirected = (self.misdirect_all_to_slot0.get()
      && SUPERBLOCK_SLOT_OFFSETS.contains(&offset))
      || (self.misdirect_slot1_to_slot0.get() && offset == SUPERBLOCK_SLOT_OFFSETS[1]);
    let actual_off = if is_misdirected {
      SUPERBLOCK_SLOT_OFFSETS[0]
    } else {
      offset
    };
    self.inner.read_at(actual_off, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.write_spans.borrow_mut().push((offset, data.len()));
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.flushes.set(self.flushes.get() + 1);
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn superblock_4slot_tear_misdirect_rollback_chain_and_zero_rmw() {
  let dir = CleanDir(temp_root("quorum"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes, 65_536).unwrap();
    let vol = FaultVol::new(mem.clone());
    let cluster_a = [0xAA_u8; 16];
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };

    let store = DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a)
      .await
      .unwrap();
    assert_eq!(store.cluster_uuid(), cluster_a);
    let key = ObjKey::parse("sf01/key").unwrap();
    store
      .put(&key, b"value-v1", PutCond::if_absent())
      .await
      .unwrap();

    // Advance superblock chain via seal_active_segment and prove 0-RMW direct 64 KiB slot writes.
    vol.reset_io();
    let _ = store.seal_active_segment().await.unwrap();
    let sb_reads = vol
      .read_offsets
      .borrow()
      .iter()
      .filter(|off| **off < SUPERBLOCK_GUARD_SIZE as u64)
      .count();
    assert_eq!(
      sb_reads, 0,
      "superblock update must perform 0 RMW reads in guard region"
    );
    let sb_writes: Vec<(u64, usize)> = vol
      .write_spans
      .borrow()
      .iter()
      .copied()
      .filter(|(off, _)| SUPERBLOCK_SLOT_OFFSETS.contains(off))
      .collect();
    assert_eq!(sb_writes.len(), 4);
    for (off, len) in sb_writes {
      assert_eq!(len, SUPERBLOCK_SLOT_SIZE);
      assert_eq!(off % (SUPERBLOCK_SLOT_SIZE as u64), 0);
    }

    // Snapshot seq=1 and seq=3 superblock slot bytes for rollback/chain tests.
    let _ = store.seal_active_segment().await.unwrap(); // seq = 3
    drop(store);

    let mut slot0_seq3 = vec![0_u8; SUPERBLOCK_SLOT_SIZE];
    mem
      .read_at(SUPERBLOCK_SLOT_OFFSETS[0], &mut slot0_seq3)
      .await
      .unwrap();
    let sb3 = Superblock::decode_slot(&slot0_seq3, 0).unwrap();
    assert_eq!(sb3.seq.get(), 4);
    assert_ne!(sb3.parent_checksum, [0_u8; 16]);

    // 1. Full 64 KiB tear in slot 1 -> mounts and auto-repairs slot 1.
    mem
      .write_at(
        SUPERBLOCK_SLOT_OFFSETS[1],
        &vec![0x5E_u8; SUPERBLOCK_SLOT_SIZE],
      )
      .await
      .unwrap();
    vol.reset_io();
    let rejected =
      DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, [0xBB; 16]).await;
    assert!(matches!(rejected, Err(ObjErr::Backend(msg)) if msg.contains("cluster UUID mismatch")));
    vol.assert_read_only();
    let reopened =
      DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a)
        .await
        .unwrap();
    assert!(vol.flushes.get() > 0);
    assert_eq!(reopened.get(&key).await.unwrap().data, b"value-v1");
    drop(reopened);
    let mut repaired_slot1 = vec![0_u8; 65_536];
    mem
      .read_at(SUPERBLOCK_SLOT_OFFSETS[1], &mut repaired_slot1)
      .await
      .unwrap();
    assert_eq!(
      Superblock::decode_slot(&repaired_slot1, 1)
        .unwrap()
        .seq
        .get(),
      4
    );

    // 2. Misdirected read on slot 1 alone -> mounts with 3/4 quorum; all 4 slots misdirected -> Err(Corrupt).
    vol.misdirect_slot1_to_slot0.set(true);
    let ok_mis1 =
      DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a)
        .await
        .unwrap();
    assert_eq!(ok_mis1.get(&key).await.unwrap().data, b"value-v1");
    drop(ok_mis1);
    vol.misdirect_slot1_to_slot0.set(false);

    vol.misdirect_all_to_slot0.set(true);
    let err_mis_all =
      DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a).await;
    assert!(
      matches!(err_mis_all, Err(ObjErr::Corrupt { .. })),
      "quad misdirected superblock read must fail with Corrupt"
    );
    vol.misdirect_all_to_slot0.set(false);

    // 3. Rollback 2 slots to seq=1 while 2 slots hold seq=3 -> broken parent_checksum chain must fail!
    let mut sb_old = Superblock::new(
      cluster_a,
      sb3.vol_uuid,
      sb3.vol_bytes.get(),
      seg_bytes,
      65_536,
    );
    let mut old_buf = vec![0_u8; SUPERBLOCK_SLOT_SIZE];
    for idx in [0_usize, 1_usize] {
      old_buf[..256].copy_from_slice(&sb_old.to_bytes_for_copy(idx as u16));
      mem
        .write_at(SUPERBLOCK_SLOT_OFFSETS[idx], &old_buf)
        .await
        .unwrap();
    }
    let err_rollback =
      DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a).await;
    assert!(
      matches!(err_rollback, Err(ObjErr::Corrupt { .. })),
      "2-slot rollback with broken parent_checksum chain must fail with Corrupt"
    );

    // 4. Valid 2-of-4 mid-commit chain (slots 0..1 at seq=2, slots 2..3 at seq=3 chaining to seq=2) -> mounts and repairs!
    let mut sb2 = sb_old;
    sb2.active_seg_id.set(1);
    sb2.next_seg_id.set(2);
    sb2.advance_chain(); // seq = 2
    let mut sb3_chained = sb2;
    sb3_chained.active_seg_id.set(2);
    sb3_chained.next_seg_id.set(3);
    sb3_chained.advance_chain(); // seq = 3, parent_checksum == sb2.checksum
    let mut buf = vec![0_u8; SUPERBLOCK_SLOT_SIZE];
    for (idx, &slot_off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate().take(2) {
      buf[..256].copy_from_slice(&sb2.to_bytes_for_copy(idx as u16));
      mem.write_at(slot_off, &buf).await.unwrap();
    }
    for (idx, &slot_off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate().skip(2) {
      buf[..256].copy_from_slice(&sb3_chained.to_bytes_for_copy(idx as u16));
      mem.write_at(slot_off, &buf).await.unwrap();
    }
    let recovered = DiskObjStore::open_with_cluster_vol(cfg, vol, seg_bytes, cluster_a)
      .await
      .unwrap();
    assert_eq!(recovered.active_seg_id(), 2);
  }));
}

#[test]
fn cross_cluster_raw_disk_mount_is_rejected() {
  let dir_a = CleanDir(temp_root("cluster-a"));
  let dir_b = CleanDir(temp_root("cluster-b"));
  let raw_img = dir_a.0.join("shared_raw.img");
  fs::create_dir_all(&dir_a.0).unwrap();
  let f = File::create(&raw_img).unwrap();
  f.set_len(32 * 1024 * 1024).unwrap();
  drop(f);

  let cluster_a = [0x11_u8; 16];
  let cluster_b = [0x22_u8; 16];

  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store_a =
      DiskObjStore::open_raw_in_cluster(DiskCfg::new(dir_a.0.join("store")), &raw_img, cluster_a)
        .await
        .unwrap();
    let k = ObjKey::parse("cluster/obj").unwrap();
    store_a
      .put(&k, b"cluster-a-only", PutCond::if_absent())
      .await
      .unwrap();
    let uuid = store_a.vol_uuid();
    drop(store_a);

    let mut f = File::options().write(true).open(&raw_img).unwrap();
    f.seek(SeekFrom::Start(SUPERBLOCK_SLOT_OFFSETS[1])).unwrap();
    f.write_all(&[0x5E; 256]).unwrap();
    drop(f);
    let before = fs::read(&raw_img).unwrap();

    // Cluster B attempting to mount Cluster A's raw disk must fail cleanly.
    let err =
      DiskObjStore::open_raw_in_cluster(DiskCfg::new(dir_b.0.join("store")), &raw_img, cluster_b)
        .await
        .err()
        .expect("cross-cluster raw mount must fail");
    assert!(
      err.to_string().contains("cluster UUID mismatch"),
      "unexpected error: {err}"
    );
    assert!(fs::read(&raw_img).unwrap() == before);
    let unbound = DiskCfg::new(dir_b.0.join("store"));
    let result = DiskObjStore::open_raw(unbound.clone(), &raw_img).await;
    assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("missing catalog binding")));
    let result = DiskObjStore::open_raw_in_cluster(unbound, &raw_img, cluster_a).await;
    assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("missing catalog binding")));
    assert!(!dir_b.0.exists());
    assert!(fs::read(&raw_img).unwrap() == before);

    let restored = DiskObjStore::open_raw(DiskCfg::new(dir_a.0.join("store")), &raw_img)
      .await
      .unwrap();
    assert_eq!(restored.vol_uuid(), uuid);
    assert_eq!(restored.get(&k).await.unwrap().data, b"cluster-a-only");
    let offset = SUPERBLOCK_SLOT_OFFSETS[1] as usize;
    let image = fs::read(&raw_img).unwrap();
    assert_eq!(
      Superblock::decode_slot(&image[offset..], 1)
        .unwrap()
        .vol_uuid,
      uuid
    );
  }));
}

#[test]
fn superblock_quorum_writes_4k_sector_on_4k_aligned_volume() {
  let dir = CleanDir(temp_root("quorum-4k"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = FaultVol::new(mem.clone());
    let cluster_a = [0xCC_u8; 16];
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };

    let store = DiskObjStore::open_with_cluster_vol(cfg.clone(), vol.clone(), seg_bytes, cluster_a)
      .await
      .unwrap();
    let key = ObjKey::parse("sf01/4k-key").unwrap();
    store
      .put(&key, b"payload-4k", PutCond::if_absent())
      .await
      .unwrap();

    vol.reset_io();
    let _ = store.seal_active_segment().await.unwrap();
    let sb_reads = vol
      .read_offsets
      .borrow()
      .iter()
      .filter(|off| **off < SUPERBLOCK_GUARD_SIZE as u64)
      .count();
    assert_eq!(sb_reads, 0);

    let sb_writes: Vec<(u64, usize)> = vol
      .write_spans
      .borrow()
      .iter()
      .copied()
      .filter(|(off, _)| SUPERBLOCK_SLOT_OFFSETS.contains(off))
      .collect();
    assert_eq!(sb_writes.len(), 4);
    for (off, len) in sb_writes {
      assert_eq!(len, 4096);
      assert_eq!(off % 4096, 0);
    }
    drop(store);

    let reopened = DiskObjStore::open_with_cluster_vol(cfg, vol, seg_bytes, cluster_a)
      .await
      .unwrap();
    assert_eq!(reopened.get(&key).await.unwrap().data, b"payload-4k");
  }));
}

#[hio::test]
async fn ul1_54_foreign_volume_cannot_be_repaired_during_refresh_or_reopen() {
  let dir = CleanDir(temp_root("alien-uuid"));
  let cfg = DiskCfg::new(&dir.0);
  let stride = 64 * 1024;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 2 * stride, 4096).unwrap();
  let vol = FaultVol::new(mem.clone());
  let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), stride)
    .await
    .unwrap();
  let original = store.vol_uuid();
  let mut page = vec![0; 4096];
  mem
    .read_at(SUPERBLOCK_SLOT_OFFSETS[0], &mut page)
    .await
    .unwrap();
  let mut alien = Superblock::decode_slot(&page, 0).unwrap();
  alien.vol_uuid[0] ^= 1;
  alien.seq.set(alien.seq.get() + 1);
  for (idx, &offset) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    if idx == 1 {
      page.fill(0);
    } else {
      page[..256].copy_from_slice(&alien.to_bytes_for_copy(idx as u16));
    }
    mem.write_at(offset, &page).await.unwrap();
  }
  vol.reset_io();
  let refresh = store.refresh_capacity().await;
  assert!(matches!(refresh, Err(ObjErr::Backend(msg)) if msg.contains("volume UUID mismatch")));
  assert_eq!(store.vol_uuid(), original);
  vol.assert_read_only();
  drop(store);
  let reopen = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), stride).await;
  assert!(matches!(reopen, Err(ObjErr::Backend(msg)) if msg.contains("volume UUID mismatch")));
  vol.assert_read_only();
}

#[hio::test]
async fn ul1_54_raw_initialization_requires_explicit_whole_zero_image() {
  let dir = CleanDir(temp_root("image-authorization"));
  fs::create_dir_all(&dir.0).unwrap();
  let image = dir.0.join("raw.img");
  let root = dir.0.join("new-store");
  let stride = 64 * 1024;
  let mut bytes = vec![0; 2 * SUPERBLOCK_GUARD_SIZE + 3 * stride];
  fs::write(&image, &bytes).unwrap();
  let raw = RawBlockVol::open(&image).await.unwrap();
  let untrusted =
    DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&root), raw, stride as u64).await;
  assert!(matches!(untrusted, Err(ObjErr::Backend(msg)) if msg.contains("initialization refused")));
  assert!(fs::read(&image).unwrap() == bytes);
  assert!(!root.exists());

  for offset in [
    SUPERBLOCK_GUARD_SIZE,
    SUPERBLOCK_GUARD_SIZE + 4095,
    SUPERBLOCK_GUARD_SIZE + 4096,
    2 * SUPERBLOCK_GUARD_SIZE,
    bytes.len() - 1,
    bytes.len(),
  ] {
    let outside_capacity = offset == bytes.len();
    if outside_capacity {
      bytes.push(0);
    }
    bytes[offset] = 1;
    fs::write(&image, &bytes).unwrap();
    let result =
      DiskObjStore::open_with_raw_probe(DiskCfg::new(&root), Some(&image), stride as u64).await;
    if outside_capacity {
      // An unaligned final byte is outside the usable capacity.
      assert!(matches!(result, Err(ObjErr::Backend(_))));
    } else {
      assert!(matches!(result, Err(ObjErr::Backend(msg))
        if msg.as_ref() == format!("nonzero raw image data at byte {offset}")));
    }
    assert!(fs::read(&image).unwrap() == bytes);
    assert!(!root.exists());
    bytes[offset] = 0;
  }
}

#[hio::test]
async fn ul1_54_conflicting_valid_replica_is_not_a_repair_target() {
  let dir = CleanDir(temp_root("mixed-identity"));
  fs::create_dir_all(&dir.0).unwrap();
  let image = dir.0.join("raw.img");
  let cfg = DiskCfg::new(dir.0.join("store"));
  let stride = 64 * 1024;
  fs::write(&image, vec![0; SUPERBLOCK_GUARD_SIZE + 2 * stride]).unwrap();
  let store = DiskObjStore::open_with_raw_probe(cfg.clone(), Some(&image), stride as u64)
    .await
    .unwrap();
  drop(store);
  let mut bytes = fs::read(&image).unwrap();
  let offset = SUPERBLOCK_SLOT_OFFSETS[2] as usize;
  let mut foreign = Superblock::decode_slot(&bytes[offset..], 2).unwrap();
  foreign.vol_uuid[0] ^= 1;
  bytes[offset..offset + 256].copy_from_slice(&foreign.to_bytes_for_copy(2));
  fs::write(&image, &bytes).unwrap();

  let result = DiskObjStore::open(cfg).await;
  assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("volume UUID mismatch")));
  assert!(fs::read(&image).unwrap() == bytes);
}

#[hio::test]
async fn ul1_49_group_rechecks_every_handle_before_the_first_write() {
  let dir = CleanDir(temp_root("group-handles"));
  fs::create_dir_all(&dir.0).unwrap();
  let images = [dir.0.join("a.img"), dir.0.join("b.img")];
  let roots = [dir.0.join("meta-a"), dir.0.join("meta-b")];
  let targets = || {
    [
      (DiskCfg::new(&roots[0]), images[0].clone()),
      (DiskCfg::new(&roots[1]), images[1].clone()),
    ]
  };
  let len = 20 * 1024 * 1024;
  for path in &images {
    File::create(path).unwrap().set_len(len).unwrap();
  }
  let assert_unused = || {
    for root in &roots {
      assert!(!root.exists());
    }
    assert!(fs::read(&images[0]).unwrap().iter().all(|&byte| byte == 0));
  };

  #[cfg(unix)]
  {
    use std::os::unix::fs::symlink;

    let shared = dir.0.join("empty-catalog");
    fs::create_dir(&shared).unwrap();
    for root in &roots {
      fs::create_dir(root).unwrap();
      symlink(&shared, root.join(CATALOG_DIR)).unwrap();
    }
    let result = PreparedRawVolumes::prepare(targets()).await;
    assert!(
      matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("duplicate raw group catalog"))
    );
    assert!(fs::read_dir(&shared).unwrap().next().is_none());
    for root in &roots {
      fs::remove_file(root.join(CATALOG_DIR)).unwrap();
      fs::remove_dir(root).unwrap();
    }
    assert_unused();
  }

  let mut duplicate = targets();
  duplicate[1].1 = images[0].clone();
  assert!(PreparedRawVolumes::prepare(duplicate).await.is_err());
  assert_unused();

  let prepared = PreparedRawVolumes::prepare(targets()).await.unwrap();
  assert_unused();
  let old = dir.0.join("moved-b.img");
  fs::rename(&images[1], &old).unwrap();
  File::create(&images[1]).unwrap().set_len(len).unwrap();
  assert!(prepared.open().await.is_err());
  assert_unused();
  for path in [&images[1], &old] {
    assert!(fs::read(path).unwrap().iter().all(|&byte| byte == 0));
  }

  let prepared = PreparedRawVolumes::prepare(targets()).await.unwrap();
  let mut file = File::options().write(true).open(&images[1]).unwrap();
  file.seek(SeekFrom::End(-1)).unwrap();
  file.write_all(&[1]).unwrap();
  drop(file);
  assert!(prepared.open().await.is_err());
  assert_unused();
  let after = fs::read(&images[1]).unwrap();
  assert!(after[..after.len() - 1].iter().all(|&byte| byte == 0));
  assert_eq!(after.last(), Some(&1));
}

#[hio::test]
async fn ul1_49_group_refuses_torn_wal_or_slot_without_cleanup_and_reopens_clean_set() {
  let dir = CleanDir(temp_root("group-reopen"));
  fs::create_dir_all(&dir.0).unwrap();
  let targets = [
    (DiskCfg::new(dir.0.join("a")), dir.0.join("a.img")),
    (DiskCfg::new(dir.0.join("b")), dir.0.join("b.img")),
  ];
  for (_, path) in &targets {
    File::create(path)
      .unwrap()
      .set_len(20 * 1024 * 1024)
      .unwrap();
  }
  let stores = PreparedRawVolumes::prepare(targets.clone())
    .await
    .unwrap()
    .open()
    .await
    .unwrap();
  let key = ObjKey::parse("group/value").unwrap();
  for (idx, store) in stores.iter().enumerate() {
    store
      .put(&key, &[idx as u8], PutCond::if_absent())
      .await
      .unwrap();
  }
  let ids: Vec<_> = stores.iter().map(DiskObjStore::vol_uuid).collect();
  drop(stores);
  assert!(DiskObjStore::open_dir(targets[0].0.clone()).await.is_err());
  let stale = targets[0].0.root.join(CATALOG_DIR).join("vol_bind.bin.tmp");
  fs::write(&stale, b"untouched").unwrap();
  let wal = targets[1].0.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
  let original_len = fs::metadata(&wal).unwrap().len();
  let file = File::options().write(true).open(&wal).unwrap();
  file.set_len(original_len + 1).unwrap();
  assert!(PreparedRawVolumes::prepare(targets.clone()).await.is_err());
  assert_eq!(fs::metadata(&wal).unwrap().len(), original_len + 1);
  assert_eq!(fs::read(&stale).unwrap(), b"untouched");
  file.set_len(original_len).unwrap();
  drop(file);

  let mut image = fs::read(&targets[1].1).unwrap();
  let offset = SUPERBLOCK_SLOT_OFFSETS[2] as usize;
  image[offset] ^= 1;
  fs::write(&targets[1].1, &image).unwrap();
  assert!(PreparedRawVolumes::prepare(targets.clone()).await.is_err());
  assert!(fs::read(&targets[1].1).unwrap() == image);
  assert_eq!(fs::read(&stale).unwrap(), b"untouched");
  image[offset] ^= 1;
  fs::write(&targets[1].1, &image).unwrap();

  let stores = PreparedRawVolumes::prepare(targets)
    .await
    .unwrap()
    .open()
    .await
    .unwrap();
  for (idx, store) in stores.iter().enumerate() {
    assert_eq!(store.vol_uuid(), ids[idx]);
    assert_eq!(store.get(&key).await.unwrap().data, [idx as u8]);
  }
}

#[hio::test]
async fn raw_checkpoint_without_manifest_preserves_every_segment_before_mount() {
  use std::collections::BTreeMap;

  let root = temp_root("lost-manifest");
  fs::create_dir(&root).unwrap();
  let dir = CleanDir(root);
  let targets = [
    (DiskCfg::new(dir.0.join("a")), dir.0.join("a.img")),
    (DiskCfg::new(dir.0.join("b")), dir.0.join("b.img")),
  ];
  for (_, path) in &targets {
    File::create_new(path)
      .unwrap()
      .set_len(32 * 1024 * 1024)
      .unwrap();
  }
  let key = ObjKey::parse("restore/value").unwrap();
  let stores = PreparedRawVolumes::prepare(targets.clone())
    .await
    .unwrap()
    .open()
    .await
    .unwrap();
  for (idx, store) in stores.iter().enumerate() {
    store
      .put(&key, &[idx as u8], PutCond::if_absent())
      .await
      .unwrap();
    store.checkpoint_catalog().await.unwrap();
  }
  let ids: Vec<_> = stores.iter().map(DiskObjStore::vol_uuid).collect();
  drop(stores);

  let first = targets[0].0.root.join(CATALOG_DIR);
  let last = targets[1].0.root.join(CATALOG_DIR);
  let man = last.join("catalog.man");
  let saved = dir.0.join("saved.man");
  fs::rename(&man, &saved).unwrap();
  assert_eq!(fs::metadata(last.join(CATALOG_WAL_FILE)).unwrap().len(), 0);
  assert!(!last.join("catalog.idx").exists());
  assert!(fs::read_dir(&last).unwrap().any(|entry| {
    let name = entry.unwrap().file_name();
    let name = name.to_string_lossy();
    name.starts_with("lsm_") && name.ends_with(".idx")
  }));
  fs::write(first.join("catalog.man.tmp"), b"leave untouched").unwrap();
  let snapshot = || {
    let mut file_map = BTreeMap::new();
    for (cfg, path) in &targets {
      file_map.insert(path.clone(), fs::read(path).unwrap());
      for entry in fs::read_dir(cfg.root.join(CATALOG_DIR)).unwrap() {
        let path = entry.unwrap().path();
        file_map.insert(path.clone(), fs::read(path).unwrap());
      }
    }
    file_map
  };
  let before = snapshot();
  let prepared = PreparedRawVolumes::prepare(targets.clone()).await;
  assert!(matches!(prepared, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(before == snapshot());
  let direct = DiskObjStore::open_raw(targets[1].0.clone(), &targets[1].1).await;
  assert!(matches!(direct, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(before == snapshot());
  drop(before);
  fs::rename(saved, man).unwrap();
  let restored = PreparedRawVolumes::prepare(targets.clone())
    .await
    .unwrap()
    .open()
    .await
    .unwrap();
  for (idx, store) in restored.iter().enumerate() {
    assert_eq!(store.vol_uuid(), ids[idx]);
    assert_eq!(store.get(&key).await.unwrap().data, [idx as u8]);
  }
}
