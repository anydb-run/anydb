//! Asynchronous per-core local block object store backed by `hio::fs` and an ordered catalog.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  fs::{File as StdFile, OpenOptions, TryLockError, hard_link},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
};

use anydb_obj_api::{
  Checksum, ChecksumAlg, Epoch, ListPage, ListPageReq, ObjErr, ObjKey, ObjListPaginated, ObjMeta,
  ObjResult, ObjStore, PutMode, RangeSpec,
};
use hio::{
  fs::{File, create_dir_all, open_opt, read, remove_file, rename, sync_dir},
  yield_now,
};
use ihash::{HashMap, HashMapExt, hash64, hash128};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
    CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogIndex, CatalogScanStats,
    CheckpointMeta, CommitOp, CommitRecord, DeltaOp, STANDALONE_VOL_ID, append_wal_record,
    list_page_with_cursor, read_wal_tail, truncate_wal,
  },
  format::{
    DEFAULT_BLOCK_BYTE, OBJ_FOOTER_LEN, RawFooter, decode_fence, decode_footer, encode_fence,
    encode_object,
  },
};

const DATA_DIR: &str = "data";
const FENCE_DIR: &str = "fence";
const TMP_DIR: &str = "tmp";
const DEFAULT_CHECKPOINT_THRESHOLD: usize = 4096;

thread_local! {
  static NEXT_INSTANCE: Cell<u64> = const { Cell::new(1) };
}

fn next_instance_tag() -> u64 {
  let seq = NEXT_INSTANCE.with(|c| {
    let cur = c.get();
    c.set(cur.wrapping_add(1));
    cur
  });
  let tid = format!("{:?}", thread::current().id());
  let th = hash64(tid.as_bytes());
  th.rotate_left(17) ^ seq
}

/// Durability level applied before an atomic object rename or hard link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
  /// Buffer writes in the OS page cache.
  #[default]
  Buffered,
  /// Call `fdatasync` before publishing the object into place.
  SyncData,
  /// Call full `fsync` and `sync_dir` before returning.
  SyncAll,
}

/// Configuration for [`DiskObjStore`].
#[derive(Debug, Clone)]
pub struct DiskCfg {
  /// Root directory holding `data/`, `fence/`, `tmp/`, and `catalog/`.
  pub root: PathBuf,
  /// Checksum block size in bytes (defaults to 64 KiB).
  pub block_byte: u32,
  /// Durability mode for object writes.
  pub sync_policy: SyncPolicy,
  /// Checksum algorithm stored alongside newly written objects.
  pub checksum_alg: ChecksumAlg,
}

impl DiskCfg {
  /// Creates a configuration with default 64 KiB CRC32C blocks and buffered sync.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      block_byte: DEFAULT_BLOCK_BYTE,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::default(),
    }
  }
}

/// Non-blocking exclusive advisory file lock guard releasing on drop.
struct ScopeLockGuard(StdFile);

impl Drop for ScopeLockGuard {
  fn drop(&mut self) {
    let _ = self.0.unlock();
  }
}

async fn acquire_lock_file(path: &Path) -> ObjResult<ScopeLockGuard> {
  loop {
    let file = OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(false)
      .open(path)
      .map_err(map_io)?;
    match file.try_lock() {
      Ok(()) => return Ok(ScopeLockGuard(file)),
      Err(TryLockError::WouldBlock) => yield_now().await,
      Err(TryLockError::Error(err)) => return Err(map_io(err)),
    }
  }
}

#[derive(Default)]
struct CatalogState {
  index: Option<Rc<CatalogIndex>>,
  overlay: BTreeMap<String, DeltaOp>,
  next_lsn: u64,
  max_version: u64,
  synced_idx_gen: u64,
  synced_wal_len: u64,
}

/// Per-core local block object store driven by the current `hio` runtime.
pub struct DiskObjStore {
  cfg: DiskCfg,
  instance_id: u64,
  fence_cache: RefCell<HashMap<String, Epoch>>,
  catalog: RefCell<CatalogState>,
  tmp_seq: Cell<u64>,
}

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

fn hex_name(raw: &str, ext: &str) -> String {
  format!("{:032x}.{ext}", hash128(raw.as_bytes()))
}

impl DiskObjStore {
  /// Opens or initializes the store directory tree and replays the unified catalog WAL.
  pub async fn open(mut cfg: DiskCfg) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    for sub in [DATA_DIR, FENCE_DIR, TMP_DIR, CATALOG_DIR] {
      create_dir_all(cfg.root.join(sub)).await.map_err(map_io)?;
    }
    let tmp_idx = cfg.root.join(CATALOG_DIR).join(CATALOG_IDX_TMP_FILE);
    if tmp_idx.exists() {
      let _ = remove_file(&tmp_idx).await;
    }
    let store = Self {
      cfg,
      instance_id: next_instance_tag(),
      fence_cache: RefCell::new(HashMap::new()),
      catalog: RefCell::new(CatalogState::default()),
      tmp_seq: Cell::new(1),
    };
    let _guard = acquire_lock_file(&store.catalog_lock_path()).await?;
    store.reload_catalog_full(true).await?;
    Ok(store)
  }

  fn data_path(&self, key: &ObjKey) -> PathBuf {
    self
      .cfg
      .root
      .join(DATA_DIR)
      .join(hex_name(key.as_str(), "aobj"))
  }

  fn fence_path(&self, scope: &str) -> PathBuf {
    self.cfg.root.join(FENCE_DIR).join(hex_name(scope, "afen"))
  }

  fn catalog_dir(&self) -> PathBuf {
    self.cfg.root.join(CATALOG_DIR)
  }

  fn catalog_idx_path(&self) -> PathBuf {
    self.catalog_dir().join(CATALOG_IDX_FILE)
  }

  fn catalog_wal_path(&self) -> PathBuf {
    self.catalog_dir().join(CATALOG_WAL_FILE)
  }

  fn catalog_lock_path(&self) -> PathBuf {
    self.catalog_dir().join(CATALOG_LOCK_FILE)
  }

  fn next_tmp_path(&self) -> PathBuf {
    let seq = self.tmp_seq.get();
    self.tmp_seq.set(seq.wrapping_add(1));
    self.cfg.root.join(TMP_DIR).join(format!(
      "w-{}-{:016x}-{seq}.tmp",
      process::id(),
      self.instance_id
    ))
  }

  fn apply_record(&self, state: &mut CatalogState, rec: CommitRecord) -> ObjResult<()> {
    if rec.lsn >= state.next_lsn {
      state.next_lsn = rec.lsn.saturating_add(1);
    }
    match rec.op {
      CommitOp::Publish {
        key,
        vol_id,
        offset,
        size_byte,
        obj_gen,
        etag,
        checksum_alg,
        checksum_val,
        epoch,
      } => {
        let alg = ChecksumAlg::from_tag(checksum_alg)?;
        if obj_gen > state.max_version {
          state.max_version = obj_gen;
        }
        state.overlay.insert(
          key,
          DeltaOp::Put(CatalogEntry {
            vol_id,
            offset,
            size_byte,
            obj_gen,
            etag,
            checksum: Checksum::new(alg, checksum_val),
            epoch: Epoch(epoch),
            lsn: rec.lsn,
          }),
        );
      }
      CommitOp::Tombstone { key, epoch } => {
        state.overlay.insert(
          key,
          DeltaOp::Tombstone {
            lsn: rec.lsn,
            epoch: Epoch(epoch),
          },
        );
      }
      CommitOp::EpochFence { scope, epoch } => {
        let mut cache = self.fence_cache.borrow_mut();
        let incoming = Epoch(epoch);
        if cache.get(&scope).is_none_or(|&cur| incoming > cur) {
          cache.insert(scope, incoming);
        }
      }
    }
    Ok(())
  }

  async fn reload_catalog_full(&self, repair_torn_tail: bool) -> ObjResult<()> {
    let idx_path = self.catalog_idx_path();
    let (index, meta) = if idx_path.exists() {
      let idx = CatalogIndex::open(idx_path).await?;
      let m = idx.meta();
      (Some(Rc::new(idx)), m)
    } else {
      (None, CheckpointMeta::default())
    };
    let (records, wal_len) =
      read_wal_tail(&self.catalog_wal_path(), 0, repair_torn_tail).await?;

    let mut state = CatalogState {
      index,
      overlay: BTreeMap::new(),
      next_lsn: meta.checkpoint_lsn.saturating_add(1),
      max_version: meta.max_version,
      synced_idx_gen: meta.idx_gen,
      synced_wal_len: wal_len,
    };
    for rec in records {
      if rec.lsn <= meta.checkpoint_lsn {
        if rec.lsn >= state.next_lsn {
          state.next_lsn = rec.lsn.saturating_add(1);
        }
        continue;
      }
      self.apply_record(&mut state, rec)?;
    }
    *self.catalog.borrow_mut() = state;
    Ok(())
  }

  async fn refresh_catalog(&self) -> ObjResult<()> {
    let idx_path = self.catalog_idx_path();
    let (cur_gen, cur_wal_len) = {
      let st = self.catalog.borrow();
      (st.synced_idx_gen, st.synced_wal_len)
    };
    let disk_gen = CatalogIndex::peek_footer(&idx_path)
      .await?
      .map_or(0, |m| m.idx_gen);
    if disk_gen != cur_gen {
      return self.reload_catalog_full(false).await;
    }
    let wal_path = self.catalog_wal_path();
    let (records, new_len) = read_wal_tail(&wal_path, cur_wal_len, false).await?;
    if new_len < cur_wal_len {
      return self.reload_catalog_full(false).await;
    }
    if !records.is_empty() || new_len != cur_wal_len {
      let mut st = self.catalog.borrow_mut();
      st.synced_wal_len = new_len;
      for rec in records {
        self.apply_record(&mut st, rec)?;
      }
    }
    Ok(())
  }

  async fn catalog_get_raw(&self, key: &str) -> ObjResult<Option<CatalogEntry>> {
    let (idx_opt, overlay_op) = {
      let st = self.catalog.borrow();
      (st.index.clone(), st.overlay.get(key).copied())
    };
    match overlay_op {
      Some(DeltaOp::Put(entry)) => return Ok(Some(entry)),
      Some(DeltaOp::Tombstone { .. }) => return Ok(None),
      None => {}
    }
    let Some(idx) = idx_opt else {
      return Ok(None);
    };
    let mut stats = CatalogScanStats::default();
    idx.get(key.as_bytes(), &mut stats).await
  }

  async fn append_commit(&self, rec: CommitRecord) -> ObjResult<()> {
    let cur_len = self.catalog.borrow().synced_wal_len;
    let new_len =
      append_wal_record(&self.catalog_wal_path(), cur_len, &rec, self.cfg.sync_policy).await?;
    let mut st = self.catalog.borrow_mut();
    st.synced_wal_len = new_len;
    self.apply_record(&mut st, rec)?;
    Ok(())
  }

  async fn checkpoint_locked(&self) -> ObjResult<CatalogCheckpointStats> {
    let (idx_opt, overlay, checkpoint_lsn, max_version, next_gen) = {
      let st = self.catalog.borrow();
      (
        st.index.clone(),
        st.overlay.clone(),
        st.next_lsn.saturating_sub(1),
        st.max_version,
        st.synced_idx_gen.saturating_add(1),
      )
    };
    let mut cursor = CatalogCursor::new(idx_opt, overlay);
    cursor.seek_prefix("").await?;
    let mut live_li = Vec::new();
    while let Some((key, entry)) = cursor.next_entry().await? {
      live_li.push((key.as_str().to_owned(), entry));
    }
    let meta = CheckpointMeta {
      checkpoint_lsn,
      max_version,
      idx_gen: next_gen,
    };
    let new_idx =
      CatalogIndex::write_sorted_checkpoint(&self.catalog_dir(), live_li, meta, self.cfg.sync_policy)
        .await?;
    let stats = new_idx.checkpoint_stats();
    truncate_wal(&self.catalog_wal_path(), 0, self.cfg.sync_policy)?;
    let mut st = self.catalog.borrow_mut();
    st.index = Some(Rc::new(new_idx));
    st.overlay.clear();
    st.synced_idx_gen = next_gen;
    st.synced_wal_len = 0;
    Ok(stats)
  }

  /// Writes a durable catalog checkpoint under the advisory catalog lock.
  pub async fn checkpoint_catalog(&self) -> ObjResult<CatalogCheckpointStats> {
    let _guard = acquire_lock_file(&self.catalog_lock_path()).await?;
    self.refresh_catalog().await?;
    self.checkpoint_locked().await
  }

  /// Looks up a single object's catalog entry without touching its payload file.
  pub async fn catalog_entry(&self, key: &ObjKey) -> ObjResult<Option<CatalogEntry>> {
    self.refresh_catalog().await?;
    self.catalog_get_raw(key.as_str()).await
  }

  /// Returns a bidirectional cursor reflecting the latest committed catalog state.
  pub async fn catalog_cursor(&self) -> ObjResult<CatalogCursor> {
    self.refresh_catalog().await?;
    let st = self.catalog.borrow();
    Ok(CatalogCursor::new(st.index.clone(), st.overlay.clone()))
  }

  /// Executes a paginated lexicographical listing returning traversal metrics.
  pub async fn list_page_with_stats(
    &self,
    req: &ListPageReq,
  ) -> ObjResult<(ListPage, CatalogScanStats)> {
    let cursor = self.catalog_cursor().await?;
    list_page_with_cursor(cursor, req).await
  }

  /// Writes `bytes` to an exclusively created temp file (`O_CREAT | O_EXCL`).
  async fn write_temp_exclusive(&self, bytes: Vec<u8>) -> ObjResult<PathBuf> {
    let tmp = self.next_tmp_path();
    let file = open_opt()
      .write(true)
      .create_new(true)
      .open(&tmp)
      .await
      .map_err(map_io)?;
    let write_res = async {
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(map_io)?;
      match self.cfg.sync_policy {
        SyncPolicy::Buffered => {}
        SyncPolicy::SyncData => file.sync_data().await.map_err(map_io)?,
        SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io)?,
      }
      file.close().await.map_err(map_io)?;
      Ok(())
    }
    .await;
    if let Err(err) = write_res {
      let _ = remove_file(&tmp).await;
      return Err(err);
    }
    Ok(tmp)
  }

  async fn write_atomic_replace(&self, dst: &Path, bytes: Vec<u8>) -> ObjResult<()> {
    let tmp = self.write_temp_exclusive(bytes).await?;
    if let Err(err) = rename(&tmp, dst).await {
      let _ = remove_file(&tmp).await;
      return Err(map_io(err));
    }
    if self.cfg.sync_policy == SyncPolicy::SyncAll
      && let Some(parent) = dst.parent()
    {
      sync_dir(parent).await.map_err(map_io)?;
    }
    Ok(())
  }

  /// Atomically publishes `bytes` to `dst` only if `dst` does not exist yet.
  async fn write_if_absent(&self, dst: &Path, bytes: Vec<u8>) -> ObjResult<()> {
    let tmp = self.write_temp_exclusive(bytes).await?;
    let link_res = hard_link(&tmp, dst);
    let _ = remove_file(&tmp).await;
    if let Err(io) = link_res {
      if io.kind() == ErrorKind::AlreadyExists {
        return Err(ObjErr::AlreadyExists);
      }
      return Err(ObjErr::Io(Box::new(io)));
    }
    if self.cfg.sync_policy == SyncPolicy::SyncAll
      && let Some(parent) = dst.parent()
    {
      sync_dir(parent).await.map_err(map_io)?;
    }
    Ok(())
  }

  async fn load_fence_from_disk(&self, scope: &str) -> ObjResult<Option<Epoch>> {
    let path = self.fence_path(scope);
    match read(&path).await {
      Ok(raw) => {
        let epoch = decode_fence(&raw)?;
        self.fence_cache.borrow_mut().insert(scope.to_owned(), epoch);
        Ok(Some(epoch))
      }
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          Ok(self.fence_cache.borrow().get(scope).copied())
        } else {
          Err(ObjErr::Io(Box::new(io)))
        }
      }
    }
  }

  async fn read_footer_and_key(&self, path: &Path) -> ObjResult<(File, RawFooter, ObjKey)> {
    let file = open_opt().read(true).open(path).await.map_err(map_io)?;
    let stat = file.stat().await.map_err(map_io)?;
    if stat.size < OBJ_FOOTER_LEN as u64 {
      return Err(ObjErr::Corrupt {
        expected: OBJ_FOOTER_LEN as u32,
        actual: stat.size as u32,
      });
    }
    let footer_off = stat.size - OBJ_FOOTER_LEN as u64;
    let (res, ftr_buf) = file
      .read_exact_at(vec![0_u8; OBJ_FOOTER_LEN], footer_off)
      .await;
    res.map_err(map_io)?;
    let ftr = decode_footer(&ftr_buf)?;
    let expected_total = ftr.expected_file_len().ok_or(ObjErr::Corrupt {
      expected: 0,
      actual: 0,
    })?;
    if stat.size != expected_total {
      return Err(ObjErr::Corrupt {
        expected: expected_total as u32,
        actual: stat.size as u32,
      });
    }
    let (res, key_buf) = file
      .read_exact_at(vec![0_u8; ftr.key_len as usize], ftr.key_off())
      .await;
    res.map_err(map_io)?;
    let key_str = str::from_utf8(&key_buf).map_err(|_| ObjErr::InvalidKey)?;
    let key = ObjKey::parse(key_str)?;
    Ok((file, ftr, key))
  }
  /// Verifies `expected` against `data` before writing or publishing to the catalog.
  pub async fn put_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
    expected: Checksum,
  ) -> ObjResult<ObjMeta> {
    expected.verify(data)?;
    self.put_inner(key, data, mode, expected.alg, Some(expected)).await
  }

  async fn put_inner(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
    alg: ChecksumAlg,
    expected: Option<Checksum>,
  ) -> ObjResult<ObjMeta> {
    let dst = self.data_path(key);
    let _guard = acquire_lock_file(&self.catalog_lock_path()).await?;
    self.refresh_catalog().await?;

    let (epoch, fence_scope, fence_epoch, is_if_absent) = match mode {
      PutMode::Overwrite => (Epoch(0), None, 0_u64, false),
      PutMode::IfAbsent => (Epoch(0), None, 0_u64, true),
      PutMode::Fence { scope, epoch } => {
        if let Some(fenced) = self.load_fence_from_disk(&scope).await?
          && epoch < fenced
        {
          return Err(ObjErr::StaleEpoch {
            expected: fenced,
            actual: epoch,
          });
        }
        (epoch, Some(scope.into_string()), epoch.0, false)
      }
    };

    if is_if_absent {
      if self.catalog_get_raw(key.as_str()).await?.is_some() {
        return Err(ObjErr::AlreadyExists);
      }
      // Remove any uncommitted crash orphan before atomic exclusive link.
      let _ = remove_file(&dst).await;
    }

    let (version, lsn) = {
      let st = self.catalog.borrow();
      let next_ver = st
        .max_version
        .checked_add(1)
        .ok_or_else(|| ObjErr::Backend("object version counter exhausted".into()))?;
      (next_ver, st.next_lsn)
    };
    let (raw, meta) = encode_object(key, data, epoch, version, self.cfg.block_byte, alg);
    if let Some(want) = expected {
      want.verify_match(meta.checksum)?;
    }
    if is_if_absent {
      self.write_if_absent(&dst, raw).await?;
    } else {
      self.write_atomic_replace(&dst, raw).await?;
    }

    let rec = CommitRecord {
      lsn,
      fence_scope,
      fence_epoch,
      op: CommitOp::Publish {
        key: key.as_str().to_owned(),
        vol_id: STANDALONE_VOL_ID,
        offset: 0,
        size_byte: meta.size_byte,
        obj_gen: meta.version,
        etag: meta.etag,
        checksum_alg: meta.checksum.alg.tag(),
        checksum_val: meta.checksum.value,
        epoch: meta.epoch.0,
      },
    };
    self.append_commit(rec).await?;

    if self.catalog.borrow().overlay.len() >= DEFAULT_CHECKPOINT_THRESHOLD {
      let _ = self.checkpoint_locked().await?;
    }
    Ok(meta)
  }
}

impl ObjStore for DiskObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    self.put_inner(key, data, mode, self.cfg.checksum_alg, None).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    self.refresh_catalog().await?;
    let entry = self
      .catalog_get_raw(key.as_str())
      .await?
      .ok_or(ObjErr::NotFound)?;
    let path = self.data_path(key);
    let (file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    entry.checksum.verify_match(ftr.payload_checksum)?;
    let (res, data) = file
      .read_exact_at(vec![0_u8; ftr.payload_len as usize], ftr.payload_off())
      .await;
    res.map_err(map_io)?;
    ftr.payload_checksum.verify(&data)?;
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.refresh_catalog().await?;
    let entry = self
      .catalog_get_raw(key.as_str())
      .await?
      .ok_or(ObjErr::NotFound)?;
    let path = self.data_path(key);
    let (file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    entry.checksum.verify_match(ftr.payload_checksum)?;
    let (start, end) = range.resolve(ftr.payload_len)?;
    let blk = u64::from(ftr.block_byte);
    let first_blk = start / blk;
    let last_blk = (end - 1) / blk;
    let blk_cnt = (last_blk - first_blk + 1) as usize;

    let crc_off = ftr.crc_table_off() + first_blk * 4;
    let (res, crc_buf) = file.read_exact_at(vec![0_u8; blk_cnt * 4], crc_off).await;
    res.map_err(map_io)?;

    let mut out = Vec::with_capacity((end - start) as usize);
    let payload_base = ftr.payload_off();
    for (idx, b_idx) in (first_blk..=last_blk).enumerate() {
      let b_start = b_idx * blk;
      let b_end = (b_start + blk).min(ftr.payload_len);
      let b_len = (b_end - b_start) as usize;
      let (res, blk_buf) = file
        .read_exact_at(vec![0_u8; b_len], payload_base + b_start)
        .await;
      res.map_err(map_io)?;
      let off = idx * 4;
      let expected_crc =
        u32::from_le_bytes([crc_buf[off], crc_buf[off + 1], crc_buf[off + 2], crc_buf[off + 3]]);
      Checksum::new(ftr.payload_checksum.alg, expected_crc).verify(&blk_buf)?;
      let slice_start = (start.max(b_start) - b_start) as usize;
      let slice_end = (end.min(b_end) - b_start) as usize;
      out.extend_from_slice(&blk_buf[slice_start..slice_end]);
    }
    Ok(out)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.refresh_catalog().await?;
    let entry = self
      .catalog_get_raw(key.as_str())
      .await?
      .ok_or(ObjErr::NotFound)?;
    let path = self.data_path(key);
    let (_file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    entry.checksum.verify_match(ftr.payload_checksum)?;
    Ok(ftr.into_meta(stored_key))
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let _guard = acquire_lock_file(&self.catalog_lock_path()).await?;
    self.refresh_catalog().await?;
    let Some(existing) = self.catalog_get_raw(key.as_str()).await? else {
      return Ok(false);
    };
    let lsn = self.catalog.borrow().next_lsn;
    // Commit tombstone to WAL before removing the backing object file.
    let rec = CommitRecord {
      lsn,
      fence_scope: None,
      fence_epoch: 0,
      op: CommitOp::Tombstone {
        key: key.as_str().to_owned(),
        epoch: existing.epoch.0,
      },
    };
    self.append_commit(rec).await?;

    let path = self.data_path(key);
    match remove_file(&path).await {
      Ok(()) => {}
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() != ErrorKind::NotFound {
          return Err(ObjErr::Io(Box::new(io)));
        }
      }
    }
    Ok(true)
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    let page = self
      .list_page(&ListPageReq {
        prefix: prefix.into(),
        start_after: None,
        limit,
      })
      .await?;
    Ok(page.item_li)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let _guard = acquire_lock_file(&self.catalog_lock_path()).await?;
    self.refresh_catalog().await?;
    if let Some(cur) = self.load_fence_from_disk(scope).await?
      && epoch <= cur
    {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      });
    }
    let path = self.fence_path(scope);
    let record = encode_fence(epoch);
    self.write_atomic_replace(&path, record.to_vec()).await?;
    let lsn = self.catalog.borrow().next_lsn;
    let rec = CommitRecord {
      lsn,
      fence_scope: Some(scope.to_owned()),
      fence_epoch: epoch.0,
      op: CommitOp::EpochFence {
        scope: scope.to_owned(),
        epoch: epoch.0,
      },
    };
    self.append_commit(rec).await?;
    self.fence_cache.borrow_mut().insert(scope.to_owned(), epoch);
    Ok(epoch)
  }
}

impl ObjListPaginated for DiskObjStore {
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (page, _) = self.list_page_with_stats(req).await?;
    Ok(page)
  }
}
