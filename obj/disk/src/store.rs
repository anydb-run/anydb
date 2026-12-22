//! Asynchronous per-core local block object store on `hio::fs`.

use std::{
  cell::{Cell, RefCell},
  fs::{File as StdFile, OpenOptions, TryLockError, hard_link},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  process, thread,
};

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode, RangeSpec};
use hio::{
  fs::{File, create_dir_all, list_file_li, open_opt, read, remove_file, rename, sync_dir},
  yield_now,
};
use ihash::{HashMap, HashMapExt, hash64, hash128};

use crate::format::{
  DEFAULT_BLOCK_BYTE, OBJ_FOOTER_LEN, RawFooter, crc32, decode_fence, decode_footer,
  decode_version, encode_fence, encode_object, encode_version,
};

const DATA_DIR: &str = "data";
const FENCE_DIR: &str = "fence";
const TMP_DIR: &str = "tmp";
const VERSION_FILE: &str = "_version.aver";
const VERSION_LOCK: &str = "_version.lock";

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
  /// Root directory holding `data/`, `fence/` and `tmp/`.
  pub root: PathBuf,
  /// Checksum block size in bytes (defaults to 64 KiB).
  pub block_byte: u32,
  /// Durability mode for object writes.
  pub sync_policy: SyncPolicy,
}

impl DiskCfg {
  /// Creates a configuration with default 64 KiB checksum blocks and buffered sync.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      block_byte: DEFAULT_BLOCK_BYTE,
      sync_policy: SyncPolicy::Buffered,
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

/// Per-core local block object store driven by the current `hio` runtime.
pub struct DiskObjStore {
  cfg: DiskCfg,
  instance_id: u64,
  fence_cache: RefCell<HashMap<String, Epoch>>,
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
  /// Opens or initializes the store directory tree under `cfg.root`.
  pub async fn open(mut cfg: DiskCfg) -> ObjResult<Self> {
    if cfg.block_byte == 0 {
      cfg.block_byte = DEFAULT_BLOCK_BYTE;
    }
    for sub in [DATA_DIR, FENCE_DIR, TMP_DIR] {
      create_dir_all(cfg.root.join(sub)).await.map_err(map_io)?;
    }
    Ok(Self {
      cfg,
      instance_id: next_instance_tag(),
      fence_cache: RefCell::new(HashMap::new()),
      tmp_seq: Cell::new(1),
    })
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

  fn fence_lock_path(&self, scope: &str) -> PathBuf {
    self.cfg.root.join(FENCE_DIR).join(hex_name(scope, "lock"))
  }

  fn version_path(&self) -> PathBuf {
    self.cfg.root.join(FENCE_DIR).join(VERSION_FILE)
  }

  fn version_lock_path(&self) -> PathBuf {
    self.cfg.root.join(FENCE_DIR).join(VERSION_LOCK)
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
          Ok(None)
        } else {
          Err(ObjErr::Io(Box::new(io)))
        }
      }
    }
  }

  /// Allocates and persists a strictly monotonic object version independent of epoch.
  async fn next_version(&self) -> ObjResult<u64> {
    let _guard = acquire_lock_file(&self.version_lock_path()).await?;
    let path = self.version_path();
    let cur = match read(&path).await {
      Ok(raw) => decode_version(&raw)?,
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          0
        } else {
          return Err(ObjErr::Io(Box::new(io)));
        }
      }
    };
    let next = cur
      .checked_add(1)
      .ok_or_else(|| ObjErr::Backend("object version counter exhausted".into()))?;
    let record = encode_version(next);
    self.write_atomic_replace(&path, record.to_vec()).await?;
    Ok(next)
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
}

impl ObjStore for DiskObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    let dst = self.data_path(key);
    match mode {
      PutMode::Overwrite => {
        let version = self.next_version().await?;
        let (raw, meta) = encode_object(key, data, Epoch(0), version, self.cfg.block_byte);
        self.write_atomic_replace(&dst, raw).await?;
        Ok(meta)
      }
      PutMode::IfAbsent => {
        let version = self.next_version().await?;
        let (raw, meta) = encode_object(key, data, Epoch(0), version, self.cfg.block_byte);
        self.write_if_absent(&dst, raw).await?;
        Ok(meta)
      }
      PutMode::Fence { scope, epoch } => {
        let _guard = acquire_lock_file(&self.fence_lock_path(&scope)).await?;
        if let Some(fenced) = self.load_fence_from_disk(&scope).await?
          && epoch < fenced
        {
          return Err(ObjErr::StaleEpoch {
            expected: fenced,
            actual: epoch,
          });
        }
        let version = self.next_version().await?;
        let (raw, meta) = encode_object(key, data, epoch, version, self.cfg.block_byte);
        self.write_atomic_replace(&dst, raw).await?;
        Ok(meta)
      }
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let path = self.data_path(key);
    let (file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    let (res, data) = file
      .read_exact_at(vec![0_u8; ftr.payload_len as usize], ftr.payload_off())
      .await;
    res.map_err(map_io)?;
    let actual_crc = crc32(&data);
    if actual_crc != ftr.payload_crc {
      return Err(ObjErr::Corrupt {
        expected: ftr.payload_crc,
        actual: actual_crc,
      });
    }
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let path = self.data_path(key);
    let (file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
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
      let actual_crc = crc32(&blk_buf);
      if actual_crc != expected_crc {
        return Err(ObjErr::Corrupt {
          expected: expected_crc,
          actual: actual_crc,
        });
      }
      let slice_start = (start.max(b_start) - b_start) as usize;
      let slice_end = (end.min(b_end) - b_start) as usize;
      out.extend_from_slice(&blk_buf[slice_start..slice_end]);
    }
    Ok(out)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let path = self.data_path(key);
    let (_file, ftr, stored_key) = self.read_footer_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    Ok(ftr.into_meta(stored_key))
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let path = self.data_path(key);
    match remove_file(&path).await {
      Ok(()) => Ok(true),
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == ErrorKind::NotFound {
          Ok(false)
        } else {
          Err(ObjErr::Io(Box::new(io)))
        }
      }
    }
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let data_dir = self.cfg.root.join(DATA_DIR);
    let name_li = list_file_li(&data_dir).await.map_err(map_io)?;
    let mut out = Vec::new();
    for name in name_li {
      let path = data_dir.join(name);
      let Ok((_file, ftr, key)) = self.read_footer_and_key(&path).await else {
        continue;
      };
      if key.as_str().starts_with(prefix) {
        out.push(ftr.into_meta(key));
      }
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    out.truncate(limit);
    Ok(out)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let _guard = acquire_lock_file(&self.fence_lock_path(scope)).await?;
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
    self.fence_cache.borrow_mut().insert(scope.to_owned(), epoch);
    Ok(epoch)
  }
}
