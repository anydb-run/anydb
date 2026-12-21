//! Asynchronous per-core local block object store on `hio::fs`.

use std::{
  cell::{Cell, RefCell},
  io::{Error as StdIoError, ErrorKind},
  path::PathBuf,
};

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode, RangeSpec};
use hio::fs::{
  File, create_dir_all, list_file_li, metadata, open_opt, read, remove_file, rename, sync_dir,
};
use ihash::{HashMap, HashMapExt, hash128};

use crate::format::{
  DEFAULT_BLOCK_BYTE, OBJ_HEADER_LEN, RawHeader, crc32, decode_fence, decode_header, encode_fence,
  encode_object,
};

const DATA_DIR: &str = "data";
const FENCE_DIR: &str = "fence";
const TMP_DIR: &str = "tmp";

/// Durability level applied before an atomic object rename.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
  /// Buffer writes in the OS page cache (matches Redis-style background durability).
  #[default]
  Buffered,
  /// Call `fdatasync` before renaming the object into place.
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

/// Per-core local block object store driven by the current `hio` runtime.
pub struct DiskObjStore {
  cfg: DiskCfg,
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

  fn next_tmp_path(&self) -> PathBuf {
    let seq = self.tmp_seq.get();
    self.tmp_seq.set(seq.wrapping_add(1));
    self.cfg.root.join(TMP_DIR).join(format!("w-{seq}.tmp"))
  }

  async fn write_atomic(&self, dst: &PathBuf, bytes: Vec<u8>) -> ObjResult<()> {
    let tmp = self.next_tmp_path();
    let file = open_opt()
      .write(true)
      .create(true)
      .truncate(true)
      .open(&tmp)
      .await
      .map_err(map_io)?;
    let (res, _) = file.write_all_at(bytes, 0).await;
    res.map_err(map_io)?;
    match self.cfg.sync_policy {
      SyncPolicy::Buffered => {}
      SyncPolicy::SyncData => file.sync_data().await.map_err(map_io)?,
      SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io)?,
    }
    file.close().await.map_err(map_io)?;
    rename(&tmp, dst).await.map_err(map_io)?;
    if self.cfg.sync_policy == SyncPolicy::SyncAll
      && let Some(parent) = dst.parent()
    {
      sync_dir(parent).await.map_err(map_io)?;
    }
    Ok(())
  }

  async fn load_fence(&self, scope: &str) -> ObjResult<Option<Epoch>> {
    if let Some(&epoch) = self.fence_cache.borrow().get(scope) {
      return Ok(Some(epoch));
    }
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

  async fn read_header_and_key(&self, path: &PathBuf) -> ObjResult<(File, RawHeader, ObjKey)> {
    let file = open_opt().read(true).open(path).await.map_err(map_io)?;
    let stat = file.stat().await.map_err(map_io)?;
    if stat.size < OBJ_HEADER_LEN as u64 {
      return Err(ObjErr::Corrupt {
        expected: OBJ_HEADER_LEN as u32,
        actual: stat.size as u32,
      });
    }
    let (res, hdr_buf) = file.read_exact_at(vec![0_u8; OBJ_HEADER_LEN], 0).await;
    res.map_err(map_io)?;
    let hdr = decode_header(&hdr_buf)?;
    let expected_total = hdr
      .payload_off()
      .checked_add(hdr.payload_len)
      .ok_or(ObjErr::Corrupt {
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
      .read_exact_at(vec![0_u8; hdr.key_len as usize], OBJ_HEADER_LEN as u64)
      .await;
    res.map_err(map_io)?;
    let key_str = str::from_utf8(&key_buf).map_err(|_| ObjErr::InvalidKey)?;
    let key = ObjKey::parse(key_str)?;
    Ok((file, hdr, key))
  }
}

impl ObjStore for DiskObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    let dst = self.data_path(key);
    let epoch = match &mode {
      PutMode::Overwrite => Epoch(0),
      PutMode::IfAbsent => {
        if metadata(&dst).await.is_ok() {
          return Err(ObjErr::AlreadyExists);
        }
        Epoch(0)
      }
      PutMode::Fence { scope, epoch } => {
        if let Some(fenced) = self.load_fence(scope).await?
          && *epoch < fenced
        {
          return Err(ObjErr::StaleEpoch {
            expected: fenced,
            actual: *epoch,
          });
        }
        *epoch
      }
    };
    let (raw, meta) = encode_object(key, data, epoch, self.cfg.block_byte);
    self.write_atomic(&dst, raw).await?;
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let path = self.data_path(key);
    let (file, hdr, stored_key) = self.read_header_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    let (res, data) = file
      .read_exact_at(vec![0_u8; hdr.payload_len as usize], hdr.payload_off())
      .await;
    res.map_err(map_io)?;
    let actual_crc = crc32(&data);
    if actual_crc != hdr.payload_crc {
      return Err(ObjErr::Corrupt {
        expected: hdr.payload_crc,
        actual: actual_crc,
      });
    }
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let path = self.data_path(key);
    let (file, hdr, stored_key) = self.read_header_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    let (start, end) = range.resolve(hdr.payload_len)?;
    let blk = u64::from(hdr.block_byte);
    let first_blk = start / blk;
    let last_blk = (end - 1) / blk;
    let blk_cnt = (last_blk - first_blk + 1) as usize;

    // Fetch only the checksum entries and data blocks touched by the range.
    let crc_off = hdr.crc_table_off() + first_blk * 4;
    let (res, crc_buf) = file.read_exact_at(vec![0_u8; blk_cnt * 4], crc_off).await;
    res.map_err(map_io)?;

    let mut out = Vec::with_capacity((end - start) as usize);
    let payload_base = hdr.payload_off();
    for (idx, b_idx) in (first_blk..=last_blk).enumerate() {
      let b_start = b_idx * blk;
      let b_end = (b_start + blk).min(hdr.payload_len);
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
    let (_file, hdr, stored_key) = self.read_header_and_key(&path).await?;
    if &stored_key != key {
      return Err(ObjErr::NotFound);
    }
    Ok(hdr.into_meta(stored_key))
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
      let Ok((_file, hdr, key)) = self.read_header_and_key(&path).await else {
        continue;
      };
      if key.as_str().starts_with(prefix) {
        out.push(hdr.into_meta(key));
      }
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    out.truncate(limit);
    Ok(out)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if let Some(cur) = self.load_fence(scope).await?
      && epoch <= cur
    {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      });
    }
    let path = self.fence_path(scope);
    let record = encode_fence(epoch);
    self.write_atomic(&path, record.to_vec()).await?;
    self.fence_cache.borrow_mut().insert(scope.to_owned(), epoch);
    Ok(epoch)
  }
}
