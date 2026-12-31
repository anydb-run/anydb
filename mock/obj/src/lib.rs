//! Deterministic in-memory [`ObjStore`] implementation for single-core tests.

#![forbid(unsafe_code)]

pub mod conformance;
pub mod vol;
pub mod vol_conformance;

use std::{cell::RefCell, collections::BTreeMap, future::Future, rc::Rc};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, DeleteCond, DeleteMatch, ListCursor, ListPage,
  ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PageBudget, PutCond, PutMatch, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use ihash::{HashMap, HashMapExt, hash64};
pub use vol::MemVolStore;

struct StoredObj {
  meta: ObjMeta,
  data: Rc<[u8]>,
}

struct MemState {
  obj_map: BTreeMap<String, StoredObj>,
  fence_map: HashMap<String, Epoch>,
  next_ver: u64,
  checksum_alg: ChecksumAlg,
  storage_stats: ObjStorageStats,
}

#[inline]
fn apply_signed_u64(base: u64, delta: i64) -> u64 {
  if delta >= 0 {
    base.saturating_add(delta as u64)
  } else {
    base.saturating_sub(delta.unsigned_abs())
  }
}

impl MemState {
  fn check_cond(&self, key: &ObjKey, cond: &PutCond) -> ObjResult<Epoch> {
    if let Some(fence) = &cond.fence
      && let Some(&fenced) = self.fence_map.get(fence.scope.as_ref())
      && fence.epoch < fenced
    {
      return Err(ObjErr::StaleEpoch {
        expected: fenced,
        actual: fence.epoch,
      });
    }
    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent => {
        if self.obj_map.contains_key(key.as_str()) {
          return Err(ObjErr::AlreadyExists);
        }
      }
      PutMatch::IfVersion(expected) => {
        let actual = self.obj_map.get(key.as_str()).map_or(0, |o| o.meta.version);
        if actual != expected {
          return Err(ObjErr::VersionConflict { expected, actual });
        }
      }
    }
    Ok(cond.fence.as_ref().map_or(Epoch(0), |f| f.epoch))
  }

  fn commit(
    &mut self,
    key: &ObjKey,
    data: Vec<u8>,
    checksum: Checksum,
    epoch: Epoch,
    cond: &PutCond,
  ) -> ObjMeta {
    let version = self.next_ver;
    self.next_ver = self.next_ver.wrapping_add(1);
    let meta = ObjMeta {
      key: key.clone(),
      size_byte: data.len() as u64,
      etag: hash64(&data) ^ version,
      checksum,
      epoch,
      version,
      codec: cond.codec,
      high_entropy_hint: cond.high_entropy_hint,
      stream_class: cond.stream_class,
    };
    self.obj_map.insert(
      key.as_str().to_owned(),
      StoredObj {
        meta: meta.clone(),
        data: Rc::from(data),
      },
    );
    meta
  }
}

/// Shareable single-core in-memory object store.
#[derive(Clone)]
pub struct MemObjStore {
  state: Rc<RefCell<MemState>>,
}

impl Default for MemObjStore {
  fn default() -> Self {
    Self::new()
  }
}

impl MemObjStore {
  /// Creates an empty in-memory object store using CRC32C by default.
  pub fn new() -> Self {
    Self::with_checksum_alg(ChecksumAlg::default())
  }

  /// Creates an empty in-memory object store configured with `checksum_alg`.
  pub fn with_checksum_alg(checksum_alg: ChecksumAlg) -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState {
        obj_map: BTreeMap::new(),
        fence_map: HashMap::new(),
        next_ver: 1,
        checksum_alg,
        storage_stats: ObjStorageStats::default(),
      })),
    }
  }

  /// Verifies `expected` against `data` before checking preconditions and publishing.
  pub async fn put_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    expected: Checksum,
  ) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    expected.verify(data)?;
    let mut state = self.state.borrow_mut();
    let epoch = state.check_cond(key, &cond)?;
    Ok(state.commit(key, data.to_vec(), expected, epoch, &cond))
  }
}

impl ObjStore for MemObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let mut state = self.state.borrow_mut();
    let epoch = state.check_cond(key, &cond)?;
    let checksum = Checksum::compute(state.checksum_alg, data);
    Ok(state.commit(key, data.to_vec(), checksum, epoch, &cond))
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let state = self.state.borrow();
    let entry = state.obj_map.get(key.as_str()).ok_or(ObjErr::NotFound)?;
    entry.meta.checksum.verify(&entry.data)?;
    Ok(ObjData {
      meta: entry.meta.clone(),
      data: entry.data.to_vec(),
    })
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let state = self.state.borrow();
    let entry = state.obj_map.get(key.as_str()).ok_or(ObjErr::NotFound)?;
    let (start, end) = range.resolve(entry.data.len() as u64)?;
    Ok(entry.data[start as usize..end as usize].to_vec())
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let state = self.state.borrow();
    let entry = state.obj_map.get(key.as_str()).ok_or(ObjErr::NotFound)?;
    Ok(entry.meta.clone())
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let mut state = self.state.borrow_mut();
    if let Some(fence) = &cond.fence {
      let cur = state
        .fence_map
        .get(&*fence.scope)
        .map_or(Epoch(0), |&epoch| epoch);
      if fence.epoch < cur {
        return Err(ObjErr::StaleEpoch {
          expected: cur,
          actual: fence.epoch,
        });
      }
    }
    let Some(entry) = state.obj_map.get(key.as_str()) else {
      return Ok(false);
    };
    if let DeleteMatch::IfVersion(expected_version) = cond.match_cond
      && entry.meta.version != expected_version
    {
      return Ok(false);
    }
    state.obj_map.remove(key.as_str());
    Ok(true)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let mut state = self.state.borrow_mut();
    let cur = state.fence_map.get(scope).copied().unwrap_or(Epoch(0));
    if epoch <= cur {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      });
    }
    state.fence_map.insert(scope.to_owned(), epoch);
    Ok(epoch)
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    let limit = req.limit()?;
    let mut out = ReadPage::default();
    if limit == 0 {
      return Ok(out);
    }
    let state = self.state.borrow();
    let mut budget = PageBudget::default();
    let mut append = |v: &StoredObj| -> ObjResult<bool> {
      if out.item_li.len() == limit || !budget.reserve(&v.meta.key, v.meta.size_byte)? {
        out.next_cursor = out
          .item_li
          .last()
          .map(|o| ListCursor::new(o.meta.key.as_str()));
        return Ok(false);
      }
      out.item_li.push(ObjData {
        meta: v.meta.clone(),
        data: v.data.to_vec(),
      });
      Ok(true)
    };
    match req {
      ReadPageReq::Scan(scan) => {
        let prefix = scan.prefix.as_ref();
        let start = scan
          .start_after
          .as_ref()
          .map_or(prefix, |c| c.as_str().max(prefix));
        for (k, v) in state.obj_map.range(start.to_owned()..) {
          if !k.starts_with(prefix) {
            break;
          }
          if scan
            .start_after
            .as_ref()
            .is_some_and(|c| k.as_str() <= c.as_str())
          {
            continue;
          }
          if !append(v)? {
            break;
          }
        }
      }
      ReadPageReq::KeyList(keys) => {
        for key in keys {
          if let Some(v) = state.obj_map.get(key.as_str())
            && !append(v)?
          {
            return Err(ObjErr::InvalidArg(
              "object batch byte limit exceeded".into(),
            ));
          }
        }
      }
    }
    Ok(out)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    let state = self.state.borrow();
    let prefix = req.prefix.as_ref();
    let start_key = match &req.start_after {
      Some(cursor) => {
        if cursor.as_str() >= prefix {
          cursor.as_str().to_owned()
        } else {
          prefix.to_owned()
        }
      }
      None => prefix.to_owned(),
    };
    let mut item_li = Vec::with_capacity(req.limit);
    let mut truncated = false;
    for (k, v) in state.obj_map.range(start_key..) {
      if !k.starts_with(prefix) {
        break;
      }
      if let Some(cursor) = &req.start_after
        && k.as_str() <= cursor.as_str()
      {
        continue;
      }
      if item_li.len() >= req.limit {
        truncated = true;
        break;
      }
      item_li.push(v.meta.clone());
    }
    let next_cursor = if truncated {
      item_li.last().map(|m| ListCursor::new(m.key.as_str()))
    } else {
      None
    };
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    let mut state = self.state.borrow_mut();
    state.storage_stats.pack_total_bytes =
      apply_signed_u64(state.storage_stats.pack_total_bytes, total_delta);
    state.storage_stats.pack_live_bytes =
      apply_signed_u64(state.storage_stats.pack_live_bytes, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    let mut state = self.state.borrow_mut();
    state.storage_stats.dedup_logical_bytes =
      apply_signed_u64(state.storage_stats.dedup_logical_bytes, logical_delta);
    state.storage_stats.dedup_unique_bytes =
      apply_signed_u64(state.storage_stats.dedup_unique_bytes, unique_delta);
  }

  fn storage_stats(&self) -> ObjStorageStats {
    self.state.borrow().storage_stats
  }
}

impl ObjStreamStore for MemObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let _ = self.state.borrow().check_cond(&init.key, &init.cond)?;
    let mut buf = Vec::new();
    let mut hasher = ChecksumHasher::new(init.checksum_alg);
    while let Some(chunk) = next_chunk().await? {
      if chunk.len() > init.chunk_byte {
        return Err(ObjErr::InvalidArg(
          format!(
            "chunk length {} exceeds chunk_byte {}",
            chunk.len(),
            init.chunk_byte
          )
          .into(),
        ));
      }
      hasher.update(&chunk);
      buf.extend_from_slice(&chunk);
    }
    let mut state = self.state.borrow_mut();
    let epoch = state.check_cond(&init.key, &init.cond)?;
    Ok(state.commit(&init.key, buf, hasher.finalize(), epoch, &init.cond))
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let (snapshot, mut off, end) = {
      let state = self.state.borrow();
      let entry = state
        .obj_map
        .get(req.key.as_str())
        .ok_or(ObjErr::NotFound)?;
      let (start, end) = match req.range {
        Some(range) => range.resolve(entry.data.len() as u64)?,
        None => {
          entry.meta.checksum.verify(&entry.data)?;
          (0, entry.data.len() as u64)
        }
      };
      (Rc::clone(&entry.data), start as usize, end as usize)
    };
    let mut total = 0_u64;
    while off < end {
      let chunk_end = off.saturating_add(req.chunk_byte).min(end);
      let chunk = snapshot[off..chunk_end].to_vec();
      total += chunk.len() as u64;
      off = chunk_end;
      on_chunk(chunk).await?;
    }
    Ok(total)
  }
}
