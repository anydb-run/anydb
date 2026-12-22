//! Deterministic in-memory [`ObjStore`] implementation for single-core tests.

use std::{cell::RefCell, collections::BTreeMap, future::Future, rc::Rc};

use ihash::{HashMap, HashMapExt, hash64};

use crate::{
  checksum::{Checksum, ChecksumAlg, ChecksumHasher},
  error::{ObjErr, ObjResult},
  store::{ObjListPaginated, ObjStore, ObjStreamStore},
  types::{
    Epoch, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjKey, ObjMeta, PutMode,
    RangeSpec, StreamGetReq, StreamPutInit,
  },
};

struct StoredObj {
  meta: ObjMeta,
  data: Vec<u8>,
}

struct MemState {
  obj_map: BTreeMap<String, StoredObj>,
  fence_map: HashMap<String, Epoch>,
  next_ver: u64,
  checksum_alg: ChecksumAlg,
}

impl MemState {
  fn check_mode(&self, key: &ObjKey, mode: &PutMode) -> ObjResult<Epoch> {
    match mode {
      PutMode::Overwrite => Ok(Epoch(0)),
      PutMode::IfAbsent => {
        if self.obj_map.contains_key(key.as_str()) {
          return Err(ObjErr::AlreadyExists);
        }
        Ok(Epoch(0))
      }
      PutMode::Fence { scope, epoch } => {
        if let Some(&fenced) = self.fence_map.get(scope.as_ref())
          && *epoch < fenced
        {
          return Err(ObjErr::StaleEpoch {
            expected: fenced,
            actual: *epoch,
          });
        }
        Ok(*epoch)
      }
    }
  }

  fn commit(&mut self, key: &ObjKey, data: Vec<u8>, checksum: Checksum, epoch: Epoch) -> ObjMeta {
    let version = self.next_ver;
    self.next_ver = self.next_ver.wrapping_add(1);
    let meta = ObjMeta {
      key: key.clone(),
      size_byte: data.len() as u64,
      etag: hash64(&data) ^ version,
      checksum,
      epoch,
      version,
    };
    self.obj_map.insert(
      key.as_str().to_owned(),
      StoredObj {
        meta: meta.clone(),
        data,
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
      })),
    }
  }

  /// Verifies `expected` against `data` before checking preconditions and publishing.
  pub async fn put_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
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
    let epoch = state.check_mode(key, &mode)?;
    Ok(state.commit(key, data.to_vec(), expected, epoch))
  }
}

impl ObjStore for MemObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let mut state = self.state.borrow_mut();
    let epoch = state.check_mode(key, &mode)?;
    let checksum = Checksum::compute(state.checksum_alg, data);
    Ok(state.commit(key, data.to_vec(), checksum, epoch))
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let state = self.state.borrow();
    let entry = state.obj_map.get(key.as_str()).ok_or(ObjErr::NotFound)?;
    entry.meta.checksum.verify(&entry.data)?;
    Ok(entry.data.clone())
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    Ok(self.state.borrow_mut().obj_map.remove(key.as_str()).is_some())
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let state = self.state.borrow();
    let mut out = Vec::new();
    for (k, v) in state.obj_map.range(prefix.to_owned()..) {
      if !k.starts_with(prefix) || out.len() >= limit {
        break;
      }
      out.push(v.meta.clone());
    }
    Ok(out)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let mut state = self.state.borrow_mut();
    if let Some(&cur) = state.fence_map.get(scope)
      && epoch <= cur
    {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      });
    }
    state.fence_map.insert(scope.to_owned(), epoch);
    Ok(epoch)
  }
}

impl ObjListPaginated for MemObjStore {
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
}

impl ObjStreamStore for MemObjStore {
  async fn put_stream<F, Fut>(
    &self,
    init: StreamPutInit,
    mut next_chunk: F,
  ) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let _ = self.state.borrow().check_mode(&init.key, &init.mode)?;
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
    let epoch = state.check_mode(&init.key, &init.mode)?;
    Ok(state.commit(&init.key, buf, hasher.finalize(), epoch))
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let slice = {
      let state = self.state.borrow();
      let entry = state.obj_map.get(req.key.as_str()).ok_or(ObjErr::NotFound)?;
      match req.range {
        Some(range) => {
          let (start, end) = range.resolve(entry.data.len() as u64)?;
          entry.data[start as usize..end as usize].to_vec()
        }
        None => {
          entry.meta.checksum.verify(&entry.data)?;
          entry.data.clone()
        }
      }
    };
    let mut total = 0_u64;
    for chunk in slice.chunks(req.chunk_byte) {
      total += chunk.len() as u64;
      on_chunk(chunk.to_vec()).await?;
    }
    Ok(total)
  }
}
