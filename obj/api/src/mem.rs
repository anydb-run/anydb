//! Deterministic in-memory [`ObjStore`] implementation for single-core tests.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crc32fast::Hasher as Crc32;
use ihash::{HashMap, HashMapExt, hash64};

use crate::{
  error::{ObjErr, ObjResult},
  store::ObjStore,
  types::{Epoch, ObjKey, ObjMeta, PutMode, RangeSpec},
};

struct StoredObj {
  meta: ObjMeta,
  data: Vec<u8>,
}

struct MemState {
  obj_map: BTreeMap<String, StoredObj>,
  fence_map: HashMap<String, Epoch>,
  next_ver: u64,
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
  /// Creates an empty in-memory object store.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState {
        obj_map: BTreeMap::new(),
        fence_map: HashMap::new(),
        next_ver: 1,
      })),
    }
  }
}

fn compute_crc32(data: &[u8]) -> u32 {
  let mut hasher = Crc32::new();
  hasher.update(data);
  hasher.finalize()
}

impl ObjStore for MemObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    let mut state = self.state.borrow_mut();
    let epoch = match &mode {
      PutMode::Overwrite => Epoch(0),
      PutMode::IfAbsent => {
        if state.obj_map.contains_key(key.as_str()) {
          return Err(ObjErr::AlreadyExists);
        }
        Epoch(0)
      }
      PutMode::Fence { scope, epoch } => {
        if let Some(&fenced) = state.fence_map.get(scope.as_ref())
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

    let version = state.next_ver;
    state.next_ver = state.next_ver.wrapping_add(1);
    let meta = ObjMeta {
      key: key.clone(),
      size_byte: data.len() as u64,
      etag: hash64(data) ^ version,
      crc32c: compute_crc32(data),
      epoch,
      version,
    };
    state.obj_map.insert(
      key.as_str().to_owned(),
      StoredObj {
        meta: meta.clone(),
        data: data.to_vec(),
      },
    );
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let state = self.state.borrow();
    let entry = state.obj_map.get(key.as_str()).ok_or(ObjErr::NotFound)?;
    let actual = compute_crc32(&entry.data);
    if actual != entry.meta.crc32c {
      return Err(ObjErr::Corrupt {
        expected: entry.meta.crc32c,
        actual,
      });
    }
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
    state
      .obj_map
      .get(key.as_str())
      .map(|entry| entry.meta.clone())
      .ok_or(ObjErr::NotFound)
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
    for (k, entry) in state.obj_map.range(prefix.to_owned()..) {
      if !k.starts_with(prefix) {
        break;
      }
      out.push(entry.meta.clone());
      if out.len() >= limit {
        break;
      }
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
