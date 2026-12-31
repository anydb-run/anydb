use core::cell::{Cell, RefCell};
use std::{io::Error as IoError, rc::Rc};

use hio_cache::{AdmissionPicker, BlockKey, CacheBytes, CacheHint, HybridCache, HybridLoadErr};
use hio_trait::FsExtDriver;

use crate::gate::{GateState, GateWait};

#[derive(Clone)]
pub struct GatedLoader {
  pub calls: Rc<Cell<usize>>,
  gate: Rc<RefCell<GateState>>,
  val_len: usize,
}

impl GatedLoader {
  pub fn new(open: bool, val_len: usize) -> Self {
    Self {
      calls: Rc::new(Cell::new(0)),
      gate: GateState::new(open),
      val_len,
    }
  }

  pub fn open(&self) {
    GateState::open_all(&self.gate);
  }

  pub async fn range_read(&self, _key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, IoError> {
    self.calls.set(self.calls.get() + 1);
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    Ok(vec![(off & 0xFF) as u8; len.max(self.val_len)])
  }

  pub async fn fetch_block_rc<D: FsExtDriver, A: AdmissionPicker>(
    &self,
    cache: &HybridCache<D, A>,
    obj_key: &[u8],
    key: BlockKey,
  ) -> Result<CacheBytes, HybridLoadErr> {
    self
      .fetch_block_rc_with(cache, obj_key, key, CacheHint::Normal)
      .await
  }

  pub async fn fetch_block_rc_with<D: FsExtDriver, A: AdmissionPicker>(
    &self,
    cache: &HybridCache<D, A>,
    obj_key: &[u8],
    key: BlockKey,
    hint: CacheHint,
  ) -> Result<CacheBytes, HybridLoadErr> {
    cache
      .get_or_load_with(key, hint, || async {
        self
          .range_read(obj_key, key.block_off, key.block_len as usize)
          .await
          .map(|buf| CacheBytes::Slice(Rc::from(buf)))
          .map_err(|err| HybridLoadErr::Other(err.to_string().into()))
      })
      .await
  }
}
