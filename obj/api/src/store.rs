//! Per-core `!Send` object storage trait.

use core::future::Future;

use crate::{
  error::ObjResult,
  types::{Epoch, ObjKey, ObjMeta, PutMode, RangeSpec},
};

/// Single-threaded asynchronous object storage contract.
///
/// Implementations stay `!Send` so they live on one `hio` reactor without
/// cross-thread locks or `Arc`.
pub trait ObjStore {
  /// Stores `data` under `key` enforcing `mode`.
  fn put(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
  ) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Reads the complete payload of `key`.
  fn get(&self, key: &ObjKey) -> impl Future<Output = ObjResult<Vec<u8>>>;

  /// Reads an exact byte slice from `key` without whole-object amplification.
  fn range_read(&self, key: &ObjKey, range: RangeSpec) -> impl Future<Output = ObjResult<Vec<u8>>>;

  /// Reads metadata for `key` without fetching payload bytes.
  fn head(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Deletes `key`, returning `true` when an entry was removed.
  fn delete(&self, key: &ObjKey) -> impl Future<Output = ObjResult<bool>>;

  /// Lists up to `limit` objects whose keys start with `prefix` in key order.
  fn list_prefix(&self, prefix: &str, limit: usize) -> impl Future<Output = ObjResult<Vec<ObjMeta>>>;

  /// Advances the fencing epoch of `scope` strictly monotonically.
  ///
  /// Returns `ObjErr::StaleEpoch` when `epoch` is not greater than the current
  /// fenced epoch for `scope`.
  fn fence_epoch(&self, scope: &str, epoch: Epoch) -> impl Future<Output = ObjResult<Epoch>>;
}
