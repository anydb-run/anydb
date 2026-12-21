//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

use anydb_kv_spi::{KeyRange, KvPair, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_obj_api::{ObjKey, ObjStore, PutMode, RangeSpec};
use anydb_worker_spi::{DbHost, ErrorRecord, ErrorSink, ObjHost, WorkerErr, WorkerResult};

/// Canonical key prefix for summary error records written by [`KvErrorSink`].
pub const ERROR_KEY_PREFIX: &str = "sys/err/";

/// Adapter implementing [`ObjHost`] directly over any `anydb_obj_api::ObjStore`.
#[derive(Clone)]
pub struct ObjHostAdapter<S> {
  store: S,
}

impl<S: ObjStore> ObjHostAdapter<S> {
  /// Wraps an object store handle.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: ObjStore> ObjHost for ObjHostAdapter<S> {
  async fn get(&self, key: &str) -> WorkerResult<Vec<u8>> {
    let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    self
      .store
      .get(&obj_key)
      .await
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  async fn range_read(&self, key: &str, off: u64, len: u32) -> WorkerResult<Vec<u8>> {
    let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    self
      .store
      .range_read(&obj_key, RangeSpec { off, len })
      .await
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  async fn put(&self, key: &str, data: &[u8]) -> WorkerResult<()> {
    let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    self
      .store
      .put(&obj_key, data, PutMode::Overwrite)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  async fn delete(&self, key: &str) -> WorkerResult<bool> {
    let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    self
      .store
      .delete(&obj_key)
      .await
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }
}

/// Adapter implementing [`DbHost`] directly over any `anydb_kv_spi::KvStore`.
#[derive(Clone)]
pub struct DbHostAdapter<S> {
  store: S,
}

impl<S: KvStore> DbHostAdapter<S> {
  /// Wraps a KV store handle.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: KvStore> DbHost for DbHostAdapter<S> {
  async fn get(&self, key: &[u8]) -> WorkerResult<Option<Vec<u8>>> {
    self
      .store
      .get(key, None, None)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }

  async fn scan(&self, range: &KeyRange) -> WorkerResult<Vec<KvPair>> {
    self
      .store
      .scan(range, None, None)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }

  async fn write_batch(&self, item_li: &[WriteItem]) -> WorkerResult<()> {
    self
      .store
      .write_batch(item_li, None)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}

/// Persists terminal worker/trigger failures under [`ERROR_KEY_PREFIX`] in `KvStore`.
#[derive(Clone)]
pub struct KvErrorSink<S> {
  store: S,
}

impl<S: KvStore> KvErrorSink<S> {
  /// Wraps a KV store handle used as the summary error table backing store.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: KvStore> ErrorSink for KvErrorSink<S> {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    let key = format!(
      "{ERROR_KEY_PREFIX}{}/{:020}/{:020}",
      rec.tenant_id, rec.ts.physical_ms, rec.event_id
    )
    .into_bytes();
    let payload = format!(
      "{}\t{}\t{}\t{}\t{}",
      rec.event_id, rec.target_path, rec.err_code, rec.attempt, rec.err_msg
    )
    .into_bytes();
    let item = WriteItem {
      key,
      op: WriteOp::Put(payload),
      cond: WriteCond::None,
    };
    self
      .store
      .write_batch(&[item], None)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}
