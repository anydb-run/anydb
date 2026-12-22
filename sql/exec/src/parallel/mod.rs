//! Cross-core parallel execution support for single-thread-per-core workers.

use std::time::Instant;

use anydb_spi_kv::{
  CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  WriteCond, WriteItem,
};
use hlc_clock::HlcTs;

mod agg;
mod bus;
mod hash_join;
mod plan;
mod shard;
mod wire;

pub use agg::PARALLEL_MIN_ROWS;
pub(crate) use agg::{ChunkStatus, ParallelAggRun};
pub use bus::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, ParallelWorker};
pub(crate) use bus::{ParallelJob, ParallelReply};
pub(crate) use hash_join::{JoinShuffleMode, ParallelJoinDesc, ParallelJoinRun};
pub(crate) use plan::{SendScalar, build_desc, build_predicate, build_scalar};
pub(crate) use shard::shard_row_li;
pub(crate) use wire::{SendChunk, decode_groups, encode_groups};

/// Placeholder KV backend for compute-only parallel worker pipelines.
pub(crate) struct ParallelNoKv;

/// Placeholder transaction paired with [`ParallelNoKv`].
pub(crate) struct ParallelNoTxn;

fn parallel_no_kv_err() -> KvErr {
  KvErr::Unavailable("parallel worker has no KV backend".into())
}

impl KvTxn for ParallelNoTxn {
  fn start_ts(&self) -> HlcTs {
    HlcTs::ZERO
  }

  async fn get(&self, _key: &[u8], _deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    Err(parallel_no_kv_err())
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    Err(parallel_no_kv_err())
  }

  async fn scan(&self, _range: &KeyRange, _deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    Err(parallel_no_kv_err())
  }

  fn put(&mut self, _key: Vec<u8>, _val: Vec<u8>) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  fn put_cond(&mut self, _key: Vec<u8>, _val: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  fn delete(&mut self, _key: Vec<u8>) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  fn delete_cond(&mut self, _key: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  async fn lock_keys(
    &mut self,
    _key_li: &[&[u8]],
    _mode: LockMode,
    _wait: LockWaitPolicy,
    _deadline: Option<Instant>,
  ) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  async fn unlock_keys(&mut self, _key_li: &[&[u8]]) -> KvResult<()> {
    Err(parallel_no_kv_err())
  }

  async fn commit(self, _deadline: Option<Instant>) -> KvResult<CommitRes> {
    Err(parallel_no_kv_err())
  }

  async fn rollback(self) -> KvResult<()> {
    Ok(())
  }
}

impl KvStore for ParallelNoKv {
  type Txn = ParallelNoTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    anydb_spi_type::Epoch::new(0)
  }

  async fn get(
    &self,
    _key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    Err(parallel_no_kv_err())
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    Err(parallel_no_kv_err())
  }

  async fn scan(
    &self,
    _range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    Err(parallel_no_kv_err())
  }

  async fn write_batch(
    &self,
    _item_li: &[WriteItem],
    _deadline: Option<Instant>,
  ) -> KvResult<HlcTs> {
    Err(parallel_no_kv_err())
  }

  async fn delete_range(
    &self,
    _start: &[u8],
    _end: &[u8],
    _deadline: Option<Instant>,
  ) -> KvResult<u64> {
    Err(parallel_no_kv_err())
  }

  async fn begin(&self, _deadline: Option<Instant>) -> KvResult<Self::Txn> {
    Err(parallel_no_kv_err())
  }
}

/// Spawns the request service of one SQL worker on the current core.
pub fn spawn_worker(worker: ParallelWorker) {
  drop(hio::spawn_local(agg::run_worker(worker)));
}
