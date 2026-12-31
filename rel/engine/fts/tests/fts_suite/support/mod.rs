//! Shared GIN test fixtures over the deterministic simulator.

pub mod scan;
pub mod seq;

use std::error::Error as StdError;

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, KvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_fts::{
  doc_set::DocSet,
  error::{Error as GinError, Result as GinResult},
  gin::{
    ShardedGin,
    write::{CompactReport, DELTA_GEN_BITS},
  },
  key::GinConfig,
  store::{GinDocAlloc, GinDocKey, GinWriteKey, KvGinStore},
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_store::{SqlTxn, SqlTxnCfg};
use fts_kernel::{TsQuery, TsVector};
use hio::MockRuntime;

pub type TestError = Box<dyn StdError>;
pub type Alloc = BoundedAutoIdCache<KvAutoIdStore<ScopedMemKvStore>>;

/// Builds one shared document-number sequence over the mock cluster.
pub fn allocator(cluster: &MockKvCluster) -> Result<Alloc, TestError> {
  let store = cluster.scoped_by_name("anydb")?;
  Ok(BoundedAutoIdCache::new(
    KvAutoIdStore::new(store),
    AutoIdCfg::default(),
  )?)
}

/// Opens one mock transaction over `cluster`.
pub async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, TestError> {
  let backend = cluster.scoped_by_name("anydb")?;
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

/// Document-number context shared by every test write.
pub fn write() -> GinWriteKey {
  write_at(0, TimeoutBudget::empty())
}

/// One write context at an explicit TSO millisecond and budget.
pub fn write_at(now_ms: u64, budget: TimeoutBudget) -> GinWriteKey {
  GinWriteKey::new(GinDocKey::new(OrgId(1), DatabaseId(1)), now_ms, budget)
}

/// First millisecond of one delta generation.
pub fn generation_start(generation: u32) -> u64 {
  u64::from(generation) << DELTA_GEN_BITS
}

/// Builds one GIN index with the default shard count.
pub fn gin(index: u64) -> Result<ShardedGin, TestError> {
  Ok(ShardedGin::new(GinConfig::new(4096, IndexId::new(index)))?)
}

/// Runs one async test body over the deterministic runtime.
pub fn run(body: impl AsyncFnOnce() -> Result<(), TestError>) -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(body()))
}

pub fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

pub async fn insert_text(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  alloc: &impl GinDocAlloc,
  handle: &Handle,
  text: &str,
) -> GinResult<u64> {
  let mut store = KvGinStore::new(txn);
  gin
    .insert_text(&mut store, alloc, write(), handle, text)
    .await
}

pub async fn insert_vector(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  alloc: &Alloc,
  handle: &Handle,
  vector: &TsVector,
) -> GinResult<u64> {
  let mut store = KvGinStore::new(txn);
  gin.insert(&mut store, alloc, write(), handle, vector).await
}

pub async fn search(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  query: &TsQuery,
) -> GinResult<Vec<u64>> {
  let mut store = KvGinStore::new(txn);
  gin.search(&mut store, query, TimeoutBudget::empty()).await
}

pub async fn search_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  query: &TsQuery,
) -> GinResult<Vec<Handle>> {
  let mut store = KvGinStore::new(txn);
  gin
    .search_handle_li(&mut store, query, TimeoutBudget::empty())
    .await
}

pub async fn search_int_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  query: &TsQuery,
) -> GinResult<Vec<i64>> {
  let mut out = Vec::new();
  for handle in search_handle_li(gin, txn, query).await? {
    match handle {
      Handle::Int(value) => out.push(value),
      Handle::Common(_) => {
        return Err(GinError::CorruptRow(
          "expected an integer primary-key handle",
        ));
      }
    }
  }
  Ok(out)
}

pub async fn resolve_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  doc_id_li: &[u64],
) -> GinResult<Vec<Handle>> {
  let mut store = KvGinStore::new(txn);
  gin
    .resolve_handle_li(&mut store, doc_id_li, TimeoutBudget::empty())
    .await
}

/// Physical millisecond that merges every delta generation of a test index.
///
/// The generation is the caller timestamp shifted right by the delta generation
/// width, so the maximum millisecond selects the maximum generation bound and
/// no row is treated as newer.
pub const COMPACT_NOW_MS: u64 = u64::MAX;

pub async fn delete(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  handle: &Handle,
) -> GinResult<Option<u64>> {
  let mut store = KvGinStore::new(txn);
  gin
    .delete_at(&mut store, handle, write().now_ms, TimeoutBudget::empty())
    .await
}

pub async fn compact(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
) -> GinResult<CompactReport> {
  let mut store = KvGinStore::new(txn);
  gin
    .compact_page_li(
      &mut store,
      COMPACT_NOW_MS,
      u32::MAX,
      None,
      TimeoutBudget::empty(),
    )
    .await
}

pub async fn compact_page_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  max_page: u32,
) -> GinResult<CompactReport> {
  let mut store = KvGinStore::new(txn);
  gin
    .compact_page_li(
      &mut store,
      COMPACT_NOW_MS,
      max_page,
      None,
      TimeoutBudget::empty(),
    )
    .await
}

pub async fn lexeme_doc_set(
  gin: &ShardedGin,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  lexeme: &str,
) -> GinResult<DocSet> {
  let mut store = KvGinStore::new(txn);
  gin
    .lexeme_doc_set(&mut store, lexeme, TimeoutBudget::empty())
    .await
}
