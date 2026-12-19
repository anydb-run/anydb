//! Shared GIN test fixtures over the deterministic simulator.

pub mod scan;
pub mod seq;

use std::error::Error as StdError;

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_fts::{
  Result as GinResult,
  gin::{
    CompactReport, DELTA_GEN_BITS, DocSet, GinConfig, GinDocAlloc, GinDocKey, GinWriteKey,
    ShardedGin, TiKvGinStore,
  },
};
use anydb_fts_core::{TsQuery, TsVector};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

pub type TestError = Box<dyn StdError>;
pub type Alloc = BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>;

/// Builds one shared document-number sequence over the mock cluster.
pub fn allocator(cluster: &MockCluster) -> Result<Alloc, TestError> {
  let keyspace = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), keyspace);
  Ok(BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(client),
    AutoIdCfg::default(),
  )?)
}

/// Opens one mock transaction over `cluster`.
pub async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

/// Document-number context shared by every test write.
pub fn write() -> GinWriteKey {
  write_at(0, TimeoutBudget::empty())
}

/// One write context at an explicit PD TSO millisecond and budget.
pub fn write_at(now_ms: u64, budget: TimeoutBudget) -> GinWriteKey {
  GinWriteKey::new(GinDocKey::new(OrgId(1), DatabaseId(1)), now_ms, budget)
}

/// First millisecond of one delta generation.
pub fn generation_start(generation: u32) -> u64 {
  u64::from(generation) << DELTA_GEN_BITS
}

/// Builds one GIN index with the default shard count.
pub fn gin(index: u64) -> Result<ShardedGin, TestError> {
  Ok(ShardedGin::new(GinConfig::new(
    1024,
    IndexId::new(index),
    None,
  ))?)
}

/// Runs one async test body over the deterministic runtime.
pub fn run(body: impl AsyncFnOnce() -> Result<(), TestError>) -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(body())
}

pub fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

pub async fn insert_text(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  alloc: &impl GinDocAlloc,
  handle: &Handle,
  text: &str,
) -> GinResult<u64> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .insert_text(&mut store, alloc, write(), handle, text)
    .await
}

pub async fn insert_vector(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  alloc: &Alloc,
  handle: &Handle,
  vector: &TsVector,
) -> GinResult<u64> {
  let mut store = TiKvGinStore::new(txn);
  gin.insert(&mut store, alloc, write(), handle, vector).await
}

pub async fn search(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  query: &TsQuery,
) -> GinResult<Vec<u64>> {
  let mut store = TiKvGinStore::new(txn);
  gin.search(&mut store, query, TimeoutBudget::empty()).await
}

pub async fn search_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  query: &TsQuery,
) -> GinResult<Vec<Handle>> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .search_handle_li(&mut store, query, TimeoutBudget::empty())
    .await
}

pub async fn search_int_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  query: &TsQuery,
) -> GinResult<Vec<i64>> {
  let mut out = Vec::new();
  for handle in search_handle_li(gin, txn, query).await? {
    match handle {
      Handle::Int(value) => out.push(value),
      Handle::Common(_) => {
        return Err(anydb_fts::Error::CorruptRow(
          "expected an integer primary-key handle",
        ));
      }
    }
  }
  Ok(out)
}

pub async fn resolve_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  doc_id_li: &[u64],
) -> GinResult<Vec<Handle>> {
  let mut store = TiKvGinStore::new(txn);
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
  txn: &mut SqlTxn<MockTiKvClient>,
  handle: &Handle,
) -> GinResult<Option<u64>> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .delete_at(&mut store, handle, write().now_ms, TimeoutBudget::empty())
    .await
}

pub async fn compact(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
) -> GinResult<CompactReport> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .compact_page_li(&mut store, COMPACT_NOW_MS, u32::MAX, None, TimeoutBudget::empty())
    .await
}

pub async fn compact_page_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  max_page: u32,
) -> GinResult<CompactReport> {
  let mut store = TiKvGinStore::new(txn);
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
  txn: &mut SqlTxn<MockTiKvClient>,
  lexeme: &str,
) -> GinResult<DocSet> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .lexeme_doc_set(&mut store, lexeme, TimeoutBudget::empty())
    .await
}
