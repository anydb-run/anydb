//! Database-map lease of the fenced search write path.
//!
//! [`SearchEngine::fence`] turns the fresh leader read of `SYS_VALKEY_DB_MAP`
//! into a [`DbMapLease`], and the commit helper rejects a landing outside that
//! lease window, so a write is never acknowledged after the physical range it
//! targeted was retired by a concurrent `FLUSHDB`/`SWAPDB`.

mod common;

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, TSO_LOGICAL_BIT, TenantId, TimeoutBudget};
use anydb_fts_core::TsConfig;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_search::{Document, Error, IndexSchema, SearchEngine};
use anydb_valkey_store::{DbMapEntry, GC_GRACE_MS, PhysDb, ValkeyStore, db_end, db_prefix};
use common::{Fixture, block_on, db, phys, tenant};

/// Client that stamps every timestamp after the first one stale.
///
/// The first allocation is the transaction start and stays real, so the reads
/// keep working; every later stamp — including the one the fence acquires its
/// lease with — is pushed two lease windows into the past, while the commit
/// still lands at the real cluster timestamp. The commit therefore lands after
/// the lease window closed, which is exactly the acknowledgement the fence
/// must refuse.
#[derive(Clone)]
struct StaleLeaseClient {
  inner: MockTiKvClient,
  call_cnt: Cell<u64>,
}

impl StaleLeaseClient {
  /// Wraps one simulator client.
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      call_cnt: Cell::new(0),
    }
  }

  /// Lease window expressed in complete-TSO units.
  fn lease_tso() -> u64 {
    GC_GRACE_MS << TSO_LOGICAL_BIT
  }
}

impl KvIdentity for StaleLeaseClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for StaleLeaseClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for StaleLeaseClient {
  async fn tso(&self) -> KvResult<u64> {
    let ts = self.inner.tso().await?;
    let call = self.call_cnt.get().saturating_add(1);
    self.call_cnt.set(call);
    if call == 1 {
      return Ok(ts);
    }
    Ok(ts.saturating_sub(Self::lease_tso() * 2))
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn schema(name: &str) -> IndexSchema {
  let mut schema = IndexSchema::new(name, TsConfig::Simple).expect("schema");
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).expect("field");
  schema
}

/// Engine bound to one stale-stamp client over the shared fixture cluster.
fn stale_engine(fixture: &Fixture) -> SearchEngine<StaleLeaseClient> {
  SearchEngine::with_scope(
    StaleLeaseClient::new(fixture.client()),
    fixture.keyspace.clone(),
    tenant(),
    db().get(),
    DbMapEntry {
      phys: phys(),
      db_epoch: 0,
    },
    1,
  )
}

fn store(fixture: &Fixture, logical_db_id: u64) -> ValkeyStore<MockTiKvClient> {
  ValkeyStore::new(
    fixture.client(),
    fixture.keyspace.clone(),
    TenantId::new(1),
    DatabaseId::new(logical_db_id),
  )
  .expect("store")
}

/// Rows currently held by one physical range of the fixture cluster.
fn range_row_cnt(fixture: &Fixture, phys_db: PhysDb) -> usize {
  let begin = fixture.physical(&db_prefix(tenant(), phys_db));
  let end = fixture.physical(&db_end(tenant(), phys_db));
  fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 4_096)
    .len()
}

#[test]
fn a_commit_past_the_lease_window_is_refused() {
  let fixture = Fixture::new();
  let engine = stale_engine(&fixture);
  // The write itself lands (no lock is staged), but the fence names its lease
  // stamp two windows in the past, so the commit provably landed outside the
  // window and must be reported instead of acknowledged.
  assert!(matches!(
    block_on(engine.create_index(schema("idx"))),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn a_flush_db_race_never_lands_rows_in_the_retired_space() {
  let fixture = Fixture::new();
  let engine = fixture.engine_at(tenant(), 5, PhysDb::identity(5), 1);
  block_on(async {
    engine.create_index(schema("idx")).await.unwrap();
    let doc = Document::new(1, "doc:1").text("title", "lease row");
    engine.add_document("idx", doc).await.unwrap();
  });
  let retired = PhysDb::identity(5);
  block_on(store(&fixture, 5).flush_db()).expect("the rotation retires identity(5)");
  let row_cnt_after_rotation = range_row_cnt(&fixture, retired);

  // A fenced write that still binds identity(5) reads the new map entry and
  // aborts before prewrite, so no row reaches the retired space.
  assert!(matches!(
    block_on(engine.create_index(schema("idx2"))),
    Err(Error::DbEpochMismatch)
  ));
  assert_eq!(
    range_row_cnt(&fixture, retired),
    row_cnt_after_rotation,
    "a fenced write must not land rows in the retired space"
  );

  // The same write re-staged against the new binding answers ok, so the
  // rejection loses no write: the caller retries on the fresh mapping.
  let lease = block_on(store(&fixture, 5).acquire_db_map_lease()).unwrap();
  let engine = SearchEngine::with_scope(
    fixture.client(),
    fixture.keyspace.clone(),
    tenant(),
    5,
    lease.entry,
    1,
  );
  block_on(engine.create_index(schema("idx3"))).expect("restaged write");
}
