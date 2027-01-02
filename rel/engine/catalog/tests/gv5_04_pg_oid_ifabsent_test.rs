//! Regression tests for GV5_04: `write_table_with_ext` and `move_table_bundle`
//! enforce `WriteCond::IfAbsent` on new `pg_oid` reverse-index entries, delete
//! retired `pg_oid` keys on change, and explicitly roll back transactions on early exits.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogNameKind, ColumnMeta, DatabaseMeta, Error, FIRST_USER_OID,
  FIRST_USER_PHYS_TABLE_ID, MetaObject, ReplicaIdentity, TableExtList, TableKey, TableMeta,
  meta_name_key, obj_key, oid_value,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_SRC: SchemaId = SchemaId::new(3);
const SCHEMA_DST: SchemaId = SchemaId::new(4);

fn make_table(
  schema_id: SchemaId,
  table_id: u64,
  name: &str,
  pg_oid: u32,
  version: u64,
) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id,
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID + i64::try_from(table_id).unwrap_or(0),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: version,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn seed_db_and_schemas(
  catalog: &Catalog<CountingStore>,
  budget: TimeoutBudget,
) -> TestResult {
  catalog
    .register_database(
      ORG_ID,
      &DatabaseMeta {
        pg_oid: FIRST_USER_OID + 100,
        db_id: DB_ID,
        owner_role_id: RoleId::new(1),
        name: "app".into(),
        datlocale: "C".into(),
        datlocprovider: 'c',
        encoding: 6,
        collate: "C".into(),
        ctype: "C".into(),
        timeout_ceiling: TimeoutCeiling::default(),
        max_conn: 0,
        is_template: false,
        allow_connections: true,
        phys_extent_li: Vec::new(),
        phys_alloc_cursor: 0,
      },
      None,
      budget,
    )
    .await?;
  for (id, name) in [(SCHEMA_SRC, "public"), (SCHEMA_DST, "archive")] {
    catalog
      .register_schema(
        &MetaObject {
          org_id: ORG_ID,
          db_id: DB_ID,
          schema_id: id,
          object_id: id.get(),
          name: name.into(),
          pg_oid: FIRST_USER_OID + 200 + u32::try_from(id.get())?,
          version: 1,
          payload: Vec::new(),
        },
        budget,
      )
      .await?;
  }
  Ok(())
}

#[derive(Default, Clone, Copy)]
struct TxnCounts {
  begins: usize,
  commits: usize,
  rollbacks: usize,
}

#[derive(Clone)]
struct CountingStore {
  inner: ScopedMemKvStore,
  counts: Rc<Cell<TxnCounts>>,
}

impl CountingStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      counts: Rc::new(Cell::new(TxnCounts::default())),
    }
  }

  fn counts(&self) -> TxnCounts {
    self.counts.get()
  }
}

struct CountingTxn {
  inner: ScopedMemKvTxn,
  counts: Rc<Cell<TxnCounts>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let mut c = self.counts.get();
    c.commits += 1;
    self.counts.set(c);
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    let mut c = self.counts.get();
    c.rollbacks += 1;
    self.counts.set(c);
    self.inner.rollback().await
  }
}

impl KvStore for CountingStore {
  type Txn = CountingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    let mut c = self.counts.get();
    c.begins += 1;
    self.counts.set(c);
    Ok(CountingTxn {
      inner,
      counts: Rc::clone(&self.counts),
    })
  }
}

#[test]
fn gv5_04_register_table_rejects_duplicate_pg_oid_without_overwrite() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::without_metering(store.clone())?;
    let budget = TimeoutBudget::empty();
    seed_db_and_schemas(&catalog, budget).await?;

    let oid = FIRST_USER_OID + 1;
    let t1 = make_table(SCHEMA_SRC, 10, "t1", oid, 1);
    let t2 = make_table(SCHEMA_SRC, 11, "t2", oid, 1);
    catalog.register_table(&t1, 1, budget).await?;

    let dup_res = catalog.register_table(&t2, 2, budget).await;
    assert!(
      matches!(dup_res, Err(Error::Kv(KvErr::AlreadyExists))),
      "duplicate pg_oid registration must fail with AlreadyExists, got {dup_res:?}"
    );
    assert_eq!(
      catalog
        .lookup_oid(ORG_ID.get(), DB_ID.get(), oid, budget)
        .await?,
      Some(oid_value(
        ORG_ID.get(),
        DB_ID.get(),
        SCHEMA_SRC.get(),
        t1.table_id.get(),
      ))
    );
    assert!(
      catalog
        .get_table_with_ext(ORG_ID, DB_ID, SCHEMA_SRC, t2.table_id, budget)
        .await?
        .is_none()
    );
    let c = store.counts();
    assert_eq!(c.begins, c.commits + c.rollbacks);
    Ok(())
  }))
}

#[test]
fn gv5_04_put_table_cleans_old_oid_and_fences_collision() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::without_metering(store.clone())?;
    let budget = TimeoutBudget::empty();
    seed_db_and_schemas(&catalog, budget).await?;

    let oid_1 = FIRST_USER_OID + 1;
    let oid_2 = FIRST_USER_OID + 2;
    let oid_3 = FIRST_USER_OID + 3;
    let t1 = make_table(SCHEMA_SRC, 10, "t1", oid_1, 1);
    let t2 = make_table(SCHEMA_SRC, 11, "t2", oid_2, 1);
    catalog.register_table(&t1, 1, budget).await?;
    catalog.register_table(&t2, 2, budget).await?;

    // Changing t1's pg_oid onto t2's occupied oid_2 must fail with AlreadyExists.
    let mut collide_t1 = t1.clone();
    collide_t1.pg_oid = oid_2;
    collide_t1.table_version = 2;
    let collide_res = catalog
      .put_table_with_ext(&collide_t1, 3, &TableExtList::default(), budget)
      .await;
    assert!(
      matches!(collide_res, Err(Error::Kv(KvErr::AlreadyExists))),
      "put_table changing onto occupied pg_oid must fail with AlreadyExists, got {collide_res:?}"
    );
    assert_eq!(
      catalog
        .lookup_oid(ORG_ID.get(), DB_ID.get(), oid_1, budget)
        .await?,
      Some(oid_value(ORG_ID.get(), DB_ID.get(), SCHEMA_SRC.get(), 10))
    );
    assert_eq!(
      catalog
        .lookup_oid(ORG_ID.get(), DB_ID.get(), oid_2, budget)
        .await?,
      Some(oid_value(ORG_ID.get(), DB_ID.get(), SCHEMA_SRC.get(), 11))
    );

    // Changing t1's pg_oid to free oid_3 must remove old oid_1 and publish oid_3.
    let mut moved_oid_t1 = t1;
    moved_oid_t1.pg_oid = oid_3;
    moved_oid_t1.table_version = 2;
    catalog
      .put_table_with_ext(&moved_oid_t1, 4, &TableExtList::default(), budget)
      .await?;
    assert_eq!(
      catalog
        .lookup_oid(ORG_ID.get(), DB_ID.get(), oid_1, budget)
        .await?,
      None,
      "old pg_oid reverse mapping must be deleted on OID change"
    );
    assert_eq!(
      catalog
        .lookup_oid(ORG_ID.get(), DB_ID.get(), oid_3, budget)
        .await?,
      Some(oid_value(ORG_ID.get(), DB_ID.get(), SCHEMA_SRC.get(), 10))
    );
    let c = store.counts();
    assert_eq!(c.begins, c.commits + c.rollbacks);
    Ok(())
  }))
}

#[test]
fn gv5_04_move_table_bundle_updates_and_fences_oid_and_rolls_back_early_exits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::without_metering(store.clone())?;
    let budget = TimeoutBudget::empty();
    seed_db_and_schemas(&catalog, budget).await?;

    let oid_1 = FIRST_USER_OID + 1;
    let oid_2 = FIRST_USER_OID + 2;
    let oid_3 = FIRST_USER_OID + 3;
    let t1 = make_table(SCHEMA_SRC, 10, "t1", oid_1, 5);
    let t2 = make_table(SCHEMA_SRC, 11, "t2", oid_2, 1);
    catalog.register_table(&t1, 1, budget).await?;
    catalog.register_table(&t2, 2, budget).await?;

    // Moving across schemas with the same pg_oid updates the reverse OID's schema_id.
    let mut t1_dst = t1.clone();
    t1_dst.schema_id = SCHEMA_DST;
    catalog
      .move_table_with_ext(SCHEMA_SRC, &t1_dst, 3, &TableExtList::default(), budget)
      .await?;
    assert_eq!(
      catalog.lookup_oid(ORG_ID.get(), DB_ID.get(), oid_1, budget).await?,
      Some(oid_value(ORG_ID.get(), DB_ID.get(), SCHEMA_DST.get(), 10))
    );

    // Moving back to SCHEMA_SRC while colliding with t2's oid_2 must fail with AlreadyExists.
    let mut t1_collide = t1.clone();
    t1_collide.pg_oid = oid_2;
    let collide_res = catalog
      .move_table_with_ext(SCHEMA_DST, &t1_collide, 4, &TableExtList::default(), budget)
      .await;
    assert!(
      matches!(collide_res, Err(Error::Kv(KvErr::AlreadyExists))),
      "move onto occupied pg_oid must fail with AlreadyExists, got {collide_res:?}"
    );

    // Moving back to SCHEMA_SRC with new oid_3 must delete oid_1 and publish oid_3.
    let mut t1_reoid = t1.clone();
    t1_reoid.pg_oid = oid_3;
    catalog
      .move_table_with_ext(SCHEMA_DST, &t1_reoid, 5, &TableExtList::default(), budget)
      .await?;
    assert_eq!(
      catalog.lookup_oid(ORG_ID.get(), DB_ID.get(), oid_1, budget).await?,
      None
    );
    assert_eq!(
      catalog.lookup_oid(ORG_ID.get(), DB_ID.get(), oid_3, budget).await?,
      Some(oid_value(ORG_ID.get(), DB_ID.get(), SCHEMA_SRC.get(), 10))
    );

    // Early exits in move_table_bundle, delete_table_name_entry, table_exists_by_name,
    // and get_table_by_name must all explicitly roll back their transactions.
    let missing = make_table(SCHEMA_DST, 999, "missing", oid_3 + 1, 1);
    let missing_res = catalog
      .move_table_with_ext(SCHEMA_SRC, &missing, 6, &TableExtList::default(), budget)
      .await;
    assert!(matches!(missing_res, Err(Error::InvalidTable { .. })));

    let mut regressed = t1_dst;
    regressed.table_version = 1;
    let regress_res = catalog
      .move_table_with_ext(SCHEMA_SRC, &regressed, 7, &TableExtList::default(), budget)
      .await;
    assert!(matches!(regress_res, Err(Error::InvalidTable { .. })));

    assert!(
      catalog
        .table_exists_by_name(ORG_ID, DB_ID, SCHEMA_SRC, "t1", budget)
        .await?
    );
    assert!(
      !catalog
        .table_exists_by_name(ORG_ID, DB_ID, SCHEMA_SRC, "no_such", budget)
        .await?
    );
    assert!(
      catalog
        .get_table_by_name(ORG_ID, DB_ID, SCHEMA_SRC, "t1", budget)
        .await?
        .is_some()
    );
    assert!(
      catalog
        .get_table_by_name(ORG_ID, DB_ID, SCHEMA_SRC, "no_such", budget)
        .await?
        .is_none()
    );
    catalog
      .delete_table_name_entry(
        TableKey::new(ORG_ID, DB_ID, SCHEMA_SRC, TableId::new(999)),
        "t1",
        budget,
      )
      .await?;

    // Corrupt name index triggers decode error early exit, which must also roll back.
    let bad_name_key = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_SRC.get(),
      CatalogNameKind::Table,
      "corrupt",
    );
    catalog.put_raw(&bad_name_key, &[1, 2, 3], budget).await?;
    let bad_res = catalog
      .get_table_by_name(ORG_ID, DB_ID, SCHEMA_SRC, "corrupt", budget)
      .await;
    assert!(matches!(bad_res, Err(Error::CorruptValue)));

    // Keep obj_key imported to verify exact object key presence after move.
    assert!(
      catalog
        .get_raw(&obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_SRC.get(), 10), budget)
        .await?
        .is_some()
    );

    let c = store.counts();
    assert_eq!(
      c.begins,
      c.commits + c.rollbacks,
      "every early-exit transaction must commit or explicitly roll back: begins={}, commits={}, rollbacks={}",
      c.begins,
      c.commits,
      c.rollbacks
    );
    Ok(())
  }))
}
