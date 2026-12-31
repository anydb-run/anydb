//! Regression tests ensuring [`KvRelEngine::poll_into`] skips foreign-engine
//! keys sharing the KV CDC stream while still failing closed on corrupt keys
//! belonging to owned registered R03 tables.

use std::error;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore,
  ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, Handle, RelCdc, RelErr, RowOp, ShardKey, StaticHandleLayout,
  TableKind, TableMeta, TableSchema, WritePolicy, row_key,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, DeadlineMs, Epoch, HlcTs, IndexId, OrgId, SchemaId, SchemaVer,
  SqlType, TableId,
};
use anydb_store::KvRelEngine;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const COLOCATED_TABLE_ID: TableId = TableId::new(1);
const UNREGISTERED_PG_TABLE_ID: TableId = TableId::new(9999);
const FOREIGN_INDEX_ID: IndexId = IndexId::new(1);

const COLOCATED_SCHEMA: TableSchema = TableSchema {
  table_id: COLOCATED_TABLE_ID,
  name: "tenant",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: &[ColSchema::new(
    ColId::new(1),
    "tenant_id",
    SqlType::Uint8,
    true,
  )],
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlPlaneOnly,
  hidden_col_li: &[],
};

fn static_table_meta(schema: &TableSchema) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: schema.table_id,
    name: schema.name.into(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    column_li: schema
      .col_li
      .iter()
      .map(|c| ColumnMeta::new(c.col_id, c.name, c.ty))
      .collect(),
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn register_colocated<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
  engine.register_static_table(&COLOCATED_SCHEMA);
  engine.register_table(static_table_meta(&COLOCATED_SCHEMA));
}

#[derive(Clone)]
struct ScriptedCdcKv {
  inner: MemKvStore,
  event_li: Vec<CdcEvent>,
  next_cursor: CdcCursor,
  has_more: bool,
}

impl ScriptedCdcKv {
  fn new(event_li: Vec<CdcEvent>, next_cursor: CdcCursor, has_more: bool) -> Self {
    Self {
      inner: MemKvStore::new(),
      event_li,
      next_cursor,
      has_more,
    }
  }
}

impl KvStore for ScriptedCdcKv {
  type Txn = MemKvTxn;

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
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

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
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
}

impl CdcSource for ScriptedCdcKv {
  async fn poll_cdc(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    Ok(CdcPage {
      event_li: self.event_li.clone(),
      next_cursor: self.next_cursor,
      has_more: self.has_more,
    })
  }
}

fn pg_index_key(table_id: TableId, index_id: IndexId) -> Vec<u8> {
  let mut key = Vec::with_capacity(22);
  key.push(b't');
  key.extend_from_slice(&table_id.get().to_be_bytes());
  key.push(b'i');
  key.extend_from_slice(&index_id.get().to_be_bytes());
  key.extend_from_slice(b"\x04\x00\x00\x01");
  key
}

fn make_event(ts_ms: u64, seq: u32, key: Vec<u8>, val: Option<Vec<u8>>) -> CdcEvent {
  CdcEvent {
    start_ts: HlcTs::new(ts_ms, 0),
    commit_ts: HlcTs::new(ts_ms, 0),
    seq,
    txn_source: 0,
    op: if val.is_some() {
      CdcOp::Put
    } else {
      CdcOp::Delete
    },
    key,
    val,
  }
}

#[test]
fn poll_into_skips_foreign_keys_and_advances_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let tail = CdcCursor::new(HlcTs::new(20, 0), 1);
    let foreign_only = vec![
      make_event(
        10,
        1,
        pg_index_key(UNREGISTERED_PG_TABLE_ID, FOREIGN_INDEX_ID),
        Some(b"pg-idx".to_vec()),
      ),
      make_event(
        11,
        1,
        {
          let mut key = vec![b't'];
          key.extend_from_slice(&COLOCATED_TABLE_ID.get().to_be_bytes());
          key.push(b'x');
          key.extend_from_slice(b"catalog-meta");
          key
        },
        Some(b"pg-cat".to_vec()),
      ),
    ];
    let engine = KvRelEngine::new(ScriptedCdcKv::new(foreign_only, tail, true));
    register_colocated(&engine);

    let mut buf = CdcBuf::new();
    let count = engine.poll_into(CdcCursor::ZERO, 16, &mut buf).await?;
    assert_eq!(count, 0);
    assert_eq!(buf.next_cursor(), tail);
    assert!(buf.has_more());
    Ok(())
  }))
}

#[test]
fn poll_into_delivers_owned_event_alongside_foreign_keys_and_rejects_corrupt_owned() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let shard = ShardKey::from_u64(42);
    let owned_key = row_key(
      true,
      shard.as_slice(),
      COLOCATED_TABLE_ID,
      Handle::from_i64(7).as_slice(),
    )?;
    let tail = CdcCursor::new(HlcTs::new(30, 0), 1);
    let mixed = vec![
      make_event(
        10,
        1,
        pg_index_key(UNREGISTERED_PG_TABLE_ID, FOREIGN_INDEX_ID),
        Some(b"pg-idx".to_vec()),
      ),
      make_event(
        11,
        1,
        {
          let mut key = vec![b't'];
          key.extend_from_slice(&COLOCATED_TABLE_ID.get().to_be_bytes());
          key.push(b'x');
          key.extend_from_slice(b"same-id-pg");
          key
        },
        Some(b"pg-cat".to_vec()),
      ),
      make_event(12, 1, owned_key.to_vec(), Some(b"r03-row".to_vec())),
    ];
    let engine = KvRelEngine::new(ScriptedCdcKv::new(mixed, tail, false));
    register_colocated(&engine);

    let mut buf = CdcBuf::new();
    let count = engine.poll_into(CdcCursor::ZERO, 16, &mut buf).await?;
    assert_eq!(count, 1);
    let batch = buf.as_batch();
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0].table, COLOCATED_TABLE_ID);
    assert_eq!(batch.row_li[0].op, RowOp::Put(b"r03-row"));
    assert_eq!(buf.next_cursor(), tail);
    assert!(!buf.has_more());

    let mut corrupt_owned = vec![b's', shard.as_slice().len() as u8];
    corrupt_owned.extend_from_slice(shard.as_slice());
    corrupt_owned.extend_from_slice(&COLOCATED_TABLE_ID.get().to_be_bytes());
    corrupt_owned.push(b'i');
    corrupt_owned.extend_from_slice(&FOREIGN_INDEX_ID.get().to_be_bytes());
    corrupt_owned.extend_from_slice(b"\x04\x00\x00\x01");
    let corrupt_engine = KvRelEngine::new(ScriptedCdcKv::new(
      vec![make_event(20, 1, corrupt_owned, Some(b"bad".to_vec()))],
      tail,
      false,
    ));
    register_colocated(&corrupt_engine);
    let err = corrupt_engine
      .poll_into(CdcCursor::ZERO, 16, &mut buf)
      .await
      .expect_err("corrupt key owned by registered R03 table must fail closed");
    assert!(matches!(err, RelErr::Internal(_)));
    Ok(())
  }))
}
