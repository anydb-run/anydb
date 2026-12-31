//! `GV1_03` regression tests for [`KvRelEngine`] CDC commit-order preservation,
//! `(CdcOp::Put, None)` fail-closed handling, and bounded `next_cursor` progression.

use core::cell::RefCell;
use std::{error, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore,
  ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, Handle, HandleLayout, PutMode, RelCdc, RelErr, RelTxn, RowBytes,
  RowKeyAad, RowOp, ShardKey, StaticHandleLayout, TableKind, TableMeta, TableSchema, WritePolicy,
  encode_spi_row, encode_spi_row_with_aad, non_unique_index_key, row_key, static_row_aad_key,
};
use anydb_spi_type::{
  ColId, ColSchema, CommitTs, DatabaseId, DeadlineMs, Epoch, HlcTs, IndexId, KeyspaceId, OrgId,
  OwnedDatum, SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::KvRelEngine;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const GATE_TABLE_ID: TableId = TableId::new(1);
const NONE_TABLE_ID: TableId = TableId::new(6);
const ROW_TABLE_ID: TableId = TableId::new(5000);
const NON_UNIQUE_IDX_ID: IndexId = IndexId::new(2);

const GATE_SCHEMA: TableSchema = TableSchema {
  table_id: GATE_TABLE_ID,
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
  cdc_mode: CdcMode::Gate,
  write_policy: WritePolicy::ControlPlaneOnly,
  hidden_col_li: &[],
};

const NONE_SCHEMA: TableSchema = TableSchema {
  table_id: NONE_TABLE_ID,
  name: "usage_delta",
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
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

#[derive(Clone)]
struct ScriptedCdcKv {
  inner: MemKvStore,
  event_li: Rc<RefCell<Vec<CdcEvent>>>,
  ignore_limit: bool,
  tail_cursor: Option<CdcCursor>,
  tail_has_more: bool,
}

impl ScriptedCdcKv {
  fn new(event_li: Vec<CdcEvent>, ignore_limit: bool) -> Self {
    Self {
      inner: MemKvStore::new(),
      event_li: Rc::new(RefCell::new(event_li)),
      ignore_limit,
      tail_cursor: None,
      tail_has_more: false,
    }
  }

  fn with_tail(mut self, next_cursor: CdcCursor, has_more: bool) -> Self {
    self.tail_cursor = Some(next_cursor);
    self.tail_has_more = has_more;
    self
  }
}

impl KvStore for ScriptedCdcKv {
  type Txn = MemKvTxn;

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
    self.inner.begin(deadline).await
  }
}

impl CdcSource for ScriptedCdcKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    let log = self.event_li.borrow();
    let start = log.partition_point(|ev| ev.cursor() <= after);
    let avail = &log[start..];
    if self.ignore_limit {
      let event_li = avail.to_vec();
      let next_cursor = self
        .tail_cursor
        .or_else(|| event_li.last().map(CdcEvent::cursor))
        .unwrap_or(after);
      return Ok(CdcPage {
        event_li,
        next_cursor,
        has_more: self.tail_has_more,
      });
    }
    let take_cnt = avail.len().min(limit);
    let event_li = avail[..take_cnt].to_vec();
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: avail.len() > take_cnt,
    })
  }
}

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

fn encode_static_gate_row(
  table: TableId,
  shard: &ShardKey,
  handle: &Handle,
  val: u8,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let kv_key = static_row_aad_key(table, shard.as_slice(), handle.as_slice())?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  Ok(encode_spi_row_with_aad(
    &[(ColId::new(1), OwnedDatum::Uint8(u64::from(val)))],
    aad,
  )?)
}

fn row_table_meta() -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: ROW_TABLE_ID,
    name: "account".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "tag", SqlType::Text),
    ],
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn register_schemas<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
  engine.register_static_table(&GATE_SCHEMA);
  engine.register_static_table(&NONE_SCHEMA);
  engine.register_table(static_table_meta(&GATE_SCHEMA));
  engine.register_table(static_table_meta(&NONE_SCHEMA));
  engine.register_table(row_table_meta());
}

struct RowEventSpec {
  commit_ms: u64,
  seq: u32,
  table: TableId,
  shard_id: u64,
  handle_id: i64,
  op: CdcOp,
  val: Option<Vec<u8>>,
}

fn kv_row_event(spec: RowEventSpec) -> Result<CdcEvent, Box<dyn error::Error>> {
  let RowEventSpec {
    commit_ms,
    seq,
    table,
    shard_id,
    handle_id,
    op,
    val,
  } = spec;
  let shard = ShardKey::from_u64(shard_id);
  let handle = Handle::from_i64(handle_id);
  let key = row_key(true, shard.as_slice(), table, handle.as_slice())?;
  Ok(CdcEvent {
    start_ts: HlcTs::new(commit_ms, 0),
    commit_ts: HlcTs::new(commit_ms, 0),
    seq,
    txn_source: 0,
    op,
    key: key.into_vec(),
    val,
  })
}

fn kv_non_unique_index_event(
  commit_ms: u64,
  seq: u32,
  shard_id: u64,
  handle_id: i64,
  op: CdcOp,
  val: Option<Vec<u8>>,
) -> Result<CdcEvent, Box<dyn error::Error>> {
  let shard = ShardKey::from_u64(shard_id);
  let handle = Handle::from_i64(handle_id);
  let key = non_unique_index_key(
    true,
    shard.as_slice(),
    ROW_TABLE_ID,
    NON_UNIQUE_IDX_ID,
    true,
    (b"idx-k", handle.as_slice()),
  )?;
  Ok(CdcEvent {
    start_ts: HlcTs::new(commit_ms, 0),
    commit_ts: HlcTs::new(commit_ms, 0),
    seq,
    txn_source: 0,
    op,
    key: key.into_vec(),
    val,
  })
}

#[test]
fn mixed_gate_and_row_events_preserve_commit_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = KvRelEngine::new(MemKvStore::new());
    register_schemas(&engine);

    let s1 = ShardKey::from_u64(1);
    let s2 = ShardKey::from_u64(2);
    let h1 = Handle::from_i64(101);
    let h2 = Handle::from_i64(102);
    let h3 = Handle::from_i64(103);

    let row1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("r1".into())),
    ])?;
    let row2 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("r2".into())),
    ])?;
    let row3 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("r3".into())),
    ])?;
    let g1_v1 = encode_static_gate_row(GATE_TABLE_ID, &s1, &h1, 1)?;
    let g1_v2 = encode_static_gate_row(GATE_TABLE_ID, &s1, &h1, 11)?;
    let g2_v1 = encode_static_gate_row(GATE_TABLE_ID, &s2, &h2, 2)?;
    let g1_v2_none = encode_static_gate_row(NONE_TABLE_ID, &s1, &h1, 11)?;

    // Commit sequence: R1 -> G1(v1) -> R2 -> G2(v1) -> G1(v2) -> None -> R3.
    let mut t1 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, ROW_TABLE_ID)
      .await?;
    t1.put(
      ROW_TABLE_ID,
      &s1,
      RowBytes::new(h1.as_slice(), &row1),
      PutMode::Insert,
    )
    .await?;
    t1.commit().await?;

    let mut t2 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, GATE_TABLE_ID)
      .await?;
    t2.put(
      GATE_TABLE_ID,
      &s1,
      RowBytes::new(h1.as_slice(), &g1_v1),
      PutMode::Insert,
    )
    .await?;
    t2.commit().await?;

    let mut t3 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, ROW_TABLE_ID)
      .await?;
    t3.put(
      ROW_TABLE_ID,
      &s1,
      RowBytes::new(h2.as_slice(), &row2),
      PutMode::Insert,
    )
    .await?;
    t3.commit().await?;

    let mut t4 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, GATE_TABLE_ID)
      .await?;
    t4.put(
      GATE_TABLE_ID,
      &s2,
      RowBytes::new(h2.as_slice(), &g2_v1),
      PutMode::Insert,
    )
    .await?;
    t4.commit().await?;

    let mut t5 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, GATE_TABLE_ID)
      .await?;
    t5.put(
      GATE_TABLE_ID,
      &s1,
      RowBytes::new(h1.as_slice(), &g1_v2),
      PutMode::Update,
    )
    .await?;
    t5.put(
      NONE_TABLE_ID,
      &s1,
      RowBytes::new(h1.as_slice(), &g1_v2_none),
      PutMode::Insert,
    )
    .await?;
    t5.commit().await?;

    let mut t6 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, ROW_TABLE_ID)
      .await?;
    t6.put(
      ROW_TABLE_ID,
      &s1,
      RowBytes::new(h3.as_slice(), &row3),
      PutMode::Insert,
    )
    .await?;
    t6.commit().await?;

    let mut buf = CdcBuf::new();
    let cnt = engine.poll_into(CdcCursor::ZERO, 16, &mut buf).await?;
    assert_eq!(cnt, 5);
    assert!(!buf.has_more());

    let observed: Vec<(TableId, Vec<u8>, Vec<u8>)> = buf
      .row_iter()
      .map(|ev| match ev.op {
        RowOp::Put(val) => (ev.table, ev.handle.to_vec(), val.to_vec()),
        RowOp::Delete => unreachable!("unexpected delete"),
      })
      .collect();
    assert_eq!(
      observed,
      vec![
        (ROW_TABLE_ID, h1.as_slice().to_vec(), row1),
        (ROW_TABLE_ID, h2.as_slice().to_vec(), row2),
        (GATE_TABLE_ID, h2.as_slice().to_vec(), g2_v1),
        (GATE_TABLE_ID, h1.as_slice().to_vec(), g1_v2),
        (ROW_TABLE_ID, h3.as_slice().to_vec(), row3),
      ]
    );
    Ok(())
  }))
}

#[test]
fn empty_payload_put_preserved_and_missing_val_put_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Empty payload Put (Some(vec![])) must stay RowOp::Put(&[]) on Row, Gate, and Index.
    let valid_events = vec![
      kv_row_event(RowEventSpec {
        commit_ms: 10,
        seq: 1,
        table: ROW_TABLE_ID,
        shard_id: 1,
        handle_id: 1,
        op: CdcOp::Put,
        val: Some(Vec::new()),
      })?,
      kv_row_event(RowEventSpec {
        commit_ms: 11,
        seq: 1,
        table: GATE_TABLE_ID,
        shard_id: 2,
        handle_id: 2,
        op: CdcOp::Put,
        val: Some(Vec::new()),
      })?,
      kv_non_unique_index_event(12, 1, 1, 1, CdcOp::Put, Some(Vec::new()))?,
    ];
    let valid_engine = KvRelEngine::new(ScriptedCdcKv::new(valid_events, false));
    register_schemas(&valid_engine);

    let mut buf = CdcBuf::new();
    let cnt = valid_engine
      .poll_into(CdcCursor::ZERO, 16, &mut buf)
      .await?;
    assert_eq!(cnt, 3);
    let batch = buf.as_batch();
    assert_eq!(batch.row_li.len(), 2);
    assert_eq!(batch.row_li[0].table, ROW_TABLE_ID);
    assert_eq!(batch.row_li[0].op, RowOp::Put(&[]));
    assert_eq!(batch.row_li[1].table, GATE_TABLE_ID);
    assert_eq!(batch.row_li[1].op, RowOp::Put(&[]));
    assert_eq!(batch.index_li.len(), 1);
    assert_eq!(batch.index_li[0].op, RowOp::Put(&[]));

    // 2. (CdcOp::Put, None) must fail closed on Row, Gate (even before a later Put), and Index.
    for bad_ev in [
      kv_row_event(RowEventSpec {
        commit_ms: 20,
        seq: 1,
        table: ROW_TABLE_ID,
        shard_id: 1,
        handle_id: 1,
        op: CdcOp::Put,
        val: None,
      })?,
      kv_row_event(RowEventSpec {
        commit_ms: 21,
        seq: 1,
        table: GATE_TABLE_ID,
        shard_id: 1,
        handle_id: 1,
        op: CdcOp::Put,
        val: None,
      })?,
      kv_non_unique_index_event(22, 1, 1, 1, CdcOp::Put, None)?,
    ] {
      let mut events = vec![bad_ev];
      if events[0].commit_ts.physical_ms == 21 {
        events.push(kv_row_event(RowEventSpec {
          commit_ms: 21,
          seq: 2,
          table: GATE_TABLE_ID,
          shard_id: 1,
          handle_id: 1,
          op: CdcOp::Put,
          val: Some(b"later".to_vec()),
        })?);
      }
      let bad_engine = KvRelEngine::new(ScriptedCdcKv::new(events, false));
      register_schemas(&bad_engine);

      buf.set_next_cursor(CdcCursor::new(HlcTs::new(99, 0), 1));
      let err = bad_engine
        .poll_into(CdcCursor::ZERO, 16, &mut buf)
        .await
        .expect_err("Put with val=None must fail closed instead of converting to Delete");
      assert!(matches!(err, RelErr::Internal(_)));
      assert!(buf.is_empty());
      assert_eq!(buf.next_cursor(), CdcCursor::ZERO);
    }
    Ok(())
  }))
}

#[test]
fn early_break_stops_next_cursor_at_last_delivered_event() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Backend ignores limit=2 and returns all 6 events at once with tail_cursor at ts=60.
    let e1 = kv_row_event(RowEventSpec {
      commit_ms: 10,
      seq: 1,
      table: GATE_TABLE_ID,
      shard_id: 1,
      handle_id: 1,
      op: CdcOp::Put,
      val: Some(b"g1_v1".to_vec()),
    })?;
    let e2 = kv_row_event(RowEventSpec {
      commit_ms: 20,
      seq: 1,
      table: ROW_TABLE_ID,
      shard_id: 1,
      handle_id: 10,
      op: CdcOp::Put,
      val: Some(b"r1".to_vec()),
    })?;
    let e3 = kv_row_event(RowEventSpec {
      commit_ms: 30,
      seq: 1,
      table: GATE_TABLE_ID,
      shard_id: 1,
      handle_id: 1,
      op: CdcOp::Put,
      val: Some(b"g1_v2".to_vec()),
    })?;
    let e4 = kv_row_event(RowEventSpec {
      commit_ms: 40,
      seq: 1,
      table: ROW_TABLE_ID,
      shard_id: 1,
      handle_id: 20,
      op: CdcOp::Put,
      val: Some(b"r2".to_vec()),
    })?;
    let e5 = kv_row_event(RowEventSpec {
      commit_ms: 50,
      seq: 1,
      table: GATE_TABLE_ID,
      shard_id: 2,
      handle_id: 2,
      op: CdcOp::Put,
      val: Some(b"g2_v1".to_vec()),
    })?;
    let e6 = kv_row_event(RowEventSpec {
      commit_ms: 60,
      seq: 1,
      table: ROW_TABLE_ID,
      shard_id: 1,
      handle_id: 30,
      op: CdcOp::Put,
      val: Some(b"r3".to_vec()),
    })?;
    let tail_cursor = e6.cursor();

    let kv = ScriptedCdcKv::new(
      vec![
        e1.clone(),
        e2.clone(),
        e3.clone(),
        e4.clone(),
        e5.clone(),
        e6.clone(),
      ],
      true,
    )
    .with_tail(tail_cursor, false);
    let engine = KvRelEngine::new(kv);
    register_schemas(&engine);

    let mut buf = CdcBuf::new();

    // Poll 1 (limit=2): consumes e1 (G1), e2 (R1), collapses e3 (G1_v2), breaks before e4 (R2).
    let n1 = engine.poll_into(CdcCursor::ZERO, 2, &mut buf).await?;
    assert_eq!(n1, 2);
    assert!(buf.has_more());
    assert_eq!(buf.next_cursor(), e3.cursor());
    assert_eq!(buf.commit_ts(), CommitTs::new(e3.commit_ts));
    let p1: Vec<&[u8]> = buf
      .row_iter()
      .map(|ev| match ev.op {
        RowOp::Put(val) => val,
        RowOp::Delete => unreachable!("unexpected delete"),
      })
      .collect();
    assert_eq!(p1, vec![b"r1".as_slice(), b"g1_v2".as_slice()]);

    // Poll 2 (limit=2): consumes e4 (R2), e5 (G2), breaks before e6 (R3).
    let n2 = engine.poll_into(buf.next_cursor(), 2, &mut buf).await?;
    assert_eq!(n2, 2);
    assert!(buf.has_more());
    assert_eq!(buf.next_cursor(), e5.cursor());
    assert_eq!(buf.commit_ts(), CommitTs::new(e5.commit_ts));
    let p2: Vec<&[u8]> = buf
      .row_iter()
      .map(|ev| match ev.op {
        RowOp::Put(val) => val,
        RowOp::Delete => unreachable!("unexpected delete"),
      })
      .collect();
    assert_eq!(p2, vec![b"r2".as_slice(), b"g2_v1".as_slice()]);

    // Poll 3 (limit=2): consumes remaining e6 (R3), finishes without early break.
    let n3 = engine.poll_into(buf.next_cursor(), 2, &mut buf).await?;
    assert_eq!(n3, 1);
    assert!(!buf.has_more());
    assert_eq!(buf.next_cursor(), tail_cursor);
    let p3: Vec<&[u8]> = buf
      .row_iter()
      .map(|ev| match ev.op {
        RowOp::Put(val) => val,
        RowOp::Delete => unreachable!("unexpected delete"),
      })
      .collect();
    assert_eq!(p3, vec![b"r3".as_slice()]);

    // Zero-limit boundary leaves cursor untouched.
    let saved = buf.next_cursor();
    assert_eq!(engine.poll_into(saved, 0, &mut buf).await?, 0);
    assert_eq!(buf.next_cursor(), saved);
    assert!(!buf.has_more());
    Ok(())
  }))
}
