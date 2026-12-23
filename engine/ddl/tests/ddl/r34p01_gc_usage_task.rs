//! r34p01: paged GC storage-accounting tasks accumulate raw byte deductions.

use std::borrow::Cow;

use anydb_base::TimeoutBudget;
use anydb_catalog::{gc_task_key, gc_task_prefix};
use anydb_ddl::{GcQueue, GcTask, GcTaskCtx, table_range};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow, UsageDeltaRowKey};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelKey, RelRow, RelTable, SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, EngineId, OrgId, RowCodec, RowRef, RowScratch, SchemaId, SchemaVer};
use anydb_store::KvRelTable;
use hio::MockRuntime;
use ordkey::prefix_end;

use super::common::{TestCluster, TestResult, abort_token, advance_gc, backend, drained};

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

#[test]
fn usage_task_roundtrips_subranges_and_sign() -> TestResult {
  let phys = 1024;
  let mut task = GcTask::usage(GcTaskCtx {
    task_id: 7,
    org_id: 3,
    drop_start_ts: 11,
    phys_table_id: phys,
    db_id: 19,
    at_hour: 2_001,
    adding: false,
    range_li: vec![(table_range(phys).0, table_range(phys).1)],
  });
  task.drop_ts = 10;
  let decoded = GcTask::decode(&task.encode()?)?;
  assert_eq!(decoded, task);
  Ok(())
}

#[test]
fn usage_task_pages_across_drains_and_emits_negative_storage_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (table_start, _) = table_range(4096);
    let mut begin = table_start.clone();
    begin.extend_from_slice(b"a");
    let mut end = table_start;
    end.extend_from_slice(b"z");
    let mut write_li = Vec::with_capacity(1_501);
    let mut expected_byte = 0_u64;
    for id in 0..1_500_u32 {
      let mut key = begin.clone();
      key.extend_from_slice(&id.to_be_bytes());
      expected_byte = expected_byte.saturating_add(
        u64::try_from(key.len())
          .unwrap_or(u64::MAX)
          .saturating_add(3),
      );
      write_li.push((codec.pack_key(&key), Some(vec![1_u8; 3])));
    }
    cluster.commit_write(write_li).await?;
    let scan_ts = cluster.tso_one().await?;
    let task_hour = scan_ts / 3_600_000;
    let mut task = GcTask::usage(GcTaskCtx {
      task_id: 9,
      org_id: 5,
      drop_start_ts: 11,
      phys_table_id: 4096,
      db_id: 7,
      at_hour: task_hour,
      adding: false,
      range_li: vec![(begin, end)],
    });
    task.drop_start_ts = scan_ts.saturating_add(1);
    task.drop_ts = 1_000;
    GcQueue::new().persist(&codec, &kv, &task, budget).await?;
    let mut queue = GcQueue::new();
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    let task_key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    assert!(kv.get(&task_key, None, None).await?.is_none());
    let usage_key = UsageDeltaRowKey {
      tenant_id: 5,
      subject_kind: 2,
      subject_id: 7,
      engine_id: EngineId::PG.get(),
      hour_ts: task_hour,
    };
    let tbl = KvRelTable::new(schema_to_table_meta(&USAGE_DELTA_SCHEMA));
    let expected_key = tbl
      .row_key(&usage_key.shard_key(), &usage_key.to_handle())
      .into_vec();
    let usage_prefix = expected_key.clone();
    let usage_end = prefix_end(&usage_prefix).ok_or("usage prefix has no successor")?;
    let pair_li = kv
      .scan(&KeyRange::forward(usage_prefix, usage_end, 16), None, None)
      .await?;
    assert_eq!(pair_li.len(), 1);
    assert_eq!(pair_li[0].key, expected_key);
    let mut scratch = RowScratch::new();
    let decoded = SpiRowCodec
      .decode_row(&[], &pair_li[0].val, &[], &mut scratch)
      .map_err(|e| format!("decode row: {e}"))?;
    let col_ids: Vec<_> = decoded.iter().map(|(cid, _)| cid).collect();
    let datums: Vec<_> = decoded.iter().map(|(_, d)| d).collect();
    let row = UsageDeltaRow::decode(&RowRef::new(&col_ids, &datums))
      .map_err(|e| format!("decode usage delta: {e}"))?;
    assert_eq!(row.tenant_id, 5);
    assert_eq!(row.subject_kind, 2);
    assert_eq!(row.subject_id, 7);
    assert_eq!(row.engine_id, EngineId::PG.get());
    assert_eq!(row.hour_ts, task_hour);
    assert_eq!(row.byte_cnt, -i64::try_from(expected_byte).unwrap_or(i64::MAX));
    let task_prefix = gc_task_prefix();
    let task_end = prefix_end(&task_prefix).ok_or("GC task prefix has no successor")?;
    let task_pair_li = kv
      .scan(&KeyRange::forward(task_prefix, task_end, 16), None, None)
      .await?;
    assert!(
      task_pair_li.is_empty(),
      "retired usage task must clear its page sequence progress row"
    );
    Ok(())
  })
}
