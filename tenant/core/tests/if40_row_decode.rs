//! Regression tests for IF40: zero per-row Scratch allocation and scan reuse.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::alloc::System;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, PrincipalPgRow, TENANT_SCHEMA, TenantRow, TriggerRuleRecord,
  UsageDeltaRow,
};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, PutMode, RelKey, RelRow, RelScan, RelTxn, RowBatch, RowBuilder, RowBytes,
  RowRange, ShardKey, TableMeta, TableSchema, decode_static_row_with,
};
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;

struct CountingAlloc;

thread_local! {
  static TRACKING: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

// SAFETY: `CountingAlloc` delegates every `alloc` and `dealloc` directly to `std::alloc::System`
// with identical layouts and only increments a thread-local integer counter.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    TRACKING.with(|on| {
      if on.get() {
        ALLOC_CNT.with(|c| c.set(c.get().saturating_add(1)));
      }
    });
    // SAFETY: Caller satisfies `GlobalAlloc::alloc` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller passes `ptr` and `layout` originally allocated by `System`.
    unsafe { System.dealloc(ptr, layout) }
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, col.name, col.ty);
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
    org_id: anydb_spi_type::OrgId::new(0),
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

fn sample_usage_row(idx: u64) -> UsageDeltaRow {
  UsageDeltaRow {
    tenant_id: 7,
    subject_kind: 1,
    subject_id: idx,
    engine_id: 2,
    hour_ts: 1_700_000_000 + idx,
    obj_cnt: idx as i64,
    byte_cnt: (idx * 64) as i64,
    req_cnt: idx * 3,
    in_byte: idx * 128,
    out_byte: idx * 256,
    sealed: idx.is_multiple_of(2),
  }
}

#[test]
fn if40_ten_thousand_fixed_width_non_null_rows_zero_decode_allocs() {
  const ROW_CNT: u64 = 10_000;
  let mut raw_li = Vec::with_capacity(ROW_CNT as usize);
  for idx in 0..ROW_CNT {
    let row = sample_usage_row(idx);
    let mut buf = Vec::new();
    row
      .encode(&mut RowBuilder::new(&mut buf))
      .expect("encode usage row");
    raw_li.push(buf);
  }

  let mut scratch = RowScratch::new();
  let first = decode_static_row_with::<UsageDeltaRow>(&raw_li[0], &mut scratch).expect("warmup");
  assert_eq!(first, sample_usage_row(0));
  let cap_after_warmup = scratch.capacity();

  ALLOC_CNT.with(|c| c.set(0));
  TRACKING.with(|on| on.set(true));
  for (idx, raw) in raw_li.iter().enumerate() {
    let decoded = decode_static_row_with::<UsageDeltaRow>(raw, &mut scratch).expect("decode");
    assert_eq!(decoded.subject_id, idx as u64);
    assert_eq!(scratch.capacity(), cap_after_warmup);
  }
  TRACKING.with(|on| on.set(false));
  let decode_allocs = ALLOC_CNT.with(Cell::get);
  assert_eq!(
    decode_allocs, 0,
    "10k fixed-width non-null static row decodes must perform 0 heap allocations"
  );

  // Also verify multi-page KV scan with hoisted RowScratch retains constant scratch capacity.
  block_on(async {
    let store = MemKvStore::new();
    let rel = KvRelEngine::new(store);
    for schema in CONTROL_PLANE_SCHEMA_LI {
      rel.register_static_table(schema);
      rel.register_table(schema_to_table_meta(schema));
    }
    let tid = TenantId::new(7).expect("tid");
    let mut wtxn = rel
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        UsageDeltaRow::TABLE,
      )
      .await
      .expect("begin write");
    for (idx, raw) in raw_li.iter().enumerate() {
      let row = sample_usage_row(idx as u64);
      let key = row.key();
      wtxn
        .put(
          UsageDeltaRow::TABLE,
          &key.shard_key(),
          RowBytes::new(key.to_handle().as_slice(), raw),
          PutMode::Insert,
        )
        .await
        .expect("put");
    }
    wtxn.commit().await.expect("commit");

    let rtxn = rel
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        UsageDeltaRow::TABLE,
      )
      .await
      .expect("begin scan");
    let mut scan = rtxn
      .scan(
        UsageDeltaRow::TABLE,
        &RowRange::all_in_shard(ShardKey::from_u64(tid.get()), usize::MAX),
      )
      .await
      .expect("scan");
    let mut batch = RowBatch::new();
    let mut scan_scratch = RowScratch::new();
    let mut seen = 0usize;
    let mut scan_cap = None;
    while scan.next_batch(&mut batch, 1024).await.expect("next_batch") > 0 {
      for raw in batch.iter() {
        let decoded =
          decode_static_row_with::<UsageDeltaRow>(raw.val, &mut scan_scratch).expect("scan decode");
        assert_eq!(decoded.tenant_id, 7);
        seen += 1;
        if let Some(cap) = scan_cap {
          assert_eq!(scan_scratch.capacity(), cap);
        } else {
          scan_cap = Some(scan_scratch.capacity());
        }
      }
    }
    drop(scan);
    rtxn.rollback().await.expect("rollback");
    assert_eq!(seen, ROW_CNT as usize);
  });
}

#[test]
fn if40_reused_scratch_preserves_corrupt_null_and_varlen_decoding() {
  let tenant_null = TenantRow {
    tenant_id: 10,
    parent_id: 1,
    depth: 1,
    ancestor_path: vec![1, 10],
    name: String::from("null-slug"),
    route_slug: None,
    suspended: false,
    require_tls: true,
    quota_exceeded: false,
    engine_mask: 0b11,
    timeout_ceiling: 30_000,
    child_limit: 5,
    resource_limit: 10,
    epoch: 1,
    has_local_rule_mask: 0,
    has_subtree_sys_rule: false,
    created_ms: 100,
    updated_ms: 100,
  };
  let tenant_varlen = TenantRow {
    tenant_id: 11,
    route_slug: Some(String::from("acme-tenant-slug-very-long")),
    ancestor_path: vec![1, 10, 11],
    name: String::from("with-slug"),
    ..tenant_null.clone()
  };
  let pg_null = PrincipalPgRow {
    principal_id: 2,
    tenant_id: 10,
    pg_oid: 100,
    can_login: true,
    superuser: false,
    can_create_db: true,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
  };
  let rule_varlen = TriggerRuleRecord {
    rule_id: 9,
    tenant_id: 10,
    scope: 0,
    engine_mask: 1,
    source_prefix: String::from("pg/very/long/source/prefix/*#insert"),
    event_mask: 0,
    target_path: String::from("worker/deep/module/path"),
    max_depth: 4,
    timeout_ms: 5000,
    max_attempts: 3,
    base_backoff_ms: 100,
    enabled: true,
    created_ms: 555,
  };

  let mut raw_tn = Vec::new();
  tenant_null
    .encode(&mut RowBuilder::new(&mut raw_tn))
    .expect("encode tn");
  let mut raw_tv = Vec::new();
  tenant_varlen
    .encode(&mut RowBuilder::new(&mut raw_tv))
    .expect("encode tv");
  let mut raw_pg = Vec::new();
  pg_null
    .encode(&mut RowBuilder::new(&mut raw_pg))
    .expect("encode pg");
  let mut raw_rule = Vec::new();
  rule_varlen
    .encode(&mut RowBuilder::new(&mut raw_rule))
    .expect("encode rule");

  let mut reused = RowScratch::new();
  assert_eq!(
    decode_static_row_with::<TenantRow>(&raw_tv, &mut reused).expect("tv"),
    tenant_varlen
  );
  assert_eq!(
    decode_static_row_with::<TenantRow>(&raw_tn, &mut reused).expect("tn"),
    tenant_null
  );
  assert_eq!(
    decode_static_row_with::<TriggerRuleRecord>(&raw_rule, &mut reused).expect("rule"),
    rule_varlen
  );
  assert_eq!(
    decode_static_row_with::<PrincipalPgRow>(&raw_pg, &mut reused).expect("pg"),
    pg_null
  );

  // Corrupt payloads fail identically on reused scratch and do not poison subsequent decodes.
  let truncated = &raw_tv[..raw_tv.len() - 3];
  let mut trailing = raw_tn.clone();
  trailing.push(0xAA);
  for bad in [b"".as_slice(), b"BAD!", truncated, &trailing] {
    let mut fresh = RowScratch::new();
    let fresh_err =
      decode_static_row_with::<TenantRow>(bad, &mut fresh).expect_err("fresh corrupt");
    let reused_err =
      decode_static_row_with::<TenantRow>(bad, &mut reused).expect_err("reused corrupt");
    assert_eq!(fresh_err, reused_err);
  }
  assert_eq!(
    decode_static_row_with::<TenantRow>(&raw_tn, &mut reused).expect("recover after corrupt"),
    tenant_null
  );
  let _ = TENANT_SCHEMA.table_id;
}
