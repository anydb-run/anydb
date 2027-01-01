//! Regression tests for fail-closed catalog error propagation and O(N) FK/index caching.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, FkAction, FkMatch, ForeignKeyMeta,
  IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_pg_sysview::{
  ANYDB_SCHEMA_ID, Error, Lookup, MetaSource, SessionAuth, SnapshotSource, SysContext, SysFuncEval,
  VirtualSysTableScan, relation_in,
};
use anydb_plan::{ForeignKey, SchemaMeta, TableSnapshot, ViewColumn, ViewMeta};
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

#[path = "common/probe_oid.rs"]
mod probe_oid;

use probe_oid::ProbeSource;

fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(text)
}

fn db_meta(id: u64, name: &str) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: id as u32,
    db_id: DatabaseId::new(id),
    owner_role_id: RoleId::new(1),
    name: hip(name),
    datlocale: hip("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: hip("C"),
    ctype: hip("C"),
    timeout_ceiling: Default::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

fn schema_meta(db: u64, id: u64) -> SchemaMeta {
  SchemaMeta {
    schema_id: SchemaId::new(id),
    db_id: DatabaseId::new(db),
    name: hip("public"),
    owner_role_id: RoleId::new(1),
  }
}

fn session_ctx() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  SysContext::new(session, 1_700_000_000, 4242)
}

fn base_table(table_id: u64, pg_oid: u32, name: &str) -> TableMeta {
  let mut id_col = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id_col.not_null = true;
  let val_col = ColumnMeta::new(ColId::new(2), "val", SqlType::Text);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: hip(name),
    pg_oid,
    phys_table_id: 1_000 + table_id as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id_col, val_col],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn assert_scan_fails_closed(source: &SnapshotSource, ctx: &SysContext, rel: &str, lookup: Lookup) {
  let spec = relation_in("pg_catalog", rel).expect(rel);
  let mut scan = VirtualSysTableScan::new(spec, source, ctx, lookup.clone());
  let rows = scan.collect();
  assert!(
    rows.is_empty(),
    "{rel} must not emit partial corrupt rows on initial failure"
  );
  assert!(
    scan.error().is_some(),
    "{rel} must record error on VirtualSysTableScan"
  );

  let mut owned = VirtualSysTableScan::open_owned(spec, source.clone(), ctx.clone(), lookup);
  assert!(
    owned.next_chunk(16).is_err(),
    "{rel} must propagate error via OwnedVirtualSysTableScan"
  );
}

#[test]
fn corrupt_index_pred_and_def_fail_closed() {
  let mut meta = base_table(1, 20_001, "items");
  let mut bad_idx = IndexMeta::new(
    IndexId::new(1),
    "items_bad_idx",
    20_002,
    vec![ColId::new(1)],
  );
  // Invalid UTF-8 triggers Error::InvalidExpression in both index_expr_text and pg_get_indexdef.
  bad_idx.pred_raw = Some(vec![0xFF, 0xFE, 0xFD]);
  meta.index_li.push(bad_idx);

  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb")],
    vec![schema_meta(1, 1)],
    vec![TableSnapshot::from_meta(meta)],
    Vec::new(),
    Vec::new(),
  );
  let ctx = session_ctx();

  assert_scan_fails_closed(&source, &ctx, "pg_index", Lookup::none());
  assert_scan_fails_closed(&source, &ctx, "pg_index", Lookup::by_oid(20_002));
  assert_scan_fails_closed(&source, &ctx, "pg_index", Lookup::by_attrelid(20_001));
  assert_scan_fails_closed(&source, &ctx, "pg_indexes", Lookup::none());
  assert_scan_fails_closed(&source, &ctx, "pg_indexes", Lookup::by_attrelid(20_001));
}

#[test]
fn corrupt_constraint_col_id_overflow_fails_closed() {
  let mut meta = base_table(1, 20_001, "items");
  meta.constraint_li.push(ConstraintMeta {
    name: hip("items_bad_con"),
    pg_oid: NonZeroU32::new(20_010).expect("nz"),
    kind: ConstraintKind::Unique,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    // Exceeds i16::MAX, so int2_array_datum must fail closed instead of truncating or emitting NULL.
    col_li: vec![ColId::new(40_000)],
    expr_raw: None,
  });

  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb")],
    vec![schema_meta(1, 1)],
    vec![TableSnapshot::from_meta(meta)],
    Vec::new(),
    Vec::new(),
  );
  let ctx = session_ctx();

  assert_scan_fails_closed(&source, &ctx, "pg_constraint", Lookup::none());
  assert_scan_fails_closed(&source, &ctx, "pg_constraint", Lookup::by_oid(20_010));
}

#[test]
fn missing_view_definition_fails_closed_for_user_views_only() {
  let user_view = ViewMeta {
    view_id: 30_001,
    schema_id: SchemaId::new(1),
    name: hip("broken_view"),
    col_li: vec![ViewColumn {
      name: hip("id"),
      sql_type: SqlType::Int8,
      nullable: true,
    }],
  };
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb")],
    vec![schema_meta(1, 1)],
    vec![TableSnapshot::from_meta(base_table(1, 20_001, "orders"))],
    vec![user_view],
    Vec::new(),
  );
  let ctx = session_ctx();

  for (schema, rel) in [
    ("pg_catalog", "pg_views"),
    ("pg_catalog", "pg_matviews"),
    ("information_schema", "views"),
  ] {
    let spec = relation_in(schema, rel).expect(rel);
    let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
    assert!(scan.collect().is_empty(), "{schema}.{rel} must fail closed");
    assert!(
      matches!(scan.error(), Some(Error::NotFound(_))),
      "{schema}.{rel} expected NotFound, got {:?}",
      scan.error()
    );
    let mut owned =
      VirtualSysTableScan::open_owned(spec, source.clone(), ctx.clone(), Lookup::none());
    assert!(matches!(owned.next_chunk(8), Err(Error::NotFound(_))));
  }

  let pg_views = relation_in("pg_catalog", "pg_views").expect("pg_views");
  let mut oid_scan = VirtualSysTableScan::new(pg_views, &source, &ctx, Lookup::by_oid(30_001));
  assert!(oid_scan.collect().is_empty());
  assert!(matches!(oid_scan.error(), Some(Error::NotFound(_))));

  let mut eval = SysFuncEval::new(&ctx, &source);
  let view_err = eval
    .eval(
      "pg_relation_is_updatable",
      &[OwnedDatum::Oid(30_001), OwnedDatum::Bool(false)],
    )
    .expect_err("actual view missing definition must fail closed");
  assert!(matches!(view_err, Error::NotFound(_)));

  // Non-view relations (tables and nonexistent OIDs) still succeed without view_definition.
  assert_eq!(
    eval
      .eval(
        "pg_relation_is_updatable",
        &[OwnedDatum::Oid(20_001), OwnedDatum::Bool(false)],
      )
      .expect("table updatable"),
    OwnedDatum::Int4(28)
  );
  assert_eq!(
    eval
      .eval(
        "pg_relation_is_updatable",
        &[OwnedDatum::Oid(999_999), OwnedDatum::Bool(false)],
      )
      .expect("non-view oid"),
    OwnedDatum::Int4(0)
  );

  // Built-in extension views (e.g. `anydb.*`) without stored SQL definitions remain readable.
  let builtin_view = ViewMeta {
    view_id: 30_002,
    schema_id: ANYDB_SCHEMA_ID,
    name: hip("mail_summary"),
    col_li: vec![ViewColumn {
      name: hip("id"),
      sql_type: SqlType::Int8,
      nullable: true,
    }],
  };
  let builtin_source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb")],
    vec![schema_meta(1, 1)],
    Vec::new(),
    vec![builtin_view],
    Vec::new(),
  );
  let mut builtin_scan = VirtualSysTableScan::new(pg_views, &builtin_source, &ctx, Lookup::none());
  assert_eq!(builtin_scan.collect().len(), 1);
  assert!(builtin_scan.error().is_none());
}

#[test]
fn renamed_fk_parent_resolves_in_linear_table_reads_and_index_rows_stay_cached() {
  const N: usize = 24;
  let mut tables = Vec::with_capacity(N);
  let mut parent_meta = base_table(1, 20_001, "renamed_parent");
  parent_meta.constraint_li.push(ConstraintMeta {
    name: hip("renamed_parent_pkey"),
    pg_oid: NonZeroU32::new(30_001).expect("nz"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  });
  for k in 0..8_u32 {
    parent_meta.index_li.push(IndexMeta::new(
      IndexId::new(u64::from(k + 1)),
      &format!("idx_{k}"),
      40_000 + k,
      vec![ColId::new(1)],
    ));
  }
  tables.push(TableSnapshot::from_meta(parent_meta));

  for i in 2..=N {
    let tid = i as u64;
    let oid = 20_000 + i as u32;
    let fk_oid = 30_000 + i as u32;
    let mut meta = base_table(tid, oid, &format!("child_{i}"));
    meta.constraint_li.push(ConstraintMeta {
      name: hip(&format!("fk_{i}")),
      pg_oid: NonZeroU32::new(fk_oid).expect("nz"),
      kind: ConstraintKind::ForeignKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    });
    meta.foreign_key_li.push(ForeignKeyMeta {
      name: hip(&format!("fk_{i}")),
      pg_oid: fk_oid,
      parent_oid: None,
      ref_schema_id: SchemaId::new(1),
      ref_table_id: TableId::new(1),
      col_li: vec![ColId::new(1)],
      ref_col_li: vec![ColId::new(1)],
      on_update: FkAction::NoAction,
      on_delete: FkAction::NoAction,
      match_type: FkMatch::Simple,
      deferrable: false,
      initially_deferred: false,
    });
    let mut snap = TableSnapshot::from_meta(meta);
    // Stale ref_table name forces the ref_table_id fallback path on every child.
    snap.fk_li.push(ForeignKey {
      name: hip(&format!("fk_{i}")),
      col_li: vec![ColId::new(1)],
      ref_table: hip("old_parent_name"),
      ref_schema: None,
      ref_col_name_li: vec![hip("id")],
      on_update: FkAction::NoAction,
      on_delete: FkAction::NoAction,
      match_type: FkMatch::Simple,
    });
    tables.push(snap);
  }

  let raw = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "anydb")],
    vec![schema_meta(1, 1)],
    tables,
    Vec::new(),
    Vec::new(),
  );
  let probe = ProbeSource::new(raw);
  let ctx = session_ctx();

  let con_spec = relation_in("pg_catalog", "pg_constraint").expect("pg_constraint");
  let confrelid = con_spec.column_index("confrelid").expect("confrelid");
  let contype = con_spec.column_index("contype").expect("contype");
  let con_rows = VirtualSysTableScan::new(con_spec, &probe, &ctx, Lookup::none()).collect();
  let fk_rows: Vec<_> = con_rows
    .iter()
    .filter(|row| row[contype] == OwnedDatum::Text("f".into()))
    .collect();
  assert_eq!(fk_rows.len(), N - 1);
  for row in fk_rows {
    assert_eq!(row[confrelid], OwnedDatum::Oid(20_001));
  }
  // O(N): oid_map pass + table_id_cache pass + scan pass = ~3N reads (quadratic would be > N^2).
  assert!(
    probe.table_reads_for(1) <= N * 4,
    "expected O(N) table_at reads, got {}",
    probe.table_reads_for(1)
  );

  probe.reset_counters();
  let ref_spec =
    relation_in("information_schema", "referential_constraints").expect("referential_constraints");
  let ref_rows = VirtualSysTableScan::new(ref_spec, &probe, &ctx, Lookup::none()).collect();
  assert_eq!(ref_rows.len(), N - 1);
  // table_id_cache is reused from ctx, so referential_constraints only scans tables once.
  assert!(
    probe.table_reads_for(1) <= N + 2,
    "expected cached table_id_cache reuse, got {}",
    probe.table_reads_for(1)
  );

  probe.reset_counters();
  let idx_spec = relation_in("pg_catalog", "pg_index").expect("pg_index");
  let idx_rows = VirtualSysTableScan::new(idx_spec, &probe, &ctx, Lookup::none()).collect();
  assert_eq!(idx_rows.len(), 9);
  assert!(
    probe.table_reads_for(1) <= N + 1,
    "expected single pass over tables for pg_index, got {}",
    probe.table_reads_for(1)
  );
}
