//! Shared covering-scan plan validation and cost selection tests.

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::IndexMeta;
use anydb_plan::{
  SystemColumn, TableSnapshot,
  ir::CoveringSource,
  opt::{
    AccessPath, AccessProbe, IndexPredicate, IndexProbe,
    index::{CoveringCheck, build_covering_scan_plan},
    select_access_path, select_index,
  },
};

use crate::support::{SharedTableSpec, shared_table};

fn snapshot() -> TableSnapshot {
  shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "items",
    scope_id: ScopeId::new(5),
    phys_table_id: 1024,
    col_li: &[
      ("id", SqlType::Int8),
      ("k", SqlType::Int8),
      ("x", SqlType::Int4),
      ("body", SqlType::Text),
      ("price", SqlType::Numeric),
      ("score", SqlType::Float8),
    ],
  })
}

#[test]
fn covering_plan_maps_integer_keys_and_include_columns() {
  let mut snap = snapshot();
  let mut idx = IndexMeta::new(IndexId::new(11), "idx_k_inc_x", 0, vec![ColId::new(2)]);
  idx.include_col_li = vec![ColId::new(3), ColId::new(4)];
  snap.meta.index_li.push(idx.clone());

  let proj = [ColId::new(3), ColId::new(2), ColId::new(2)];
  let plan = build_covering_scan_plan(&CoveringCheck {
    table: &snap.meta,
    index: &idx,
    scan_scope_id: snap.meta.scope_id,
    projection_li: &proj,
    used_slot_li: None,
    sys_col_li: &[],
    has_lock: false,
  })
  .expect("covering plan");

  assert_eq!(plan.need_key_pos_li, vec![0]);
  assert_eq!(plan.need_include_pos_li, vec![0]);
  assert!(plan.needs_include);
  assert_eq!(
    plan.col_li[0].source,
    Some(CoveringSource::Include {
      include_pos: 0,
      buf_pos: 0
    })
  );
  assert_eq!(
    plan.col_li[1].source,
    Some(CoveringSource::Key {
      key_pos: 0,
      buf_pos: 0
    })
  );
  assert_eq!(
    plan.col_li[2].source,
    Some(CoveringSource::Key {
      key_pos: 0,
      buf_pos: 0
    })
  );

  // Key-only projection marks needs_include false even when index has INCLUDE.
  let key_only = build_covering_scan_plan(&CoveringCheck {
    table: &snap.meta,
    index: &idx,
    scan_scope_id: snap.meta.scope_id,
    projection_li: &[ColId::new(2)],
    used_slot_li: None,
    sys_col_li: &[],
    has_lock: false,
  })
  .expect("key-only covering plan");
  assert!(!key_only.needs_include);
  assert!(key_only.need_include_pos_li.is_empty());
}

#[test]
fn covering_plan_rejects_normalized_keys_sys_col_lock_scope_and_dropped() {
  let mut snap = snapshot();
  let idx_k = IndexMeta::new(IndexId::new(11), "idx_k", 0, vec![ColId::new(2)]);
  let idx_num = IndexMeta::new(IndexId::new(12), "idx_num", 0, vec![ColId::new(5)]);
  let idx_flt = IndexMeta::new(IndexId::new(13), "idx_flt", 0, vec![ColId::new(6)]);
  let mut idx_num_inc = IndexMeta::new(IndexId::new(14), "idx_num_inc", 0, vec![ColId::new(2)]);
  idx_num_inc.include_col_li = vec![ColId::new(5)];
  snap.meta.index_li = vec![
    idx_k.clone(),
    idx_num.clone(),
    idx_flt.clone(),
    idx_num_inc.clone(),
  ];

  // Normalized key columns fall back to lookup.
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_num,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(5)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_flt,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(6)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );

  // Numeric in INCLUDE is lossless and allowed.
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_num_inc,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(2), ColId::new(5)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .is_some()
  );

  // System column, lock read, scope mismatch, and missing column reject covering.
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_k,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(2)],
      used_slot_li: None,
      sys_col_li: &[SystemColumn::Xmin],
      has_lock: false,
    })
    .is_none()
  );
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_k,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(2)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: true,
    })
    .is_none()
  );
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_k,
      scan_scope_id: None,
      projection_li: &[ColId::new(2)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &snap.meta,
      index: &idx_k,
      scan_scope_id: snap.meta.scope_id,
      projection_li: &[ColId::new(999)],
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );

  // Sparse used_slot_li ignores unreferenced non-covered columns.
  let wide = [ColId::new(1), ColId::new(2), ColId::new(4)];
  let sparse = build_covering_scan_plan(&CoveringCheck {
    table: &snap.meta,
    index: &idx_k,
    scan_scope_id: snap.meta.scope_id,
    projection_li: &wide,
    used_slot_li: Some(&[1]),
    sys_col_li: &[],
    has_lock: false,
  })
  .expect("sparse covering plan");
  assert!(sparse.col_li[0].source.is_none());
  assert!(sparse.col_li[1].source.is_some());
  assert!(sparse.col_li[2].source.is_none());
}

#[test]
fn optimizer_select_access_path_does_not_mark_normalized_key_as_index_only() {
  let mut snap = snapshot();
  let idx_num = IndexMeta::new(IndexId::new(12), "idx_num", 0, vec![ColId::new(5)]);
  snap.meta.index_li = vec![idx_num];
  let pred_li = [IndexPredicate::eq(ColId::new(5))];
  let proj = [ColId::new(5)];
  let probe = AccessProbe {
    probe: IndexProbe {
      pred_li: &pred_li,
      projection_li: &proj,
      order_col_li: &[],
      ..IndexProbe::default()
    },
    table_row_cnt: 100_000.0,
    selectivity: 0.001,
    correlation: 0.0,
    row_width: 120.0,
  };
  let (path, choice, _) = select_access_path(&snap.meta, &probe);
  assert_eq!(path, AccessPath::IndexLookUp);
  assert!(!choice.expect("choice").covering);
  assert!(
    !select_index(&snap.meta, &probe.probe)
      .expect("choice")
      .covering
  );
}
