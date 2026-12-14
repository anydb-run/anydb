//! `BEFORE` row rewriting, generated columns, partition routing, constraints
//! and secondary-index maintenance.

use core::num::NonZeroU32;
#[path = "support/before_row.rs"]
mod before_row;
#[path = "support/rewrite.rs"]
mod rewrite;
mod support;

use anydb_base::{ColId, IndexId, OwnedDatum, SqlType, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, IndexMeta, IndexState, TableMeta};
use anydb_trigger::{Action, Event, EventSet, Level, ReplRole, RowImage, Timing, TriggerSet};
use hio::sync::AbortSource;
use hipstr::LocalHipStr;
use rewrite::*;
use support::*;

#[test]
fn before_update_rewrite_revalidates_row() {
  let set = TriggerSet::new(vec![trg(
    "bump",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.generated = Some((2, OwnedDatum::Int8(10)));
  fx.host.route = Some(TableId::new(9));
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(
      Event::Update,
      Some(&old),
      old.clone(),
      &[ColId::new(3), ColId::new(2), ColId::new(2)],
    )
    .unwrap();
  assert_eq!(fx.host.check_cnt, 1);
  assert_eq!(fx.host.index_cnt, 2);
  assert_eq!(action.changed_col_li, vec![ColId::new(2), ColId::new(3)]);
  assert_eq!(action.index_li.len(), 1);
  assert_eq!(action.index_li[0].index_id, IndexId::new(7));
  assert_eq!(
    action.index_li[0]
      .old
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(1i32.to_le_bytes().to_vec())
  );
  assert_eq!(
    action.index_li[0]
      .new
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(5i32.to_le_bytes().to_vec())
  );
  assert_eq!(action.route, Some(TableId::new(9)));
  let Action::Proceed(row) = action.action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[1], OwnedDatum::Int4(5));
  assert_eq!(row.val_li[2], OwnedDatum::Int8(10));
}

#[test]
fn before_insert_rewrite_recomputes_generated_and_index() {
  let set = TriggerSet::new(vec![trg(
    "fill",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.generated = Some((2, OwnedDatum::Int8(10)));
  let action = fx
    .before_row(Event::Insert, None, rewrite_row(0, 0, "a"), &[])
    .unwrap();
  assert_eq!(action.index_li.len(), 1);
  assert!(action.index_li[0].old.is_none());
  assert_eq!(
    action.index_li[0]
      .new
      .as_ref()
      .map(|entry| entry.key.clone()),
    Some(5i32.to_le_bytes().to_vec())
  );
  let Action::Proceed(row) = action.action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[2], OwnedDatum::Int8(10));
}

#[test]
fn before_row_recomputes_generated_before_partition_route() {
  let set = TriggerSet::new(vec![trg(
    "bump",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 2, "a"));
  fx.host.generated = Some((2, OwnedDatum::Int8(10)));
  // Route on the generated column, so a stale route sees the old total.
  fx.host.route_ord = Some(2);
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(
    fx.host.route_seen_li,
    vec![Some(TableId::new(10)), Some(TableId::new(2))]
  );
  assert_eq!(action.route, Some(TableId::new(10)));
  assert_eq!(action.index_li.len(), 1);
  assert!(action.index_li[0].old.is_some());
  assert!(action.index_li[0].new.is_none());
  let Action::Proceed(row) = action.action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[2], OwnedDatum::Int8(10));
}

#[test]
fn cross_partition_update_drops_orphan_index_entry() {
  let set = TriggerSet::new(vec![trg(
    "move",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(cross_table(), set);
  fx.host.rewrite = Some(cross_row(5, "a"));
  fx.host.route_ord = Some(1);
  let old = cross_row(1, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(
    fx.host.route_seen_li,
    vec![Some(TableId::new(5)), Some(TableId::new(1))]
  );
  let mutation_li: Vec<u64> = action
    .index_li
    .iter()
    .map(|mutation| mutation.index_id.get())
    .collect();
  // The absent index is skipped; the unchanged name index still loses its
  // source-partition entry.
  assert_eq!(mutation_li, vec![7, 8, 10, 11]);
  for mutation in &action.index_li {
    assert!(mutation.old.is_some());
    assert!(mutation.new.is_none());
  }
}

#[test]
fn not_null_constraint_skips_dropped_column() {
  let mut id = col(1, "id", SqlType::Int4);
  id.dropped = true;
  let constraint = ConstraintMeta {
    name: LocalHipStr::from("id_not_null"),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::NotNull,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  };
  let meta = table_with(vec![id], vec![constraint], Vec::new());
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut fx = Fixture::new(meta, set);
  let action = fx
    .before_row(
      Event::Insert,
      None,
      RowImage::new(vec![OwnedDatum::Null]),
      &[],
    )
    .unwrap();
  assert!(matches!(action.action, Action::Proceed(_)));
}

#[test]
fn before_rewrite_rejects_null_not_null_column() {
  let set = TriggerSet::new(vec![trg(
    "break",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(RowImage::new(vec![
    OwnedDatum::Null,
    OwnedDatum::Int4(5),
    OwnedDatum::Int8(0),
    OwnedDatum::Text(LocalHipStr::from("a")),
  ]));
  let old = rewrite_row(1, 2, "a");
  let err = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23502");
}

#[test]
fn before_rewrite_rejects_failed_check() {
  let set = TriggerSet::new(vec![trg(
    "break",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  fx.host.fail_check = true;
  let old = rewrite_row(1, 2, "a");
  let err = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23514");
}

#[test]
fn before_null_return_skips_row() {
  let set = TriggerSet::new(vec![trg(
    "drop",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.return_null = true;
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(action.action, Action::Skip);
  assert!(action.index_li.is_empty());
  assert_eq!(fx.host.index_cnt, 0);
}

#[test]
fn before_row_abort_cancels_trigger() {
  let set = TriggerSet::new(vec![trg(
    "never",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let source = AbortSource::new();
  let token = source.token();
  source.abort();
  let row = rewrite_row(5, 10, "a");
  let err = block_on(fx.runner(ReplRole::Origin).with_abort(token).before_row(
    Event::Insert,
    None,
    row,
    &[],
  ))
  .unwrap_err();
  assert_eq!(err.sqlstate(), "57014");
  assert!(fx.host.call_li.is_empty());
}

fn cross_row(qty: i32, name: &str) -> RowImage {
  RowImage::new(vec![
    OwnedDatum::Int4(1),
    OwnedDatum::Int4(qty),
    OwnedDatum::Text(LocalHipStr::from(name)),
  ])
}

fn cross_table() -> TableMeta {
  let id = col(1, "id", SqlType::Int4);
  let qty = col(2, "qty", SqlType::Int4);
  let name = col(3, "name", SqlType::Text);
  let qty_idx = IndexMeta::new(IndexId::new(7), "qty_idx", 700, vec![ColId::new(2)]);
  let mut name_delete = IndexMeta::new(IndexId::new(8), "name_delete", 800, vec![ColId::new(3)]);
  name_delete.state = IndexState::DeleteOnly;
  let mut qty_absent = IndexMeta::new(IndexId::new(9), "qty_absent", 900, vec![ColId::new(2)]);
  qty_absent.state = IndexState::Absent;
  let mut name_write = IndexMeta::new(IndexId::new(10), "name_write", 1_000, vec![ColId::new(3)]);
  name_write.state = IndexState::WriteOnly;
  let name_public = IndexMeta::new(IndexId::new(11), "name_public", 1_100, vec![ColId::new(3)]);
  table_with(
    vec![id, qty, name],
    Vec::new(),
    vec![qty_idx, name_delete, qty_absent, name_write, name_public],
  )
}
