//! Dispatch order, metadata validation, replication roles, command visibility
//! and the recursion guard.

use core::num::NonZeroU32;
#[path = "support/after.rs"]
mod after;
#[path = "support/before_row.rs"]
mod before_row;
#[path = "support/catalog.rs"]
mod catalog;
#[path = "support/dispatch.rs"]
mod dispatch;
#[path = "support/fired.rs"]
mod fired;
#[path = "support/rewrite.rs"]
mod rewrite;
mod support;

use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, SqlType, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, TableMeta};
use anydb_sql_dialect::TriggerOrder;
use anydb_trigger::{
  Action, CommandId, CommandTracker, DEFAULT_MAX_STACK_DEPTH, Enable, Event, EventSet, Level,
  ReplRole, RowImage, StackGuard, Timing, TriggerMask, TriggerMeta, TriggerSet, visible_to,
};
use catalog::*;
use hipstr::LocalHipStr;
use rewrite::*;
use support::*;

#[test]
fn dispatch_orders_by_name_and_masks_phase() {
  let set = TriggerSet::new(vec![
    trg("c_trg", Timing::After, Level::Row, EventSet::INSERT),
    trg("a_trg", Timing::Before, Level::Row, EventSet::INSERT),
    trg("b_trg", Timing::After, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let name_li: Vec<&str> = set
    .trigger_li()
    .iter()
    .map(|trigger| trigger.name.as_str())
    .collect();
  assert_eq!(name_li, vec!["a_trg", "b_trg", "c_trg"]);
  let phase = set.phase(Timing::Before, Level::Row, Event::Insert);
  assert_eq!(phase.len(), 1);
  assert_eq!(set.trigger(phase[0]).unwrap().name.as_str(), "a_trg");
  assert!(set.mask().has(Timing::Before, Level::Row, Event::Insert));
  assert!(
    !set
      .mask()
      .has(Timing::InsteadOf, Level::Statement, Event::Truncate)
  );
  let absent = TriggerMask::of(Timing::InsteadOf, Level::Statement, Event::Truncate);
  assert!(!set.mask().intersects(absent));

  let empty = TriggerSet::new(Vec::new()).unwrap();
  assert!(empty.is_empty());
  assert!(
    !empty
      .mask()
      .intersects(TriggerMask::of(Timing::Before, Level::Row, Event::Insert))
  );
}

#[test]
fn update_of_watches_only_listed_column() {
  let mut trigger = trg("u_of", Timing::Before, Level::Row, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert!(set.trigger(0).unwrap().watches_col(&[ColId::new(2)]));
  assert!(!set.trigger(0).unwrap().watches_col(&[ColId::new(1)]));
}

#[test]
fn unsorted_update_of_column_list_is_supported() {
  let trigger = TriggerMeta {
    update_col_li: vec![ColId::new(3), ColId::new(1), ColId::new(2)],
    ..trg("u_of_raw", Timing::Before, Level::Row, EventSet::UPDATE)
  };
  assert!(trigger.watches_col(&[ColId::new(1)]));
  assert!(trigger.watches_col(&[ColId::new(2), ColId::new(4)]));
  assert!(!trigger.watches_col(&[ColId::new(4)]));
  trigger.validate().unwrap();

  let duplicate = TriggerMeta {
    update_col_li: vec![ColId::new(2), ColId::new(1), ColId::new(2)],
    ..trg("u_dup", Timing::Before, Level::Row, EventSet::UPDATE)
  };
  assert_eq!(duplicate.validate().unwrap_err().sqlstate(), "42701");
}

#[test]
fn creation_order_detects_non_adjacent_duplicate() {
  let duplicate = vec![
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
    trg("other", Timing::Before, Level::Row, EventSet::INSERT),
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
  ];
  assert_eq!(
    TriggerSet::with_order(duplicate, TriggerOrder::Creation)
      .unwrap_err()
      .sqlstate(),
    "42710"
  );
}

#[test]
fn statement_update_of_filters_target_column() {
  let mut trigger = trg("s_of", Timing::After, Level::Statement, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.fire_statement(Timing::After, Event::Update, &[ColId::new(1)], None)
    .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.fire_statement(Timing::After, Event::Update, &[ColId::new(2)], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["s_of"]);
}

#[test]
fn metadata_rejects_invalid_trigger_shape() {
  let row_truncate = trg("t", Timing::Before, Level::Row, EventSet::TRUNCATE);
  assert_eq!(
    TriggerSet::new(vec![row_truncate]).unwrap_err().sqlstate(),
    "0A000"
  );

  let instead_of_statement = trg("t", Timing::InsteadOf, Level::Statement, EventSet::INSERT);
  assert_eq!(
    TriggerSet::new(vec![instead_of_statement])
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );

  let mut instead_of_when = trg("t", Timing::InsteadOf, Level::Row, EventSet::UPDATE);
  instead_of_when.when_expr = Some(LocalHipStr::from("true"));
  assert_eq!(
    TriggerSet::new(vec![instead_of_when])
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );

  let mut update_of = trg("t", Timing::Before, Level::Row, EventSet::INSERT);
  update_of.update_col_li = vec![ColId::new(1)];
  assert_eq!(
    TriggerSet::new(vec![update_of]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut multi_update_of = trg(
    "t",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE.union(EventSet::INSERT),
  );
  multi_update_of.update_col_li = vec![ColId::new(1)];
  let multi_update_of = TriggerSet::new(vec![multi_update_of]).unwrap();
  assert!(
    multi_update_of
      .trigger(0)
      .unwrap()
      .watches_col(&[ColId::new(1)])
  );
  assert!(
    !multi_update_of
      .trigger(0)
      .unwrap()
      .watches_col(&[ColId::new(2)])
  );

  let mut duplicate_col = trg("t", Timing::Before, Level::Row, EventSet::UPDATE);
  duplicate_col.update_col_li = vec![ColId::new(1), ColId::new(1)];
  assert_eq!(
    TriggerSet::new(vec![duplicate_col]).unwrap_err().sqlstate(),
    "42701"
  );

  let mut no_function = trg("t", Timing::Before, Level::Row, EventSet::INSERT);
  no_function.function = LocalHipStr::from("");
  assert_eq!(
    TriggerSet::new(vec![no_function]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut before_transition = trg("t", Timing::Before, Level::Statement, EventSet::UPDATE);
  before_transition.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![before_transition])
      .unwrap_err()
      .sqlstate(),
    "42P17"
  );

  let mut row_transition = trg("t", Timing::After, Level::Row, EventSet::UPDATE);
  row_transition.transition = transition_alias(Some("old_rows"), None);
  assert!(TriggerSet::new(vec![row_transition]).is_ok());

  let mut multi_event = trg(
    "t",
    Timing::After,
    Level::Statement,
    EventSet::INSERT.union(EventSet::UPDATE),
  );
  multi_event.transition = transition_alias(None, Some("new_rows"));
  assert_eq!(
    TriggerSet::new(vec![multi_event]).unwrap_err().sqlstate(),
    "0A000"
  );

  let mut old_on_insert = trg("t", Timing::After, Level::Statement, EventSet::INSERT);
  old_on_insert.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![old_on_insert]).unwrap_err().sqlstate(),
    "42P17"
  );

  let mut same_alias = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  same_alias.transition = transition_alias(Some("rows"), Some("rows"));
  assert_eq!(
    TriggerSet::new(vec![same_alias]).unwrap_err().sqlstate(),
    "42P17"
  );

  let mut empty_alias = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  empty_alias.transition = transition_alias(None, Some(""));
  assert_eq!(
    TriggerSet::new(vec![empty_alias]).unwrap_err().sqlstate(),
    "42601"
  );

  let mut column_list = trg("t", Timing::After, Level::Statement, EventSet::UPDATE);
  column_list.update_col_li = vec![ColId::new(1)];
  column_list.transition = transition_alias(Some("old_rows"), None);
  assert_eq!(
    TriggerSet::new(vec![column_list]).unwrap_err().sqlstate(),
    "0A000"
  );

  let duplicate = vec![
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
    trg("same", Timing::Before, Level::Row, EventSet::INSERT),
  ];
  assert_eq!(TriggerSet::new(duplicate).unwrap_err().sqlstate(), "42710");
}

#[test]
fn catalog_char_mapping_round_trips() {
  for enable in [
    Enable::Origin,
    Enable::Replica,
    Enable::Always,
    Enable::Disabled,
  ] {
    assert_eq!(Enable::from_char(enable.as_char()), Some(enable));
  }
  assert_eq!(Enable::from_char('X'), None);
  for event in Event::ALL {
    assert_eq!(EventSet::single(event).single_event(), Some(event));
  }
  assert_eq!(EventSet::EMPTY.single_event(), None);
  assert_eq!(
    EventSet::INSERT.union(EventSet::UPDATE).single_event(),
    None
  );
}

#[test]
fn replication_role_selects_enable_class() {
  assert!(Enable::Origin.fires(ReplRole::Origin));
  assert!(Enable::Origin.fires(ReplRole::Local));
  assert!(!Enable::Origin.fires(ReplRole::Replica));
  assert!(Enable::Replica.fires(ReplRole::Replica));
  assert!(!Enable::Replica.fires(ReplRole::Origin));
  assert!(Enable::Always.fires(ReplRole::Replica));
  assert!(Enable::Always.fires(ReplRole::Local));
  assert!(!Enable::Disabled.fires(ReplRole::Origin));
  assert_eq!(ReplRole::parse("REPLICA"), Some(ReplRole::Replica));
  assert_eq!(ReplRole::parse("bogus"), None);
  assert_eq!(ReplRole::Replica.name(), "replica");

  let mut origin = trg("a_origin", Timing::Before, Level::Row, EventSet::INSERT);
  origin.enable = Enable::Origin;
  let mut replica = trg("b_replica", Timing::Before, Level::Row, EventSet::INSERT);
  replica.enable = Enable::Replica;
  let set = TriggerSet::new(vec![origin, replica]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);
  fx.before_row_as(ReplRole::Replica, Event::Insert, None, row.clone(), &[])
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["b_replica"]);
  fx.host.call_li.clear();
  fx.before_row_as(ReplRole::Origin, Event::Insert, None, row, &[])
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["a_origin"]);
}

#[test]
fn truncate_statement_trigger_is_dispatched() {
  let set = TriggerSet::new(vec![trg(
    "trunc_audit",
    Timing::After,
    Level::Statement,
    EventSet::TRUNCATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(table_meta(Vec::new()), set);
  fx.fire_statement(Timing::After, Event::Truncate, &[], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["trunc_audit"]);
}

#[test]
fn after_row_ignores_null_and_runs_in_name_order() {
  let set = TriggerSet::new(vec![
    trg("z_after", Timing::After, Level::Row, EventSet::UPDATE),
    trg("a_after", Timing::After, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.return_null = true;
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["a_after", "z_after"]);
}

#[test]
fn before_delete_null_return_suppresses_tuple() {
  let set = TriggerSet::new(vec![trg(
    "veto",
    Timing::Before,
    Level::Row,
    EventSet::DELETE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  assert_eq!(fx.before_delete(&old).unwrap(), Action::Continue);
  fx.host.return_null = true;
  assert_eq!(fx.before_delete(&old).unwrap(), Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["veto", "veto"]);
}

#[test]
fn instead_of_row_fires_on_a_view() {
  let mut view = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "qty", SqlType::Int4),
  ]);
  view.table_id = TableId::new(2);
  let set = TriggerSet::new(vec![trg(
    "view_write",
    Timing::InsteadOf,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(view, set);
  let old = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(5)]);
  fx.host.return_null = true;
  let action = fx
    .instead_of_row(Event::Update, Some(&old), Some(new))
    .unwrap();
  assert_eq!(action, Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["view_write"]);
}

#[test]
fn transition_capture_respects_role_and_on_conflict() {
  let mut trigger = trg(
    "replica_audit",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  );
  trigger.enable = Enable::Replica;
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Origin),
    (false, false)
  );
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Replica),
    (false, true)
  );
  // A trigger inactive under the current role must not reject the statement.
  assert!(set.check_on_conflict_update(ReplRole::Origin).is_ok());
  assert_eq!(
    set
      .check_on_conflict_update(ReplRole::Replica)
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );
  let plain = TriggerSet::new(vec![trg(
    "plain_audit",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  )])
  .unwrap();
  assert!(plain.check_on_conflict_update(ReplRole::Origin).is_ok());
  let mut row_trigger = trg("row_audit", Timing::After, Level::Row, EventSet::INSERT);
  row_trigger.transition = transition_alias(None, Some("new_rows"));
  let row_set = TriggerSet::new(vec![row_trigger]).unwrap();
  assert_eq!(
    row_set
      .check_on_conflict_update(ReplRole::Origin)
      .unwrap_err()
      .sqlstate(),
    "0A000"
  );
}

#[test]
fn statement_when_filters_invocation() {
  let mut trigger = trg(
    "stmt_when",
    Timing::After,
    Level::Statement,
    EventSet::INSERT,
  );
  trigger.when_expr = Some(LocalHipStr::from("pg_trigger_depth() = 0"));
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.host.when_result = false;
  fx.fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.host.when_result = true;
  fx.fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["stmt_when"]);
}

#[test]
fn after_update_of_uses_statement_target_column() {
  let mut trigger = trg("after_b", Timing::After, Level::Row, EventSet::UPDATE);
  trigger.update_col_li = vec![ColId::new(2)];
  let set = TriggerSet::new(vec![trigger]).unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(1)],
    None,
  )
  .unwrap();
  assert!(fx.host.call_li.is_empty());
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["after_b"]);
}

#[test]
fn command_id_visibility_hides_own_write() {
  let earlier = CommandId::new(1);
  let current = CommandId::new(2);
  assert!(visible_to(earlier, current));
  assert!(!visible_to(current, current));
  assert!(!visible_to(current, earlier));
  assert_eq!(CommandId::new(u32::MAX).checked_next(), None);

  let mut tracker = CommandTracker::default();
  assert_eq!(tracker.current(), CommandId::FIRST);
  assert_eq!(tracker.advance().unwrap(), CommandId::new(2));
  let scope = tracker.scope();
  assert!(scope.sees(earlier));
  assert!(!scope.sees(tracker.current()));
}

#[test]
fn recursion_guard_reports_54001() {
  let guard = StackGuard::new(1);
  let token = guard.enter().unwrap();
  assert_eq!(guard.depth(), 1);
  let err = guard.enter().unwrap_err();
  assert_eq!(err.sqlstate(), "54001");
  drop(token);
  assert_eq!(guard.depth(), 0);
  assert!(guard.enter().is_ok());

  let set = TriggerSet::new(vec![trg(
    "loop",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.guard = Rc::new(StackGuard::new(1));
  fx.host.guard = Some(Rc::clone(&fx.guard));
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let err = fx.before_row(Event::Insert, None, row, &[]).unwrap_err();
  assert_eq!(err.sqlstate(), "54001");
  assert_eq!(fx.guard.depth(), 0);
}

#[test]
fn default_stack_depth_stays_bound() {
  assert_eq!(DEFAULT_MAX_STACK_DEPTH, 256);
  assert_eq!(StackGuard::default().max_stack_depth(), 256);
}

#[test]
fn empty_trigger_set_has_no_row_trigger() {
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(1)])
    .unwrap();
  assert!(matches!(action.action, Action::Proceed(_)));
  assert!(action.index_li.is_empty());
  assert_eq!(action.route, None);
  assert!(fx.host.call_li.is_empty());
}

#[test]
fn on_conflict_rejects_update_transition_table() {
  for alias in [
    transition_alias(Some("old_rows"), None),
    transition_alias(None, Some("new_rows")),
    transition_alias(Some("old_rows"), Some("new_rows")),
  ] {
    let mut trigger = trg("upd_audit", Timing::After, Level::Row, EventSet::UPDATE);
    trigger.transition = alias;
    let set = TriggerSet::new(vec![trigger]).unwrap();
    assert_eq!(
      set
        .check_on_conflict_update(ReplRole::Origin)
        .unwrap_err()
        .sqlstate(),
      "0A000"
    );
  }
  let plain = TriggerSet::new(vec![trg(
    "plain_audit",
    Timing::After,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  assert!(plain.check_on_conflict_update(ReplRole::Origin).is_ok());
}

#[test]
fn when_false_skips_before_and_after_row_trigger() {
  let mut before = trg("before_trg", Timing::Before, Level::Row, EventSet::UPDATE);
  before.when_expr = Some(LocalHipStr::from("false"));
  let mut after = trg("after_trg", Timing::After, Level::Row, EventSet::UPDATE);
  after.when_expr = Some(LocalHipStr::from("false"));
  let set = TriggerSet::new(vec![before, after]).unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  let old = rewrite_row(1, 2, "a");
  let new = rewrite_row(5, 10, "a");

  fx.host.when_result = false;
  let action = fx
    .before_row(Event::Update, Some(&old), new.clone(), &[ColId::new(2)])
    .unwrap();
  assert!(matches!(action.action, Action::Proceed(_)));
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert!(fx.host.call_li.is_empty());

  fx.host.when_result = true;
  fx.before_row(Event::Update, Some(&old), new.clone(), &[ColId::new(2)])
    .unwrap();
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(2)],
    None,
  )
  .unwrap();
  assert_eq!(fx.host.fired_name_li(), vec!["before_trg", "after_trg"]);
}

#[test]
fn mismatched_old_new_row_is_rejected() {
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(1)]);

  let err = fx
    .before_row(Event::Update, None, row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .before_row(Event::Insert, Some(&row), row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Update, None, Some(&row), &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Insert, None, None, &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx
    .after_row(Event::Delete, Some(&row), Some(&row), &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
  let err = fx.before_row(Event::Truncate, None, row, &[]).unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn instead_of_row_chains_rewritten_insert_and_update_row() {
  let mut view = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "qty", SqlType::Int4),
  ]);
  view.table_id = TableId::new(2);
  let set = TriggerSet::new(vec![
    trg("b_view", Timing::InsteadOf, Level::Row, EventSet::INSERT),
    trg("a_view", Timing::InsteadOf, Level::Row, EventSet::INSERT),
  ])
  .unwrap();
  let mut fx = Fixture::new(view, set);
  let original = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let rewritten = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(9)]);
  fx.host.rewrite = Some(rewritten.clone());
  let action = fx
    .instead_of_row(Event::Insert, None, Some(original.clone()))
    .unwrap();
  assert_eq!(action, Action::Proceed(rewritten.clone()));
  assert_eq!(fx.host.fired_name_li(), vec!["a_view", "b_view"]);
  assert_eq!(fx.host.seen_new_li.len(), 2);
  assert_eq!(fx.host.seen_new_li[0], Some(original));
  assert_eq!(fx.host.seen_new_li[1], Some(rewritten));
}

#[test]
fn instead_of_row_null_return_skips_and_truncate_is_rejected() {
  let set = TriggerSet::new(vec![
    trg("b_view", Timing::InsteadOf, Level::Row, EventSet::UPDATE),
    trg("a_view", Timing::InsteadOf, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let mut fx = Fixture::new(
    table_meta(vec![
      col(1, "id", SqlType::Int4),
      col(2, "qty", SqlType::Int4),
    ]),
    set,
  );
  let old = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(1), OwnedDatum::Int4(5)]);
  fx.host.return_null = true;
  let action = fx
    .instead_of_row(Event::Update, Some(&old), Some(new.clone()))
    .unwrap();
  assert_eq!(action, Action::Skip);
  assert_eq!(fx.host.fired_name_li(), vec!["a_view"]);

  let err = fx.instead_of_row(Event::Truncate, None, None).unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn not_null_constraint_respects_conenforced() {
  fn not_null_table(conenforced: bool) -> TableMeta {
    let constraint = ConstraintMeta {
      name: LocalHipStr::from("id_not_null"),
      pg_oid: NonZeroU32::MIN,
      kind: ConstraintKind::NotNull,
      conenforced,
      conperiod: false,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    };
    table_with(
      vec![col(1, "id", SqlType::Int4)],
      vec![constraint],
      Vec::new(),
    )
  }

  let null_row = RowImage::new(vec![OwnedDatum::Null]);
  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut enforced = Fixture::new(not_null_table(true), set);
  let err = enforced
    .before_row(Event::Insert, None, null_row.clone(), &[])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "23502");

  let set = TriggerSet::new(Vec::new()).unwrap();
  let mut relaxed = Fixture::new(not_null_table(false), set);
  relaxed
    .before_row(Event::Insert, None, null_row, &[])
    .unwrap();
}
