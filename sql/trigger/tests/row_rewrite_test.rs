//! `BEFORE` row rewriting, chaining, shape validation and suppression.

#[path = "support/before_row.rs"]
mod before_row;
#[path = "support/rewrite.rs"]
mod rewrite;
mod support;

use anydb_base::{ColId, OwnedDatum};
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{Action, Event, EventSet, Level, ReplRole, RowImage, Timing, TriggerSet};
use hio_sync::AbortSource;
use rewrite::*;
use support::*;

#[test]
fn before_update_rewrite_returns_proceed_image() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trg(
    "bump",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(
      Event::Update,
      Some(&old),
      old.clone(),
      &[ColId::new(3), ColId::new(2)],
    )
    .unwrap();
  let Action::Proceed(row) = action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[1], OwnedDatum::Int4(5));
  assert_eq!(row.val_li[2], OwnedDatum::Int8(0));
}

#[test]
fn before_insert_rewrite_returns_proceed_image() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trg(
    "fill",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(rewrite_row(5, 0, "a"));
  let action = fx
    .before_row(Event::Insert, None, rewrite_row(0, 0, "a"), &[])
    .unwrap();
  let Action::Proceed(row) = action else {
    panic!("rewritten row must proceed");
  };
  assert_eq!(row.val_li[1], OwnedDatum::Int4(5));
}

#[test]
fn before_row_chains_rewritten_images_in_name_order() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![
    trg("b_double", Timing::Before, Level::Row, EventSet::INSERT),
    trg("a_bump", Timing::Before, Level::Row, EventSet::INSERT),
  ])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite_fn = Some(|row| {
    let qty = match row.val_li.get(1) {
      Some(OwnedDatum::Int4(value)) => *value,
      _ => 0,
    };
    let mut out = row.clone();
    out.val_li[1] = OwnedDatum::Int4(qty + 3);
    out
  });
  let action = fx
    .before_row(Event::Insert, None, rewrite_row(1, 0, "a"), &[])
    .unwrap();
  assert_eq!(
    fx.host.call_li,
    vec![
      (String::from("a_bump"), Event::Insert),
      (String::from("b_double"), Event::Insert),
    ]
  );
  let Action::Proceed(row) = action else {
    panic!("chained row must proceed");
  };
  assert_eq!(row.val_li[1], OwnedDatum::Int4(7));
}

#[test]
fn before_row_rejects_mismatched_rewrite_shape() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trg(
    "bad_shape",
    Timing::Before,
    Level::Row,
    EventSet::UPDATE,
  )])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.rewrite = Some(RowImage::new(vec![OwnedDatum::Int4(1)]));
  let old = rewrite_row(1, 2, "a");
  let err = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap_err();
  assert_eq!(err.sqlstate(), "42804");
}

#[test]
fn before_null_return_skips_row() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![
    trg("a_drop", Timing::Before, Level::Row, EventSet::UPDATE),
    trg("b_after_drop", Timing::Before, Level::Row, EventSet::UPDATE),
  ])
  .unwrap();
  let mut fx = Fixture::new(rewrite_table(), set);
  fx.host.return_null = true;
  let old = rewrite_row(1, 2, "a");
  let action = fx
    .before_row(Event::Update, Some(&old), old.clone(), &[ColId::new(2)])
    .unwrap();
  assert_eq!(action, Action::Skip);
  assert_eq!(fx.host.call_li.len(), 1);
  assert_eq!(fx.host.call_li[0].0, "a_drop");
}

#[test]
fn before_row_abort_cancels_trigger() {
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trg(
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
  let err = block_on(Box::pin(
    fx.runner(ReplRole::Origin)
      .with_abort(token)
      .before_row(Event::Insert, None, row, &[]),
  ))
  .unwrap_err();
  assert_eq!(err.sqlstate(), "57014");
  assert!(fx.host.call_li.is_empty());
}
