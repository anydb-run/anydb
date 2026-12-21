//! Unified `AfterQueue` single-stream encoding, spill, cursor replay, and
//! savepoint truncation tests.

#[path = "support/catalog.rs"]
mod catalog;
mod support;

use anydb_base::{OwnedDatum, SqlType};
use anydb_trigger::{
  AfterEvent, AfterQueue, AfterRowInput, Event, EventSet, Level, ReplRole, RowImage, SpillHandle,
  Timing, TriggerSet,
};
use catalog::*;
use hipstr::LocalHipStr;
use support::*;

fn event(
  queue_scope: u32,
  kind: Event,
  col_idx: u32,
  old_id: Option<i32>,
  new_id: Option<i32>,
) -> AfterEvent {
  AfterEvent {
    queue_scope,
    event: kind,
    target_col_li_idx: col_idx,
    old: old_id.map(|id| {
      RowImage::new(vec![
        OwnedDatum::Int4(id),
        OwnedDatum::Text(LocalHipStr::from("x".repeat(24))),
      ])
    }),
    new: new_id.map(|id| {
      RowImage::new(vec![
        OwnedDatum::Int4(id),
        OwnedDatum::Text(LocalHipStr::from("y".repeat(24))),
      ])
    }),
  }
}

async fn drain_all(queue: &AfterQueue, spill: &TestSpill) -> Vec<(usize, AfterEvent)> {
  let mut cursor = queue.batch_cursor();
  let mut out = Vec::new();
  while let Some((base, batch)) = cursor.next_batch(queue, spill).await.unwrap() {
    for (offset, item) in batch.into_iter().enumerate() {
      out.push((base + offset, item));
    }
  }
  out
}

#[test]
fn after_queue_spills_replays_and_clears_single_stream() {
  let mut spill = TestSpill::default();
  let mut queue = AfterQueue::new(64);
  let expected: Vec<AfterEvent> = (0..12)
    .map(|i| match i % 3 {
      0 => event(0, Event::Insert, 0, None, Some(i)),
      1 => event(0, Event::Update, 1, Some(i), Some(i + 100)),
      _ => event(0, Event::Delete, 0, Some(i), None),
    })
    .collect();

  for item in &expected {
    block_on(queue.push(&mut spill, item.clone())).unwrap();
  }
  assert_eq!(queue.len(), 12);
  assert!(queue.segment_cnt() >= 2);
  assert_eq!(spill.segment_li.len(), queue.segment_cnt());

  let replayed = block_on(drain_all(&queue, &spill));
  let indices: Vec<usize> = replayed.iter().map(|(idx, _)| *idx).collect();
  let items: Vec<AfterEvent> = replayed.into_iter().map(|(_, item)| item).collect();
  assert_eq!(indices, (0..12).collect::<Vec<_>>());
  assert_eq!(items, expected);

  let seg_cnt = queue.segment_cnt();
  block_on(queue.clear(&mut spill)).unwrap();
  assert!(queue.is_empty());
  assert_eq!(queue.segment_cnt(), 0);
  assert_eq!(spill.released_li.len(), seg_cnt);
}

#[test]
fn after_queue_truncate_discards_tail_and_splits_boundary_segment() {
  let mut spill = TestSpill::default();
  let mut queue = AfterQueue::new(128);
  let all: Vec<AfterEvent> = (0..20)
    .map(|i| event(i as u32 % 4, Event::Update, 1, Some(i), Some(i + 10)))
    .collect();
  for item in &all {
    block_on(queue.push(&mut spill, item.clone())).unwrap();
  }
  let initial_segs = queue.segment_cnt();
  assert!(initial_segs >= 2);

  // Truncate inside a spilled boundary segment (e.g. keep 5 of 20).
  block_on(queue.truncate(5, &mut spill)).unwrap();
  assert_eq!(queue.len(), 5);
  assert!(!spill.released_li.is_empty());

  let kept: Vec<AfterEvent> = block_on(drain_all(&queue, &spill))
    .into_iter()
    .map(|(_, item)| item)
    .collect();
  assert_eq!(kept, all[..5].to_vec());

  // Pushing more events after truncation works cleanly.
  let extra = event(9, Event::Insert, 0, None, Some(999));
  block_on(queue.push(&mut spill, extra.clone())).unwrap();
  assert_eq!(queue.len(), 6);
  let after_push: Vec<AfterEvent> = block_on(drain_all(&queue, &spill))
    .into_iter()
    .map(|(_, item)| item)
    .collect();
  let mut want = all[..5].to_vec();
  want.push(extra);
  assert_eq!(after_push, want);

  // Truncate to zero releases all remaining segments.
  block_on(queue.truncate(0, &mut spill)).unwrap();
  assert!(queue.is_empty());
  assert_eq!(queue.segment_cnt(), 0);
}

#[test]
fn after_queue_push_failure_releases_previous_segments() {
  let mut spill = TestSpill {
    fail_after: Some(2),
    ..Default::default()
  };
  let mut queue = AfterQueue::new(0);
  for i in 0..2 {
    block_on(queue.push(&mut spill, event(0, Event::Insert, 0, None, Some(i)))).unwrap();
  }
  assert_eq!(queue.segment_cnt(), 2);
  let err =
    block_on(queue.push(&mut spill, event(0, Event::Insert, 0, None, Some(99)))).unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
  assert!(queue.is_empty());
  assert_eq!(spill.released_li, vec![SpillHandle(0), SpillHandle(1)]);
}

#[test]
fn after_row_filtered_separates_immediate_and_deferred_triggers() {
  let imm = trg("a_imm", Timing::After, Level::Row, EventSet::INSERT);
  let mut def = trg("b_def", Timing::After, Level::Row, EventSet::INSERT);
  def.is_constraint = true;
  def.deferrable = true;
  def.initially_deferred = true;
  def.transition = transition_alias(None, None);
  let set = TriggerSet::new(vec![imm, def]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(7)]);
  let deferred_idx_li = block_on(fx.runner(ReplRole::Origin).after_row_filtered(
    AfterRowInput {
      event: Event::Insert,
      old: None,
      new: Some(&row),
      target_col_li: &[],
      capture: None,
    },
    |trig| trig.deferrable && trig.initially_deferred,
  ))
  .unwrap();
  assert_eq!(
    fx.host.call_li,
    vec![(String::from("a_imm"), Event::Insert)]
  );
  assert_eq!(deferred_idx_li.len(), 1);
  let def_trig = fx.set.trigger(deferred_idx_li[0]).unwrap().clone();
  assert_eq!(def_trig.name.as_str(), "b_def");

  block_on(fx.runner(ReplRole::Origin).fire_single_after_row(
    &def_trig,
    Event::Insert,
    None,
    Some(&row),
  ))
  .unwrap();
  assert_eq!(
    fx.host.call_li,
    vec![
      (String::from("a_imm"), Event::Insert),
      (String::from("b_def"), Event::Insert),
    ]
  );
}
