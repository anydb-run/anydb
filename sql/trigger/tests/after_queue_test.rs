//! Unified `AfterQueue` single-stream encoding, spill, cursor replay, and
//! savepoint truncation tests.

#[path = "support/catalog.rs"]
mod catalog;
mod support;

use anydb_base::OwnedDatum;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  AfterEvent, AfterQueue, AfterRowInput, Error, Event, EventSet, Level, ReplRole, RowImage,
  SpillHandle, Timing, TriggerSet,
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
    block_on(Box::pin(queue.push(&mut spill, item.clone()))).unwrap();
  }
  assert_eq!(queue.len(), 12);
  assert!(queue.segment_cnt() >= 2);
  assert_eq!(spill.segment_li.len(), queue.segment_cnt());

  let replayed = block_on(Box::pin(drain_all(&queue, &spill)));
  let indices: Vec<usize> = replayed.iter().map(|(idx, _)| *idx).collect();
  let items: Vec<AfterEvent> = replayed.into_iter().map(|(_, item)| item).collect();
  assert_eq!(indices, (0..12).collect::<Vec<_>>());
  assert_eq!(items, expected);

  let seg_cnt = queue.segment_cnt();
  block_on(Box::pin(queue.clear(&mut spill))).unwrap();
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
    block_on(Box::pin(queue.push(&mut spill, item.clone()))).unwrap();
  }
  let initial_segs = queue.segment_cnt();
  assert!(initial_segs >= 2);

  // Truncate inside a spilled boundary segment (e.g. keep 5 of 20).
  block_on(Box::pin(queue.truncate(5, &mut spill))).unwrap();
  assert_eq!(queue.len(), 5);
  assert!(!spill.released_li.is_empty());

  let kept: Vec<AfterEvent> = block_on(Box::pin(drain_all(&queue, &spill)))
    .into_iter()
    .map(|(_, item)| item)
    .collect();
  assert_eq!(kept, all[..5].to_vec());

  // Pushing more events after truncation works cleanly.
  let extra = event(9, Event::Insert, 0, None, Some(999));
  block_on(Box::pin(queue.push(&mut spill, extra.clone()))).unwrap();
  assert_eq!(queue.len(), 6);
  let after_push: Vec<AfterEvent> = block_on(Box::pin(drain_all(&queue, &spill)))
    .into_iter()
    .map(|(_, item)| item)
    .collect();
  let mut want = all[..5].to_vec();
  want.push(extra);
  assert_eq!(after_push, want);

  // Truncate to zero releases all remaining segments.
  block_on(Box::pin(queue.truncate(0, &mut spill))).unwrap();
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
    block_on(Box::pin(
      queue.push(&mut spill, event(0, Event::Insert, 0, None, Some(i))),
    ))
    .unwrap();
  }
  assert_eq!(queue.segment_cnt(), 2);
  let err = block_on(Box::pin(
    queue.push(&mut spill, event(0, Event::Insert, 0, None, Some(99))),
  ))
  .unwrap_err();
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
  let set = TriggerSet::for_dialect::<PgDialect>(vec![imm, def]).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let row = RowImage::new(vec![OwnedDatum::Int4(7)]);
  let deferred_idx_li = block_on(Box::pin(fx.runner(ReplRole::Origin).after_row_filtered(
    AfterRowInput {
      event: Event::Insert,
      old: None,
      new: Some(&row),
      target_col_li: &[],
      capture: None,
    },
    |trig| trig.deferrable && trig.initially_deferred,
  )))
  .unwrap();
  assert_eq!(
    fx.host.call_li,
    vec![(String::from("a_imm"), Event::Insert)]
  );
  assert_eq!(deferred_idx_li.len(), 1);
  let def_trig = fx.set.trigger(deferred_idx_li[0]).unwrap().clone();
  assert_eq!(def_trig.name.as_str(), "b_def");

  block_on(Box::pin(fx.runner(ReplRole::Origin).fire_single_after_row(
    &def_trig,
    Event::Insert,
    None,
    Some(&row),
  )))
  .unwrap();
  assert_eq!(
    fx.host.call_li,
    vec![
      (String::from("a_imm"), Event::Insert),
      (String::from("b_def"), Event::Insert),
    ]
  );
}

#[test]
fn after_queue_truncate_fault_preserves_counts_and_clears_all_handles() {
  let mut spill = TestSpill::default();
  let mut queue = AfterQueue::new(2048);
  let all: Vec<AfterEvent> = (0..40)
    .map(|i| event(i as u32 % 4, Event::Update, 1, Some(i), Some(i + 100)))
    .collect();
  for item in &all {
    block_on(Box::pin(queue.push(&mut spill, item.clone()))).unwrap();
  }
  let initial_segs = queue.segment_cnt();
  assert!(initial_segs >= 3);

  // Locate a multi-row boundary segment so `target_len` lands strictly inside it.
  let (boundary_idx, target_len, seg_end) = block_on(Box::pin(async {
    let mut cursor = queue.batch_cursor();
    let mut seg_idx = 0_usize;
    while let Some((start_idx, batch)) = cursor.next_batch(&queue, &spill).await.unwrap() {
      if batch.len() >= 2 && seg_idx + 1 < initial_segs {
        return (seg_idx, start_idx + 1, start_idx + batch.len());
      }
      seg_idx += 1;
    }
    panic!("expected multi-row interior segment");
  }));
  let boundary_handle = SpillHandle(boundary_idx as u64);

  // 1. Boundary read failure keeps `handle_li` and row counts consistent with zero leak.
  spill.fail_read_handle = Some(boundary_handle);
  let read_err = block_on(Box::pin(queue.truncate(target_len, &mut spill))).unwrap_err();
  assert!(matches!(read_err, Error::Host(_)), "{read_err:?}");
  assert_eq!(queue.segment_cnt(), boundary_idx + 1);
  assert_eq!(queue.spilled_row_cnt(), seg_end);
  assert_eq!(queue.len(), queue.spilled_row_cnt() + queue.ram_li().len());
  spill.fail_read_handle = None;

  // 2. Boundary decode failure also leaves metadata intact without popping boundary handle.
  let saved_frame = spill.segment_li[boundary_idx].clone();
  spill.segment_li[boundary_idx][0] ^= 0xFF;
  let decode_err = block_on(Box::pin(queue.truncate(target_len, &mut spill))).unwrap_err();
  assert!(matches!(decode_err, Error::Engine(_)), "{decode_err:?}");
  assert_eq!(queue.segment_cnt(), boundary_idx + 1);
  assert_eq!(queue.spilled_row_cnt(), seg_end);
  assert_eq!(queue.len(), queue.spilled_row_cnt() + queue.ram_li().len());
  spill.segment_li[boundary_idx] = saved_frame;

  // 3. Restoring the boundary segment succeeds and `clear` frees every handle once.
  block_on(Box::pin(queue.truncate(target_len, &mut spill))).unwrap();
  assert_eq!(queue.len(), target_len);
  block_on(Box::pin(queue.clear(&mut spill))).unwrap();
  assert!(queue.is_empty());
  let mut released = spill.released_li.clone();
  released.sort();
  let expected_handles: Vec<SpillHandle> = (0..initial_segs as u64).map(SpillHandle).collect();
  assert_eq!(released, expected_handles);
}

fn test_crc32c(data: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
    }
  }
  !crc
}

#[test]
fn gv7_39_after_queue_rejects_illegal_event_images_and_reserved_flags() {
  // 1. Illegal event/image pairings must fail during spill serialization.
  for bad_ev in [
    event(0, Event::Insert, 0, Some(1), Some(2)),
    event(0, Event::Delete, 0, Some(1), Some(2)),
    event(0, Event::Truncate, 0, Some(1), None),
    event(0, Event::Truncate, 0, None, Some(2)),
  ] {
    let mut spill = TestSpill::default();
    let mut queue = AfterQueue::new(1);
    let err = block_on(Box::pin(queue.push(&mut spill, bad_ev))).unwrap_err();
    assert!(matches!(err, Error::Engine(_)));
  }

  // 2. Non-zero reserved high bits (0xF0) and illegal decoded flags fail on segment decode.
  let mut spill = TestSpill::default();
  let mut queue = AfterQueue::new(1);
  let valid = AfterEvent {
    queue_scope: 0,
    event: Event::Update,
    target_col_li_idx: 0,
    old: None,
    new: None,
  };
  block_on(Box::pin(queue.push(&mut spill, valid))).unwrap();
  assert_eq!(spill.segment_li.len(), 1);
  assert_eq!(spill.segment_li[0][4], 0);

  for bad_flags in [0x11_u8, 0x04_u8, 0x0A_u8, 0x07_u8] {
    let mut tampered = spill.segment_li[0].clone();
    // TCF1 (4) + codec (1) + count_le (4) = flags byte offset 9.
    tampered[9] = bad_flags;
    let body_end = tampered.len() - 4;
    let crc = test_crc32c(&tampered[..body_end]);
    tampered[body_end..].copy_from_slice(&crc.to_le_bytes());

    let mut bad_spill = TestSpill::default();
    bad_spill.segment_li.push(tampered);
    let mut cursor = queue.batch_cursor();
    let err = block_on(Box::pin(cursor.next_batch(&queue, &bad_spill))).unwrap_err();
    assert!(matches!(err, Error::Engine(_)));
  }
}
