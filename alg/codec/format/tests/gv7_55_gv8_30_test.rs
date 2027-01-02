use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, Manifest, ManifestCheckpoint, ManifestLimits, ManifestLoadErr,
  SstMeta, join_bounded, load_manifest_with_edits,
};

fn block_on_manual<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
      return val;
    }
  }
}

#[test]
fn gv7_55_load_manifest_rejects_duplicate_edit_seq_across_distinct_keys() {
  let res = block_on_manual(load_manifest_with_edits(
    9,
    ManifestLimits::default(),
    || async { Ok::<Option<(u64, Vec<u8>)>, ()>(None) },
    |_| async {
      Ok::<Vec<(u64, String)>, ()>(vec![
        (1, String::from("edit/000001_a")),
        (1, String::from("edit/000001_b")),
      ])
    },
    |_| async { Ok::<Option<Vec<u8>>, ()>(None) },
  ));
  assert!(matches!(
    res,
    Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(_)))
  ));
}

#[test]
fn gv7_55_backup_span_meta_indexes_large_sst_and_checkpoint_sets() {
  let mut sst_li = Vec::with_capacity(512);
  let mut checkpoints = Vec::with_capacity(16);
  for id in 1..=512_u64 {
    sst_li.push(SstMeta::new(
      id,
      0,
      (vec![0; 16], vec![1; 16]),
      1024,
      10,
      FilterKeyDomain::FullKey,
    ));
  }
  for c in 0..16_u64 {
    checkpoints.push(ManifestCheckpoint {
      id: c + 1,
      manifest_seq: 1,
      expire_wall_ms: 9_000,
      sst_id_li: (1..=512).collect(),
    });
  }
  let manifest = Manifest {
    shard_id: 3,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 513,
    wal_flushed_seq: 10,
    low_watermark_seq: 1,
    sst_li,
    checkpoints,
    reserved_sst_floor: 0,
    wal_replay_seq: 11,
  };
  let span = manifest.backup_span_meta(10, 1_000).unwrap();
  assert_eq!(span.sst_obj_li.len(), 512);
  assert_eq!(span.checkpoint_sst_obj_li.len(), 512);
}

#[test]
fn gv8_30_join_bounded_uses_sliding_window_without_chunk_hol_blocking() {
  let items = [20_usize, 1, 1, 1, 1];
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let finished_fast = Cell::new(0_usize);

  // Item 0 stays pending for 20 polls; with concurrency=2 and sliding-window scheduling,
  // all 4 fast items complete within 5 polls while item 0 is still pending!
  let fut = join_bounded(&items, 2, |&item| {
    let mut rem = item;
    let fast_counter = &finished_fast;
    async move {
      poll_fn(move |_| {
        if rem == 0 {
          if item == 1 {
            fast_counter.set(fast_counter.get() + 1);
          }
          Poll::Ready(Ok::<usize, ()>(item))
        } else {
          rem -= 1;
          Poll::Pending
        }
      })
      .await
    }
  });
  let mut pinned = pin!(fut);

  for _ in 0..5 {
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
  }
  assert_eq!(finished_fast.get(), 4);

  let out = loop {
    if let Poll::Ready(res) = pinned.as_mut().poll(&mut cx) {
      break res;
    }
  };
  assert_eq!(out, Ok(vec![20, 1, 1, 1, 1]));
}
