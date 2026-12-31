#![recursion_limit = "256"]
#![cfg(feature = "role-kv")]

#[path = "if264_batch_cdc_fail/support.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};

use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcSource, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::ShardId;
use anydb_srv::server::kv_adapter::NodeKvBackend;
use hlc_clock::HlcTs;
use support::{
  FaultKind, MockLocalStore, SHARD_CNT, seed_local_cdc, setup_backend, setup_local_cdc,
  stagger_per_shard_delay,
};

const CDC_LIMIT: usize = 64;
const PROBE_KEY_CAP: u64 = 100_000;

#[hio::test]
async fn if264_local_cdc_worker_panic_never_returns_partial_events() {
  let local = MockLocalStore::default();
  let store = setup_local_cdc(local.clone(), SHARD_CNT);
  let events = seed_local_cdc(&local, SHARD_CNT);

  stagger_per_shard_delay(&local, SHARD_CNT);
  local.state.borrow_mut().cdc_done_order.clear();
  let page = store
    .poll_cdc(CdcCursor::ZERO, CDC_LIMIT, None)
    .await
    .expect("healthy local cdc");
  assert_eq!(page.event_li, events);
  assert!(!page.has_more);
  let last_cursor = events.last().expect("seeded event").cursor();
  assert_eq!(page.next_cursor, last_cursor);
  let done = local.state.borrow().cdc_done_order.clone();
  assert_eq!(done.len(), events.len());
  assert_ne!(
    done.first(),
    Some(&ShardId(0)),
    "staggered shards must complete out of input order"
  );
  let tail = store
    .poll_cdc(page.next_cursor, CDC_LIMIT, None)
    .await
    .expect("healthy local cdc tail");
  assert!(tail.event_li.is_empty());
  assert_eq!(tail.next_cursor, page.next_cursor);
  local.state.borrow_mut().cdc_delay_ms.clear();

  let mid_cursor = events[6].cursor();
  for cursor in [CdcCursor::ZERO, mid_cursor] {
    for bad_sid in [0_u32, 10, 19] {
      local.state.borrow_mut().cdc_panic_shard = Some(ShardId(u64::from(bad_sid)));
      let err = store
        .poll_cdc(cursor, CDC_LIMIT, None)
        .await
        .expect_err("panicking worker must fail poll_cdc");
      let msg = match err {
        KvErr::Internal(msg) => msg,
        other => panic!("expected internal error, got {other}"),
      };
      assert!(
        msg.contains("worker task failed"),
        "missing worker failure context: {msg}"
      );
      assert!(msg.contains("panicked"), "missing panic context: {msg}");

      local.state.borrow_mut().cdc_panic_shard = None;
      let recovered = store
        .poll_cdc(cursor, CDC_LIMIT, None)
        .await
        .expect("cdc poll after clearing panic");
      let expected: Vec<CdcEvent> = events
        .iter()
        .filter(|ev| ev.cursor() > cursor)
        .cloned()
        .collect();
      assert_eq!(recovered.event_li, expected);
      assert_eq!(
        recovered.next_cursor,
        expected.last().map_or(cursor, CdcEvent::cursor)
      );
    }
  }
}

async fn probe_shard_keys(backend: &NodeKvBackend, shard_cnt: u32) -> Vec<Vec<u8>> {
  let mut by_shard: BTreeMap<ShardId, Vec<u8>> = BTreeMap::new();
  for idx in 0..PROBE_KEY_CAP {
    if by_shard.len() == shard_cnt as usize {
      break;
    }
    let key = format!("probe:{idx:05}").into_bytes();
    let fence = backend.shard_fence(&key).expect("probe shard fence");
    by_shard.entry(fence.shard).or_insert(key);
  }
  assert_eq!(by_shard.len(), shard_cnt as usize, "probe key coverage");
  (0..shard_cnt)
    .map(|sid| {
      by_shard
        .remove(&ShardId(u64::from(sid)))
        .expect("probed shard key")
    })
    .collect()
}

#[derive(Clone, Copy, Debug)]
enum BatchGetMode {
  SingleLatest,
  UnpinnedMulti,
  Leased(HlcTs),
  Txn,
}

async fn assert_batch_get_fault(
  backend: &NodeKvBackend,
  local: &MockLocalStore,
  refs: &[&[u8]],
  bad_shard: ShardId,
  kind: FaultKind,
  mode: BatchGetMode,
) {
  {
    let mut st = local.state.borrow_mut();
    st.reset_batch_counts();
    st.txn_get_fault = Some((bad_shard, kind));
  }
  let err = match mode {
    BatchGetMode::Txn => {
      let tx = backend.begin(None).await.expect("begin fault txn");
      let err = tx
        .batch_get(refs, None)
        .await
        .expect_err("faulted txn batch_get must fail");
      local.state.borrow_mut().txn_get_fault = None;
      tx.rollback().await.expect("rollback fault txn");
      err
    }
    BatchGetMode::SingleLatest | BatchGetMode::UnpinnedMulti => {
      let err = backend
        .batch_get(refs, None, None)
        .await
        .expect_err("faulted unpinned backend batch_get must fail");
      local.state.borrow_mut().txn_get_fault = None;
      err
    }
    BatchGetMode::Leased(read_ts) => {
      let err = backend
        .batch_get(refs, Some(read_ts), None)
        .await
        .expect_err("faulted leased backend batch_get must fail");
      local.state.borrow_mut().txn_get_fault = None;
      err
    }
  };
  let st = local.state.borrow();
  assert_eq!(st.txn_get_calls, 0);
  match mode {
    BatchGetMode::SingleLatest => assert_eq!(st.txn_batch_get_leased_calls, 0),
    BatchGetMode::UnpinnedMulti | BatchGetMode::Leased(_) | BatchGetMode::Txn => {
      assert_eq!(st.txn_batch_get_calls, 0);
    }
  }
  assert!(
    kind.matches(&err),
    "unexpected batch_get error for {kind:?} ({mode:?}): {err}"
  );
}

fn assert_batch_counts(
  local: &MockLocalStore,
  batch_calls: usize,
  leased_calls: usize,
  key_cnt: usize,
) {
  let st = local.state.borrow();
  assert_eq!(st.txn_get_calls, 0);
  assert_eq!(st.txn_batch_get_calls, batch_calls);
  assert_eq!(st.txn_batch_get_leased_calls, leased_calls);
  assert_eq!(st.txn_batch_get_keys, key_cnt);
}

#[hio::test]
async fn if264_remote_multi_shard_faults_never_mask_missing_or_advance_cursor() {
  let local = MockLocalStore::default();
  let (backend, fences, _srv) = setup_backend(SHARD_CNT, local.clone()).await;
  let shard_keys = probe_shard_keys(&backend, SHARD_CNT).await;

  let mut val_map: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  let mut put_li = Vec::with_capacity(shard_keys.len());
  for (sid, key) in shard_keys.iter().enumerate() {
    let val = format!("val:{sid:02}").into_bytes();
    val_map.insert(key.clone(), val.clone());
    put_li.push(WriteItem {
      key: key.clone(),
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    });
  }
  let seed_ts = backend
    .write_batch(&fences, &put_li, None)
    .await
    .expect("seed write_batch");

  let absent_key = b"absent:key".to_vec();
  let mut input_keys: Vec<Vec<u8>> = (0..SHARD_CNT as usize)
    .map(|idx| shard_keys[(idx * 7) % SHARD_CNT as usize].clone())
    .collect();
  input_keys.insert(3, absent_key.clone());
  input_keys.push(shard_keys[4].clone());
  let refs: Vec<&[u8]> = input_keys.iter().map(Vec::as_slice).collect();
  let expected_backend = |keys: &[Vec<u8>]| -> Vec<Option<Vec<u8>>> {
    keys.iter().map(|key| val_map.get(key).cloned()).collect()
  };
  let expected = expected_backend(&input_keys);
  assert_eq!(expected.iter().filter(|val| val.is_none()).count(), 1);

  stagger_per_shard_delay(&local, SHARD_CNT);
  // Single-shard unpinned reads (`read_ts = None`) stay on the unleased `LATEST` fast path.
  let single_refs = [shard_keys[0].as_slice(), shard_keys[0].as_slice()];
  local.state.borrow_mut().reset_batch_counts();
  let got_single = backend
    .batch_get(&single_refs, None, None)
    .await
    .expect("healthy single-shard latest backend batch_get");
  assert_eq!(got_single, vec![val_map.get(&shard_keys[0]).cloned(); 2]);
  assert_batch_counts(&local, 1, 0, 1);

  // Multi-shard unpinned reads (`read_ts = None`) pin a fresh HLC snapshot on the leased path.
  local.state.borrow_mut().reset_batch_counts();
  let got = backend
    .batch_get(&refs, None, None)
    .await
    .expect("healthy multi-shard unpinned backend batch_get");
  assert_eq!(got, expected);
  assert_batch_counts(&local, 0, SHARD_CNT as usize, 21);

  // Pinned reads (`read_ts = Some(seed_ts)`) take the leased snapshot path.
  local.state.borrow_mut().reset_batch_counts();
  let got_leased = backend
    .batch_get(&refs, Some(seed_ts), None)
    .await
    .expect("healthy leased backend batch_get");
  assert_eq!(got_leased, expected);
  assert_batch_counts(&local, 0, SHARD_CNT as usize, 21);

  let mut tx = backend.begin(None).await.expect("begin healthy txn");
  tx.put(shard_keys[1].clone(), b"txn-put".to_vec())
    .expect("stage txn put");
  tx.delete(shard_keys[2].clone()).expect("stage txn delete");
  local.state.borrow_mut().reset_batch_counts();
  let got_tx = tx
    .batch_get(&refs, None)
    .await
    .expect("healthy txn batch_get");
  let mut expected_tx = expected_backend(&input_keys);
  for (slot, key) in input_keys.iter().enumerate() {
    if key == &shard_keys[1] {
      expected_tx[slot] = Some(b"txn-put".to_vec());
    } else if key == &shard_keys[2] {
      expected_tx[slot] = None;
    }
  }
  assert_eq!(got_tx, expected_tx);
  assert_eq!(expected_tx.iter().filter(|val| val.is_none()).count(), 2);
  let expected_tx_shards: BTreeSet<ShardId> = input_keys
    .iter()
    .filter(|k| *k != &shard_keys[1] && *k != &shard_keys[2])
    .filter_map(|k| backend.shard_fence(k).ok().map(|f| f.shard))
    .collect();
  assert_batch_counts(&local, 0, expected_tx_shards.len(), 19);
  tx.rollback().await.expect("rollback healthy txn");

  let mut sorted_keys = shard_keys.clone();
  sorted_keys.sort();
  let expected_cdc: Vec<CdcEvent> = sorted_keys
    .iter()
    .enumerate()
    .map(|(idx, key)| CdcEvent {
      start_ts: seed_ts,
      commit_ts: seed_ts,
      seq: u32::try_from(idx + 1).expect("cdc seq fits u32"),
      txn_source: 0,
      op: CdcOp::Put,
      key: key.clone(),
      val: val_map.get(key).cloned(),
    })
    .collect();
  local.state.borrow_mut().cdc_done_order.clear();
  let page = backend
    .poll_cdc(CdcCursor::ZERO, CDC_LIMIT, None)
    .await
    .expect("healthy remote poll_cdc");
  assert_eq!(page.event_li, expected_cdc);
  assert!(!page.has_more);
  let expected_next = expected_cdc.last().expect("seeded remote cdc").cursor();
  assert_eq!(page.next_cursor, expected_next);
  let done = local.state.borrow().cdc_done_order.clone();
  assert_eq!(done.len(), expected_cdc.len());
  assert_ne!(
    done.first(),
    Some(&ShardId(0)),
    "staggered remote shards must complete out of input order"
  );
  local.state.borrow_mut().cdc_delay_ms.clear();
  local.state.borrow_mut().txn_get_delay_ms.clear();
  let tail = backend
    .poll_cdc(page.next_cursor, CDC_LIMIT, None)
    .await
    .expect("healthy remote cdc tail");
  assert!(tail.event_li.is_empty());
  assert_eq!(tail.next_cursor, page.next_cursor);

  let bad_shards = [ShardId(0), ShardId(10), ShardId(19)];
  for kind in [FaultKind::Unavailable, FaultKind::Internal] {
    for bad_shard in bad_shards {
      let single_ref = [shard_keys[usize::try_from(bad_shard.0).expect("shard idx")].as_slice()];
      assert_batch_get_fault(
        &backend,
        &local,
        &single_ref,
        bad_shard,
        kind,
        BatchGetMode::SingleLatest,
      )
      .await;
      assert_batch_get_fault(
        &backend,
        &local,
        &refs,
        bad_shard,
        kind,
        BatchGetMode::UnpinnedMulti,
      )
      .await;
      assert_batch_get_fault(
        &backend,
        &local,
        &refs,
        bad_shard,
        kind,
        BatchGetMode::Leased(seed_ts),
      )
      .await;
      assert_batch_get_fault(&backend, &local, &refs, bad_shard, kind, BatchGetMode::Txn).await;
    }
  }

  for bad_shard in bad_shards {
    local.state.borrow_mut().poll_cdc_fault = Some((bad_shard, FaultKind::Unavailable));
    let err = backend
      .poll_cdc(CdcCursor::ZERO, CDC_LIMIT, None)
      .await
      .expect_err("faulted remote poll_cdc must fail");
    assert!(
      matches!(err, KvErr::Unavailable(_)),
      "unexpected poll_cdc error for {bad_shard}: {err}"
    );
    local.state.borrow_mut().poll_cdc_fault = None;
    let recovered = backend
      .poll_cdc(CdcCursor::ZERO, CDC_LIMIT, None)
      .await
      .expect("remote poll_cdc after clearing fault");
    assert_eq!(recovered.event_li, expected_cdc);
    assert_eq!(recovered.next_cursor, expected_next);
  }
}
