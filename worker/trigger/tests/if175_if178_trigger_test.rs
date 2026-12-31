use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, NodeId, TenantId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, FnPath, TriggerEvent, TriggerOutcome, WorkerResult,
};
use anydb_worker_trigger::{
  KvTriggerOutbox, OutboxItem, TriggerDispatcher, TriggerErr, TriggerOutbox, WorkerInvoker,
};
use hlc_clock::HlcTs;

struct RecordingSink;

impl ErrorSink for RecordingSink {
  async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
    Ok(())
  }
}

type RecordedEvent = (u64, u64, u8, u64);
type RecordedBatchLi = Rc<RefCell<Vec<Vec<RecordedEvent>>>>;

#[derive(Clone)]
struct ContextRecordingInvoker {
  batch_li: RecordedBatchLi,
}

impl WorkerInvoker for ContextRecordingInvoker {
  async fn invoke_trigger(&self, _path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    self.batch_li.borrow_mut().push(vec![(
      event.event_id,
      event.trace_id,
      event.hop_depth,
      event.ts.physical_ms,
    )]);
    TriggerOutcome::Ack
  }

  async fn invoke_trigger_batch(
    &self,
    _path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    let entries = event_li
      .iter()
      .map(|ev| (ev.event_id, ev.trace_id, ev.hop_depth, ev.ts.physical_ms))
      .collect();
    self.batch_li.borrow_mut().push(entries);
    vec![TriggerOutcome::Ack; event_li.len()]
  }
}

fn make_item(
  tenant_id: u64,
  event_id: u64,
  next_attempt_ms: u64,
  trace_id: u64,
  hop_depth: u8,
  ts_ms: u64,
) -> OutboxItem {
  let tid = TenantId::new(tenant_id).expect("non-zero tenant");
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::S3,
      origin_tenant_id: tid,
      runner_tenant_id: tid,
      trace_id,
      hop_depth,
      truncated: false,
      locator: None,
      source_path: Box::from("s3/b/k"),
      event_kind: Box::from("put"),
      ts: HlcTs::new(ts_ms, 0),
      attempt: 1,
      payload: vec![b'x'; 256],
    },
    tenant_id: tid,
    target_path: FnPath::parse_single(tid, "ops/hook", None).expect("path"),
    is_alert_rule: false,
    next_attempt_ms,
    max_attempts: 3,
    base_backoff_ms: 100,
  }
}

#[hio::test]
async fn if175_thousand_tenants_bounded_poll_and_lazy_decode() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let mut expected = Vec::new();
  let mut txn = kv.begin(None).await.expect("begin");
  for t in 1..=1000_u64 {
    for k in 0..16_u64 {
      let event_id = (t - 1) * 16 + k + 1;
      let due_ms = 1_000 + ((t * 13 + k * 97) % 500);
      let item = make_item(t, event_id, due_ms, event_id, 0, due_ms);
      outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
      expected.push((due_ms, event_id, t));
    }
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");
  expected.sort();
  expected.truncate(16);

  let decoded_before = outbox.decoded_payload_cnt();
  let started = Instant::now();
  let polled = outbox.poll_ready(2_000, 16).await.expect("poll_ready");
  assert!(started.elapsed() < Duration::from_secs(5));
  assert_eq!(polled.len(), 16);
  // Only the 16 selected winners decode full OutboxEnvelope payloads, never T * limit = 16000.
  assert_eq!(outbox.decoded_payload_cnt() - decoded_before, 16);

  let got: Vec<(u64, u64, u64)> = polled
    .iter()
    .map(|item| {
      (
        item.next_attempt_ms,
        item.event.event_id,
        item.event.origin_tenant_id.get(),
      )
    })
    .collect();
  assert_eq!(got, expected);
}

#[hio::test]
async fn if175_handoff_stops_old_node_from_polling_or_claiming() {
  let kv = MemKvStore::new().with_owner(NodeId::new(1));
  let old_outbox = KvTriggerOutbox::new(kv.clone()).with_owner_node(NodeId::new(1));
  let new_outbox = KvTriggerOutbox::new(kv.clone()).with_owner_node(NodeId::new(2));

  let item = make_item(7, 101, 1_000, 10, 0, 1_000);
  let mut txn = kv.begin(None).await.expect("begin");
  old_outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
  txn
    .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");

  let pre_handoff = old_outbox.poll_ready(1_000, 16).await.expect("poll");
  assert_eq!(pre_handoff.len(), 1);

  // Hand off shard ownership to NodeId(2).
  kv.set_owner(NodeId::new(2));
  kv.set_epoch(2);

  assert!(
    old_outbox
      .poll_ready(1_000, 16)
      .await
      .expect("old poll")
      .is_empty()
  );
  assert_eq!(old_outbox.next_due_ms().await.expect("old due"), None);
  assert!(
    old_outbox
      .claim(&pre_handoff[0], 1_000, 5_000)
      .await
      .expect("old claim")
      .is_none()
  );

  let new_ready = new_outbox.poll_ready(1_000, 16).await.expect("new poll");
  assert_eq!(new_ready.len(), 1);
  assert_eq!(new_ready[0].event.event_id, item.event.event_id);
  let claimed = new_outbox
    .claim(&new_ready[0], 1_000, 5_000)
    .await
    .expect("new claim")
    .expect("new node claims promoted item");
  assert_eq!(claimed.event_id, item.event.event_id);
  assert_eq!(claimed.origin_tenant_id, item.event.origin_tenant_id);
  assert_eq!(claimed.next_attempt_ms, 6_000);
}

#[hio::test]
async fn remote_worker_claims_survive_empty_discovery_and_reject_stale_ack() {
  let kv = MemKvStore::new().with_owner(NodeId::new(1));
  let first = KvTriggerOutbox::new(kv.clone()).with_worker_node(NodeId::new(90));
  let second = KvTriggerOutbox::new(kv.clone()).with_worker_node(NodeId::new(92));
  let local = KvTriggerOutbox::new(kv.clone()).with_owner_node(NodeId::new(90));
  assert!(first.poll_ready(1_000, 1).await.unwrap().is_empty());

  let item = make_item(7, 101, 1_000, 10, 0, 1_000);
  let mut txn = kv.begin(None).await.unwrap();
  second.enqueue_in_txn(&mut txn, &item).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  assert!(local.poll_ready(1_000, 1).await.unwrap().is_empty());
  assert!(local.claim(&item, 1_000, 100).await.unwrap().is_none());
  first.refresh_tenants();
  let first_view = first.poll_ready(1_000, 1).await.unwrap();
  let competing_view = second.poll_ready(1_000, 1).await.unwrap();
  assert_eq!(first_view, [item]);
  assert_eq!(competing_view, first_view);
  let claim = first
    .claim(&first_view[0], 1_000, 100)
    .await
    .unwrap()
    .unwrap();
  assert!(
    second
      .claim(&competing_view[0], 1_000, 100)
      .await
      .unwrap()
      .is_none()
  );
  assert!(second.poll_ready(1_099, 1).await.unwrap().is_empty());

  kv.set_owner(NodeId::new(2));
  kv.set_epoch(2);
  let retry = second.poll_ready(1_100, 1).await.unwrap();
  let takeover = second.claim(&retry[0], 1_100, 100).await.unwrap().unwrap();
  assert_ne!(claim.claim_owner, takeover.claim_owner);
  assert_eq!(takeover.claim_gen, claim.claim_gen + 1);
  assert!(matches!(
    first.ack(&claim).await,
    Err(TriggerErr::ClaimFenced)
  ));
  second.ack(&takeover).await.unwrap();
  assert!(first.poll_ready(u64::MAX, 1).await.unwrap().is_empty());
}

#[hio::test]
async fn if178_dispatch_once_isolates_causal_context_and_coalesces_matching() {
  for reverse_order in [false, true] {
    let kv = MemKvStore::new();
    let outbox = KvTriggerOutbox::new(kv.clone());
    let batch_li = Rc::new(RefCell::new(Vec::new()));
    let disp = TriggerDispatcher::new(
      outbox.clone(),
      ContextRecordingInvoker {
        batch_li: Rc::clone(&batch_li),
      },
      RecordingSink,
    );

    let (a, b) = if reverse_order {
      (
        make_item(7, 1, 1000, 200, 2, 1002),
        make_item(7, 2, 1000, 100, 0, 1001),
      )
    } else {
      (
        make_item(7, 1, 1000, 100, 0, 1001),
        make_item(7, 2, 1000, 200, 2, 1002),
      )
    };
    let same_as_a = make_item(
      7,
      3,
      1000,
      a.event.trace_id,
      a.event.hop_depth,
      a.event.ts.physical_ms,
    );

    let mut txn = kv.begin(None).await.expect("begin");
    outbox.enqueue_in_txn(&mut txn, &a).expect("enqueue a");
    outbox.enqueue_in_txn(&mut txn, &b).expect("enqueue b");
    outbox
      .enqueue_in_txn(&mut txn, &same_as_a)
      .expect("enqueue same_as_a");
    txn
      .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
      .await
      .expect("commit");

    let stats = disp.dispatch_once(1000, 16).await.expect("dispatch");
    assert_eq!(stats.delivered, 3);
    assert_eq!(stats.batch_call_cnt, 1);

    let recorded = batch_li.borrow();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
      recorded[0],
      vec![
        (
          1,
          a.event.trace_id,
          a.event.hop_depth,
          a.event.ts.physical_ms
        ),
        (
          3,
          a.event.trace_id,
          a.event.hop_depth,
          a.event.ts.physical_ms
        ),
      ]
    );
    assert_eq!(
      recorded[1],
      vec![(
        2,
        b.event.trace_id,
        b.event.hop_depth,
        b.event.ts.physical_ms
      )]
    );
  }
}

#[derive(Clone)]
struct MultiOwnerKvStore {
  inner: MemKvStore,
}

struct MultiOwnerKvTxn<T> {
  inner: T,
  real_owner_fence: anydb_spi_kv::ShardFence,
}

impl<T: anydb_spi_kv::KvTxn> anydb_spi_kv::KvTxn for MultiOwnerKvTxn<T> {
  fn start_ts(&self) -> hlc_clock::HlcTs {
    self.inner.start_ts()
  }

  async fn get(
    &self,
    key: &[u8],
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(
    &self,
    range: &anydb_spi_kv::KeyRange,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<anydb_spi_kv::KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &anydb_spi_kv::KeyRange,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<anydb_spi_kv::ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> anydb_spi_kv::KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(
    &mut self,
    key: Vec<u8>,
    val: Vec<u8>,
    cond: anydb_spi_kv::WriteCond,
  ) -> anydb_spi_kv::KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> anydb_spi_kv::KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(
    &mut self,
    key: Vec<u8>,
    cond: anydb_spi_kv::WriteCond,
  ) -> anydb_spi_kv::KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: anydb_spi_kv::LockMode,
    wait: anydb_spi_kv::LockWaitPolicy,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> anydb_spi_kv::KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    _fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<anydb_spi_kv::CommitRes> {
    self.inner.commit(&[self.real_owner_fence], deadline).await
  }

  async fn rollback(self) -> anydb_spi_kv::KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for MultiOwnerKvStore {
  type Txn = MultiOwnerKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> anydb_spi_kv::KvResult<anydb_spi_kv::ShardFence> {
    let mut fence = self.inner.shard_fence(key)?;
    if key.len() >= 10 && key[0] == b's' && key[1] == 8 {
      let tid = u64::from_be_bytes(key[2..10].try_into().unwrap_or([0; 8]));
      fence.owner = if tid % 2 == 0 {
        NodeId::new(1)
      } else {
        NodeId::new(2)
      };
    }
    Ok(fence)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &anydb_spi_kv::KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<anydb_spi_kv::KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &anydb_spi_kv::KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<anydb_spi_kv::ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[anydb_spi_kv::WriteItem],
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(
    &self,
    deadline: Option<anydb_spi_type::DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Self::Txn> {
    Ok(MultiOwnerKvTxn {
      inner: self.inner.begin(deadline).await?,
      real_owner_fence: self.inner.shard_fence(b"outbox")?,
    })
  }
}

#[hio::test]
async fn if175_owner_node_filtering_and_heap_limit_truncation_order() {
  // 1. KvTriggerOutbox::with_owner_node isolates even (Node 1) vs odd (Node 2) shards.
  let base_kv = MemKvStore::new();
  let multi_kv = MultiOwnerKvStore {
    inner: base_kv.clone(),
  };
  let outbox_n1 = KvTriggerOutbox::new(multi_kv.clone()).with_owner_node(NodeId::new(1));
  let outbox_n2 = KvTriggerOutbox::new(multi_kv.clone()).with_owner_node(NodeId::new(2));
  let mut txn = base_kv.begin(None).await.expect("begin");
  for tid in 1..=10_u64 {
    let due = 1000 + tid * 10;
    let item = make_item(tid, tid, due, tid, 0, due);
    outbox_n1.enqueue_in_txn(&mut txn, &item).expect("enqueue");
  }
  txn
    .commit(&[base_kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");

  let n1_items = outbox_n1.poll_ready(5000, 16).await.expect("poll n1");
  let n2_items = outbox_n2.poll_ready(5000, 16).await.expect("poll n2");
  assert!(n1_items.iter().all(|it| it.tenant_id.get() % 2 == 0));
  assert!(n2_items.iter().all(|it| it.tenant_id.get() % 2 == 1));
  assert_eq!(n1_items.len(), 5);
  assert_eq!(n2_items.len(), 5);
  assert_eq!(outbox_n1.next_due_ms().await.expect("due n1"), Some(1020));
  assert_eq!(outbox_n2.next_due_ms().await.expect("due n2"), Some(1010));
  // Node 1 cannot claim Node 2's odd tenant item.
  assert!(
    outbox_n1
      .claim(&n2_items[0], 5000, 5000)
      .await
      .expect("cross claim")
      .is_none()
  );
  let own_claimed = outbox_n1
    .claim(&n1_items[0], 5000, 5000)
    .await
    .expect("own claim")
    .expect("node1 claims own partition item");
  assert_eq!(own_claimed.event_id, n1_items[0].event.event_id);
  assert_eq!(
    own_claimed.origin_tenant_id,
    n1_items[0].event.origin_tenant_id
  );
  assert_eq!(own_claimed.next_attempt_ms, 10_000);

  // 2. BinaryHeap truncation across > PAGE_SIZE (4096) rows and (next_attempt_ms, event_id, tenant_id) ties.
  let kv2 = MemKvStore::new();
  let heap_outbox = KvTriggerOutbox::new(kv2.clone());
  let mut expected = Vec::new();
  let mut txn2 = kv2.begin(None).await.expect("begin 2");
  for k in 0..4200_u64 {
    let event_id = k + 1;
    let due = 1000 + (k / 2);
    heap_outbox
      .enqueue_in_txn(&mut txn2, &make_item(1, event_id, due, event_id, 0, due))
      .expect("enq t1");
    expected.push((due, event_id, 1_u64));
  }
  for k in 0..10_u64 {
    let event_id = k + 1;
    let due = 1000 + (k / 2);
    heap_outbox
      .enqueue_in_txn(&mut txn2, &make_item(2, event_id, due, event_id, 0, due))
      .expect("enq t2");
    expected.push((due, event_id, 2_u64));
  }
  txn2
    .commit(&[kv2.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit 2");
  expected.sort();
  expected.truncate(16);

  let before_dec = heap_outbox.decoded_payload_cnt();
  let polled = heap_outbox.poll_ready(10_000, 16).await.expect("poll heap");
  assert_eq!(heap_outbox.decoded_payload_cnt() - before_dec, 16);
  let got: Vec<(u64, u64, u64)> = polled
    .iter()
    .map(|it| (it.next_attempt_ms, it.event.event_id, it.tenant_id.get()))
    .collect();
  assert_eq!(got, expected);
}
