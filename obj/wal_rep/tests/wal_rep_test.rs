use core::future::{Future, pending};
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::{MemObjStore, conformance::verify_obj_store};
use anydb_obj_wal_rep::{ReplicaNode, ReplicaProbe, WalRepStore, probe_replica};
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{Runtime, spawn_local, time::sleep};

fn make_group() -> WalRepStore<MemObjStore> {
  WalRepStore::with_writer_id(
    vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r1", MemObjStore::new()),
      ReplicaNode::new("r2", MemObjStore::new()),
    ],
    1,
  )
  .unwrap()
}

#[test]
fn rejects_invalid_replica_topology() {
  let even_err = WalRepStore::with_writer_id(
    vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r1", MemObjStore::new()),
    ],
    1,
  )
  .err()
  .unwrap();
  assert!(matches!(
    even_err,
    ObjErr::Backend(ref msg) if msg.contains("odd and >= 3")
  ));
  let dup_err = WalRepStore::with_writer_id(
    vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r2", MemObjStore::new()),
    ],
    1,
  )
  .err()
  .unwrap();
  assert!(matches!(
    dup_err,
    ObjErr::Backend(ref msg) if msg.contains("duplicate or empty replica id")
  ));
  let zero_err = WalRepStore::with_writer_id(
    vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r1", MemObjStore::new()),
      ReplicaNode::new("r2", MemObjStore::new()),
    ],
    0,
  )
  .err()
  .unwrap();
  assert!(matches!(
    zero_err,
    ObjErr::InvalidArg(ref msg) if msg.contains("writer_id")
  ));
}

#[test]
fn quorum_survives_single_replica_fault_and_enforces_epoch_fence() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let wal = make_group();
    assert_eq!(wal.quorum(), 2);

    let key = ObjKey::parse("wal/shard-7/0001.wal").unwrap();
    let payload = b"manifest-epoch-5-payload";
    assert_eq!(
      wal.fence_epoch("shard-7", Epoch(5)).await.unwrap(),
      Epoch(5)
    );

    // Stale epoch is hard-rejected by quorum fencing.
    assert!(matches!(
      wal.fence_epoch("shard-7", Epoch(5)).await,
      Err(ObjErr::StaleEpoch { .. })
    ));
    assert!(matches!(
      wal
        .put(&key, b"stale", PutCond::fence("shard-7", Epoch(4)))
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    // Single replica outage still permits quorum writes, reads, and range reads.
    assert!(wal.set_online("r2", false));
    wal
      .put(&key, payload, PutCond::fence("shard-7", Epoch(5)))
      .await
      .unwrap();
    assert_eq!(wal.get(&key).await.unwrap().data, payload);
    assert_eq!(
      wal
        .range_read(&key, RangeSpec { off: 9, len: 7 })
        .await
        .unwrap(),
      b"epoch-5"
    );

    // A second replica failure breaks quorum and rejects writes cleanly.
    assert!(wal.set_online("r1", false));
    assert!(matches!(
      wal.put(&key, b"no-quorum", PutCond::overwrite()).await,
      Err(ObjErr::QuorumUnavailable(_))
    ));

    // Bringing r2 back restores quorum (r0 + r2); fence advances to epoch 6.
    assert!(wal.set_online("r2", true));
    assert_eq!(
      wal.fence_epoch("shard-7", Epoch(6)).await.unwrap(),
      Epoch(6)
    );
    assert!(matches!(
      wal
        .put(&key, b"old-5", PutCond::fence("shard-7", Epoch(5)))
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));
  }));
}

#[test]
fn wal_rep_passes_obj_store_conformance() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let wal = make_group();
    verify_obj_store(&wal).await.unwrap();
  }));
}

#[derive(Clone)]
struct TrackReplica {
  inner: MemObjStore,
  tamper_put_checksum: Rc<Cell<bool>>,
  put_delay_ms: Rc<Cell<u64>>,
  pre_first_chunk_delay_ms: Rc<Cell<u64>>,
  early_truncate_after_chunks: Rc<Cell<Option<usize>>>,
  fail_get_stream_corrupt: Rc<Cell<bool>>,
  get_cnt: Rc<Cell<usize>>,
  scan_cnt: Rc<Cell<usize>>,
  batch_cnt: Rc<Cell<usize>>,
  stall_scan: Rc<Cell<bool>>,
  record_chunk_ptrs: Rc<Cell<bool>>,
  chunk_ptrs: Rc<RefCell<Vec<usize>>>,
  put_gate_key: Rc<RefCell<Option<String>>>,
  put_gate_hit: Rc<Cell<bool>>,
  put_gate_open: Rc<Cell<bool>>,
}

impl TrackReplica {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      tamper_put_checksum: Rc::new(Cell::new(false)),
      put_delay_ms: Rc::new(Cell::new(0)),
      pre_first_chunk_delay_ms: Rc::new(Cell::new(0)),
      early_truncate_after_chunks: Rc::new(Cell::new(None)),
      fail_get_stream_corrupt: Rc::new(Cell::new(false)),
      get_cnt: Rc::new(Cell::new(0)),
      scan_cnt: Rc::new(Cell::new(0)),
      batch_cnt: Rc::new(Cell::new(0)),
      stall_scan: Rc::new(Cell::new(false)),
      record_chunk_ptrs: Rc::new(Cell::new(false)),
      chunk_ptrs: Rc::new(RefCell::new(Vec::new())),
      put_gate_key: Rc::new(RefCell::new(None)),
      put_gate_hit: Rc::new(Cell::new(false)),
      put_gate_open: Rc::new(Cell::new(true)),
    }
  }

  /// Shares an existing backing store while keeping an independent put gate.
  fn sharing(inner: MemObjStore) -> Self {
    Self {
      inner,
      ..Self::new()
    }
  }

  /// Parks every `put` for `key` until [`Self::open_put_gate`] is called.
  fn arm_put_gate(&self, key: &str) {
    *self.put_gate_key.borrow_mut() = Some(key.to_owned());
    self.put_gate_hit.set(false);
    self.put_gate_open.set(false);
  }

  fn open_put_gate(&self) {
    self.put_gate_open.set(true);
  }

  async fn park_put(&self, key: &ObjKey) {
    let armed = self.put_gate_key.borrow().as_deref() == Some(key.as_str());
    if !armed || self.put_gate_open.get() {
      return;
    }
    self.put_gate_hit.set(true);
    while !self.put_gate_open.get() {
      sleep(Duration::from_millis(1)).await;
    }
  }
}

impl ObjStore for TrackReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.park_put(key).await;
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    let counter = match req {
      ReadPageReq::Scan(_) => &self.scan_cnt,
      ReadPageReq::KeyList(_) => &self.batch_cnt,
    };
    counter.set(counter.get() + 1);
    if matches!(req, ReadPageReq::Scan(_)) && self.stall_scan.get() {
      pending::<()>().await;
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for TrackReplica {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let pre_delay = self.pre_first_chunk_delay_ms.get();
    if pre_delay > 0 {
      sleep(Duration::from_millis(pre_delay)).await;
    }
    if let Some(limit) = self.early_truncate_after_chunks.get() {
      let mut buf = Vec::new();
      for _ in 0..limit {
        let Some(chunk) = next_chunk().await? else {
          break;
        };
        buf.extend_from_slice(&chunk);
      }
      let mut meta = self.inner.put(&init.key, &buf, init.cond).await?;
      meta.checksum = Checksum::new(meta.checksum.alg, meta.checksum.value ^ 0x1357_2468);
      return Ok(meta);
    }
    let delay = self.put_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let mut meta = if self.record_chunk_ptrs.get() {
      let ptrs = Rc::clone(&self.chunk_ptrs);
      self
        .inner
        .put_stream(init, move || {
          let fut = next_chunk();
          let ptrs = Rc::clone(&ptrs);
          async move {
            let chunk = fut.await?;
            if let Some(ref c) = chunk {
              ptrs.borrow_mut().push(c.as_ptr() as usize);
            }
            Ok(chunk)
          }
        })
        .await?
    } else {
      self.inner.put_stream(init, next_chunk).await?
    };
    if self.tamper_put_checksum.get() {
      meta.checksum = Checksum::new(meta.checksum.alg, meta.checksum.value ^ 0xDEAD_BEEF);
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    if self.fail_get_stream_corrupt.get() {
      return Err(ObjErr::Corrupt {
        expected: 0x1111_2222,
        actual: 0x9999_8888,
      });
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_tracked_group() -> (WalRepStore<TrackReplica>, Vec<TrackReplica>) {
  let reps: Vec<TrackReplica> = (0..3).map(|_| TrackReplica::new()).collect();
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  (WalRepStore::with_writer_id(nodes, 1).unwrap(), reps)
}

#[hio::test]
async fn rv24_04_put_stream_keeps_slow_healthy_replica_when_fast_replica_returns_corrupt_meta() {
  let (wal, reps) = make_tracked_group();
  reps[0].tamper_put_checksum.set(true);
  reps[2].put_delay_ms.set(15);

  let key = ObjKey::parse("rv24/put/quorum").unwrap();
  let payload: Vec<u8> = (0..16_384).map(|i| ((i * 17 + 3) & 0xff) as u8).collect();
  let chunks: Vec<Vec<u8>> = payload.chunks(4096).map(<[u8]>::to_vec).collect();
  let mut idx = 0_usize;

  let meta = wal
    .put_stream(
      StreamPutInit::new(key.clone(), PutCond::if_absent()),
      || {
        let out = chunks.get(idx).cloned();
        idx += 1;
        async move { Ok(out) }
      },
    )
    .await
    .unwrap();
  assert_eq!(meta.size_byte, payload.len() as u64);
  assert_eq!(meta.checksum, Checksum::crc32c(&payload));
  assert_eq!(wal.get(&key).await.unwrap().data, payload);
}

#[hio::test]
async fn rv24_04_get_stream_fails_over_on_holder_error_without_blind_nonholder_fallback() {
  let (wal, reps) = make_tracked_group();
  let key = ObjKey::parse("rv24/get/failover").unwrap();
  let payload = b"holder-failover-stream-payload-verified";

  // Commit with r2 offline so only r0 and r1 are committed holders.
  assert!(wal.set_online("r2", false));
  wal.put(&key, payload, PutCond::if_absent()).await.unwrap();
  assert!(wal.set_online("r2", true));

  // Inject pre-first-byte Corrupt error on r0; get_stream must fail over to r1.
  reps[0].fail_get_stream_corrupt.set(true);
  let mut out = Vec::new();
  let n = wal
    .get_stream(StreamGetReq::new(key.clone()), |chunk| {
      out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(n, payload.len() as u64);
  assert_eq!(out.as_slice(), payload);

  // If both committed holders (r0, r1) fail on get_stream while r2 (non-holder) stays online,
  // get_stream must fail explicitly instead of blindly falling back to non-holder r2.
  reps[1].fail_get_stream_corrupt.set(true);
  assert!(matches!(
    wal
      .get_stream(StreamGetReq::new(key), |_| async { Ok(()) })
      .await,
    Err(ObjErr::Corrupt { .. })
  ));
}

#[hio::test]
async fn rv24_04_list_page_avoids_n_plus_1_per_key_quorum_reads() {
  let (wal, reps) = make_tracked_group();
  for i in 0..20_u32 {
    let key = ObjKey::parse(&format!("item/{i:02}")).unwrap();
    wal
      .put(&key, format!("val-{i:02}").as_bytes(), PutCond::if_absent())
      .await
      .unwrap();
  }
  for r in &reps {
    r.get_cnt.set(0);
  }

  let page = wal
    .list_page(&ListPageReq::prefix("item/", 20))
    .await
    .unwrap();
  assert_eq!(page.item_li.len(), 20);
  for (i, item) in page.item_li.iter().enumerate() {
    assert_eq!(item.key.as_str(), format!("item/{i:02}"));
    assert_eq!(item.size_byte, 6);
  }
  let total_meta_gets: usize = reps.iter().map(|r| r.get_cnt.get()).sum();
  assert!(
    total_meta_gets <= 20,
    "expected <= 1 single-replica slot read per agreed key (<= 20), got {total_meta_gets}"
  );
}

#[hio::test]
async fn rv34_01_early_truncated_replica_does_not_evict_healthy_slow_replica() {
  let (wal, reps) = make_tracked_group();
  // r0 returns early Ok(bad_meta) after chunk 0 without pulling remaining chunks or EOF.
  reps[0].early_truncate_after_chunks.set(Some(1));
  // r2 delays before pulling chunk 0 so r1 advances through the max_inflight=2 window first.
  reps[2].pre_first_chunk_delay_ms.set(15);

  let key = ObjKey::parse("rv34/early-trunc/quorum").unwrap();
  let payload: Vec<u8> = (0..16_384).map(|i| ((i * 23 + 5) & 0xff) as u8).collect();
  let chunks: Vec<Vec<u8>> = payload.chunks(4096).map(<[u8]>::to_vec).collect();
  let mut idx = 0_usize;

  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent());
  init.chunk_byte = 4096;
  init.max_inflight = 2;
  let meta = wal
    .put_stream(init, || {
      let out = chunks.get(idx).cloned();
      idx += 1;
      async move { Ok(out) }
    })
    .await
    .unwrap();
  assert_eq!(meta.size_byte, payload.len() as u64);
  assert_eq!(meta.checksum, Checksum::crc32c(&payload));
  assert_eq!(wal.get(&key).await.unwrap().data, payload);
}

#[hio::test]
async fn rv34_01_two_early_truncated_replicas_fail_quorum_immediately() {
  let (wal, reps) = make_tracked_group();
  reps[0].early_truncate_after_chunks.set(Some(1));
  reps[1].early_truncate_after_chunks.set(Some(1));

  let key = ObjKey::parse("rv34/early-trunc/fail").unwrap();
  let payload: Vec<u8> = (0..16_384).map(|i| ((i * 19 + 1) & 0xff) as u8).collect();
  let chunks: Vec<Vec<u8>> = payload.chunks(4096).map(<[u8]>::to_vec).collect();
  let idx = Rc::new(Cell::new(0_usize));

  let mut init = StreamPutInit::new(key, PutCond::if_absent());
  init.chunk_byte = 4096;
  init.max_inflight = 2;
  let err = wal
    .put_stream(init, || {
      let i = idx.get();
      idx.set(i + 1);
      let out = chunks.get(i).cloned();
      async move { Ok(out) }
    })
    .await
    .unwrap_err();
  assert!(matches!(err, ObjErr::QuorumUnavailable(_)));
  // Quorum broke right after chunk 0 before EOF/tail chunks were pulled.
  assert!(
    idx.get() <= 2,
    "expected early abort before draining tail chunks, pulled {}",
    idx.get()
  );
}

#[hio::test]
async fn r2l5_08_attempt_seq_preserves_distinct_writer_id_namespace() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let make_nodes = || {
    backing
      .iter()
      .enumerate()
      .map(|(i, b)| ReplicaNode::new(format!("r{i}"), b.clone()))
      .collect::<Vec<_>>()
  };
  let w1 = WalRepStore::with_writer_id(make_nodes(), 1).unwrap();
  let w2 = WalRepStore::with_writer_id(make_nodes(), 2).unwrap();
  let key = ObjKey::parse("r2l5_08/writer-seq").unwrap();

  w1.put(&key, b"w1-a0", PutCond::overwrite()).await.unwrap();
  w1.put(&key, b"w1-a1", PutCond::overwrite()).await.unwrap();
  w2.put(&key, b"w2-a0", PutCond::overwrite()).await.unwrap();
  w2.put(&key, b"w2-a1", PutCond::overwrite()).await.unwrap();

  let page = backing[0]
    .list_page(&ListPageReq::prefix("d/", 64))
    .await
    .unwrap();
  let mut keys: Vec<&str> = page.item_li.iter().map(|m| m.key.as_str()).collect();
  keys.sort_unstable();
  keys.dedup();
  assert_eq!(
    keys.len(),
    4,
    "expected 4 distinct compact blob keys across (writer_id, attempt_seq): {keys:?}"
  );
  let mut payloads = Vec::with_capacity(4);
  for meta in &page.item_li {
    let k = meta.key.as_str();
    assert!(k.starts_with("d/") && k.ends_with("/r2l5_08/writer-seq"));
    let prefix_len = k.len() - "r2l5_08/writer-seq".len();
    assert!(
      prefix_len <= 16,
      "compact blob_key prefix exceeded 16B: {k} (len={prefix_len})"
    );
    payloads.push(backing[0].get(&meta.key).await.unwrap().data);
  }
  payloads.sort();
  assert_eq!(
    payloads,
    vec![
      b"w1-a0".to_vec(),
      b"w1-a1".to_vec(),
      b"w2-a0".to_vec(),
      b"w2-a1".to_vec(),
    ]
  );
  assert_eq!(w1.get(&key).await.unwrap().data, b"w2-a1");
}

#[hio::test]
async fn r3l5_03_put_stream_fanout_moves_last_replica_chunk_within_n_minus_1_copies() {
  let (wal, reps) = make_tracked_group();
  for rep in &reps {
    rep.record_chunk_ptrs.set(true);
  }
  let c0 = vec![b'a'; 64];
  let c1 = vec![b'b'; 96];
  let c2 = vec![b'c'; 128];
  let sent_ptrs = [
    c0.as_ptr() as usize,
    c1.as_ptr() as usize,
    c2.as_ptr() as usize,
  ];
  let expected = [c0.as_slice(), c1.as_slice(), c2.as_slice()].concat();

  let chunks = RefCell::new(VecDeque::from(vec![c0, c1, c2]));
  let key = ObjKey::parse("r3l5_03/stream-move").unwrap();
  let meta = wal
    .put_stream(
      StreamPutInit::new(key.clone(), PutCond::if_absent()),
      || async { Ok(chunks.borrow_mut().pop_front()) },
    )
    .await
    .unwrap();
  assert_eq!(meta.size_byte, expected.len() as u64);
  assert_eq!(wal.get(&key).await.unwrap().data, expected);

  // Across N = 3 replicas, at most N - 1 replicas receive cloned buffers per chunk;
  // the last active consumer receives the moved Vec<u8> at the exact source pointer.
  for (chunk_idx, &src_ptr) in sent_ptrs.iter().enumerate() {
    let mut zero_copy_moves = 0_usize;
    let mut cloned_deliveries = 0_usize;
    for rep in &reps {
      let ptrs = rep.chunk_ptrs.borrow();
      if let Some(&got_ptr) = ptrs.get(chunk_idx) {
        if got_ptr == src_ptr {
          zero_copy_moves += 1;
        } else {
          cloned_deliveries += 1;
        }
      }
    }
    assert_eq!(
      zero_copy_moves, 1,
      "chunk {chunk_idx} expected exact zero-copy move to last replica"
    );
    assert!(
      cloned_deliveries < reps.len(),
      "chunk {chunk_idx} exceeded N - 1 copies: {cloned_deliveries}"
    );
  }
}

#[hio::test]
async fn st1_01_quorum_scan_batches_slot_and_payload_reads() -> ObjResult<()> {
  let (wal, reps) = make_tracked_group();
  let mut expected = Vec::new();
  for i in 0..32_u8 {
    let key = ObjKey::parse(&format!("catalog/{i:02}"))?;
    let data = vec![i; 24];
    let meta = wal.put(&key, &data, PutCond::if_absent()).await?;
    expected.push(ObjData { meta, data });
  }
  for replica in &reps {
    replica.get_cnt.set(0);
  }
  let scan = ListPageReq::prefix("catalog/", 32);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li, expected);
  assert!(page.next_cursor.is_none());
  assert_eq!(
    reps.iter().map(|r| r.scan_cnt.get()).sum::<usize>(),
    wal.quorum()
  );
  assert_eq!(reps.iter().map(|r| r.batch_cnt.get()).sum::<usize>(), 1);
  assert!(reps.iter().all(|r| r.get_cnt.get() == 0));
  Ok(())
}

#[hio::test]
async fn st1_01_quorum_scan_respects_short_pages_and_committed_tombstones() -> ObjResult<()> {
  let wal = make_group();
  let mut expected = Vec::new();
  for i in 0..47_u8 {
    let absent = if i % 2 == 0 { "r0" } else { "r1" };
    assert!(wal.set_online(absent, false));
    let key = ObjKey::parse(&format!("catalog/{i:02}"))?;
    let data = vec![i; 16];
    let meta = wal.put(&key, &data, PutCond::if_absent()).await?;
    if i % 5 == 0 {
      assert!(wal.delete(&key, DeleteCond::any()).await?);
    } else {
      expected.push(ObjData { meta, data });
    }
    assert!(wal.set_online(absent, true));
  }
  let mut scan = ListPageReq::prefix("catalog/", 17);
  let mut actual = Vec::new();
  loop {
    let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
    assert!(page.item_li.len() <= scan.limit);
    actual.extend(page.item_li);
    let Some(next) = page.next_cursor else { break };
    assert!(scan.start_after.as_ref().is_none_or(|prev| prev < &next));
    scan.start_after = Some(next);
  }
  assert_eq!(actual, expected);
  assert!(wal.set_online("r0", false));
  assert!(wal.set_online("r2", false));
  assert!(matches!(
    wal.read_page(ReadPageReq::Scan(&scan)).await,
    Err(ObjErr::QuorumUnavailable(_))
  ));
  Ok(())
}

#[hio::test]
async fn st1_01_returning_replica_does_not_trigger_redundant_per_key_repair() -> ObjResult<()> {
  let (wal, reps) = make_tracked_group();
  assert!(wal.set_online("r0", false));
  let mut expected = Vec::new();
  for i in 0..32_u8 {
    let key = ObjKey::parse(&format!("recover/{i:02}"))?;
    let data = vec![i; 8];
    let meta = wal.put(&key, &data, PutCond::if_absent()).await?;
    expected.push(ObjData { meta, data });
  }
  assert!(wal.set_online("r0", true));
  for replica in &reps {
    replica.get_cnt.set(0);
  }
  // The first two responders disagree. The third page proves an existing majority.
  let scan = ListPageReq::prefix("recover/", 32);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li, expected);
  assert!(reps.iter().all(|r| r.get_cnt.get() == 0));
  assert!(reps.iter().all(|r| r.scan_cnt.get() == 1));
  assert_eq!(reps.iter().map(|r| r.batch_cnt.get()).sum::<usize>(), 1);
  Ok(())
}

#[hio::test]
async fn st1_01_missing_page_peer_allows_required_repair_without_waiting() -> ObjResult<()> {
  let (wal, reps) = make_tracked_group();
  let wal = wal.with_resolve_budget(Duration::ZERO);
  assert!(wal.set_online("r0", false));
  let key = ObjKey::parse("repair/only")?;
  let meta = wal.put(&key, b"value", PutCond::if_absent()).await?;
  assert!(wal.set_online("r0", true));
  reps[2].stall_scan.set(true);
  for replica in &reps {
    replica.get_cnt.set(0);
  }
  let scan = ListPageReq::prefix("repair/", 1);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li.len(), 1);
  assert_eq!(page.item_li[0].meta, meta);
  assert_eq!(page.item_li[0].data, b"value");
  assert_eq!(reps[2].scan_cnt.get(), 1);
  // This read protects the compare-and-swap of the one missing slot.
  assert_eq!(reps[0].get_cnt.get(), 1);
  assert_eq!(reps[1].get_cnt.get() + reps[2].get_cnt.get(), 0);
  assert!(matches!(
    probe_replica(&reps[0].inner, &key).await?,
    ReplicaProbe::Committed { ver, data } if ver.seq == meta.version && data == b"value"
  ));
  Ok(())
}

/// Builds two independent writers over one shared 3-replica backend; the first writer is gated.
fn make_gated_pair() -> (
  WalRepStore<TrackReplica>,
  WalRepStore<TrackReplica>,
  Vec<TrackReplica>,
) {
  let reps: Vec<TrackReplica> = (0..3).map(|_| TrackReplica::new()).collect();
  let gated_nodes = (0..3)
    .map(|i| ReplicaNode::new(format!("r{i}"), reps[i].clone()))
    .collect();
  let peer_nodes = (0..3)
    .map(|i| {
      ReplicaNode::new(
        format!("r{i}"),
        TrackReplica::sharing(reps[i].inner.clone()),
      )
    })
    .collect();
  (
    WalRepStore::with_writer_id(gated_nodes, 1).unwrap(),
    WalRepStore::with_writer_id(peer_nodes, 2).unwrap(),
    reps,
  )
}

/// Blocks until every replica parked a `put`, failing instead of hanging forever.
async fn wait_put_gates(reps: &[TrackReplica]) {
  for _ in 0..2_000 {
    if reps.iter().all(|r| r.put_gate_hit.get()) {
      return;
    }
    sleep(Duration::from_millis(1)).await;
  }
  panic!("put gate was never reached");
}

#[hio::test]
async fn hi2_111_any_delete_converges_when_peer_delete_wins_the_race() -> ObjResult<()> {
  let (gated, peer, reps) = make_gated_pair();
  let key = ObjKey::parse("sys/pool/repair/hi2_111/delete-race")?;
  gated.put(&key, b"marker", PutCond::overwrite()).await?;
  let mkey = format!("m/{}", key.as_str());
  for rep in &reps {
    rep.arm_put_gate(&mkey);
  }
  let (gwal, gkey) = (gated.clone(), key.clone());
  let loser = spawn_local(async move { gwal.delete(&gkey, DeleteCond::any()).await });
  wait_put_gates(&reps).await;
  // The peer commits its tombstone while the local delete is parked mid-prepare.
  let peer_res = peer.delete(&key, DeleteCond::any()).await;
  for rep in &reps {
    rep.open_put_gate();
  }
  assert!(peer_res?);
  let res = loser.await.unwrap();
  assert!(matches!(res, Ok(false)), "loser must converge: {res:?}");
  assert!(matches!(peer.get(&key).await, Err(ObjErr::NotFound)));
  Ok(())
}

#[hio::test]
async fn hi2_111_any_delete_retries_when_peer_put_advances_the_version() -> ObjResult<()> {
  let (gated, peer, reps) = make_gated_pair();
  let key = ObjKey::parse("sys/pool/repair/hi2_111/put-race")?;
  gated.put(&key, b"marker", PutCond::overwrite()).await?;
  let mkey = format!("m/{}", key.as_str());
  for rep in &reps {
    rep.arm_put_gate(&mkey);
  }
  let (gwal, gkey) = (gated.clone(), key.clone());
  let deleter = spawn_local(async move { gwal.delete(&gkey, DeleteCond::any()).await });
  wait_put_gates(&reps).await;
  // The peer publishes a higher live version before the parked delete commits.
  let bumped = peer.put(&key, b"marker-v2", PutCond::overwrite()).await;
  for rep in &reps {
    rep.open_put_gate();
  }
  assert_eq!(bumped?.version, 2);
  assert!(deleter.await.unwrap()?);
  assert!(matches!(peer.get(&key).await, Err(ObjErr::NotFound)));
  Ok(())
}
