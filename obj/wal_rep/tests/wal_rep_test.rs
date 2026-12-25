use core::future::Future;
use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_mock_obj::{MemObjStore, conformance::verify_obj_store};
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  Checksum, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

fn make_group() -> WalRepStore<MemObjStore> {
  WalRepStore::new(vec![
    ReplicaNode::new("r0", MemObjStore::new()),
    ReplicaNode::new("r1", MemObjStore::new()),
    ReplicaNode::new("r2", MemObjStore::new()),
  ])
  .unwrap()
}

#[test]
fn rejects_invalid_replica_topology() {
  assert!(
    WalRepStore::new(vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r1", MemObjStore::new()),
    ])
    .is_err()
  );
  assert!(
    WalRepStore::new(vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r2", MemObjStore::new()),
    ])
    .is_err()
  );
}

#[test]
fn quorum_survives_single_replica_fault_and_enforces_epoch_fence() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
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
    assert!(
      wal
        .put(&key, b"no-quorum", PutCond::overwrite())
        .await
        .is_err()
    );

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
  });
}

#[test]
fn wal_rep_passes_obj_store_conformance() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let wal = make_group();
    verify_obj_store(&wal).await.unwrap();
  });
}

#[derive(Clone)]
struct TrackReplica {
  inner: MemObjStore,
  tamper_put_checksum: Rc<Cell<bool>>,
  put_delay_ms: Rc<Cell<u64>>,
  fail_get_stream_corrupt: Rc<Cell<bool>>,
  get_cnt: Rc<Cell<usize>>,
}

impl TrackReplica {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      tamper_put_checksum: Rc::new(Cell::new(false)),
      put_delay_ms: Rc::new(Cell::new(0)),
      fail_get_stream_corrupt: Rc::new(Cell::new(false)),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for TrackReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for TrackReplica {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let delay = self.put_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let mut meta = self.inner.put_stream(init, next_chunk).await?;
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
  (WalRepStore::new(nodes).unwrap(), reps)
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
    .put_stream(StreamPutInit::new(key.clone(), PutCond::if_absent()), || {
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

  let page = wal.list_page(&ListPageReq::prefix("item/", 20)).await.unwrap();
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
