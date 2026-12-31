use core::future::{Future, pending};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

pub(super) fn make_group() -> WalRepStore<MemObjStore> {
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

#[derive(Clone)]
pub(super) struct TrackReplica {
  pub(super) inner: MemObjStore,
  pub(super) tamper_put_checksum: Rc<Cell<bool>>,
  pub(super) put_delay_ms: Rc<Cell<u64>>,
  pub(super) pre_first_chunk_delay_ms: Rc<Cell<u64>>,
  pub(super) early_truncate_after_chunks: Rc<Cell<Option<usize>>>,
  pub(super) fail_get_stream_corrupt: Rc<Cell<bool>>,
  pub(super) get_cnt: Rc<Cell<usize>>,
  pub(super) scan_cnt: Rc<Cell<usize>>,
  pub(super) batch_cnt: Rc<Cell<usize>>,
  pub(super) stall_scan: Rc<Cell<bool>>,
  pub(super) record_chunk_ptrs: Rc<Cell<bool>>,
  pub(super) chunk_ptrs: Rc<RefCell<Vec<usize>>>,
  put_gate_key: Rc<RefCell<Option<String>>>,
  put_gate_hit: Rc<Cell<bool>>,
  put_gate_open: Rc<Cell<bool>>,
}

impl TrackReplica {
  pub(super) fn new() -> Self {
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
  pub(super) fn arm_put_gate(&self, key: &str) {
    *self.put_gate_key.borrow_mut() = Some(key.to_owned());
    self.put_gate_hit.set(false);
    self.put_gate_open.set(false);
  }

  pub(super) fn open_put_gate(&self) {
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

pub(super) fn make_tracked_group() -> (WalRepStore<TrackReplica>, Vec<TrackReplica>) {
  let reps: Vec<TrackReplica> = (0..3).map(|_| TrackReplica::new()).collect();
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  (WalRepStore::with_writer_id(nodes, 1).unwrap(), reps)
}

/// Builds two independent writers over one shared 3-replica backend; the first writer is gated.
pub(super) fn make_gated_pair() -> (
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
pub(super) async fn wait_put_gates(reps: &[TrackReplica]) {
  for _ in 0..2_000 {
    if reps.iter().all(|r| r.put_gate_hit.get()) {
      return;
    }
    sleep(Duration::from_millis(1)).await;
  }
  panic!("put gate was never reached");
}
