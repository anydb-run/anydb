//! IF57 acceptance suite for `WalRepStore`: atomic `ObjData` reads under mid-read version switches.

use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  rc::Rc,
  task::Poll,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  Checksum, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

type CallbackSlot = Rc<RefCell<Option<Box<dyn FnMut()>>>>;

#[derive(Clone)]
struct SwitchingReplica {
  inner: MemObjStore,
  head_calls: Rc<Cell<usize>>,
  on_blob_get: CallbackSlot,
}

impl SwitchingReplica {
  fn new(inner: MemObjStore, head_calls: Rc<Cell<usize>>) -> Self {
    Self {
      inner,
      head_calls,
      on_blob_get: Rc::new(RefCell::new(None)),
    }
  }
}

impl ObjStore for SwitchingReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("d/") {
      let cb = self.on_blob_get.borrow_mut().take();
      if let Some(mut f) = cb {
        f();
      }
      yield_once().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_calls.set(self.head_calls.get() + 1);
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for SwitchingReplica {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[hio::test]
async fn if57_wal_rep_atomic_get_never_mixes_generation_across_100_rounds() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let head_calls = Rc::new(Cell::new(0_usize));
  let replicas: Vec<SwitchingReplica> = backing
    .iter()
    .map(|b| SwitchingReplica::new(b.clone(), Rc::clone(&head_calls)))
    .collect();
  let nodes: Vec<ReplicaNode<SwitchingReplica>> = replicas
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  let wal = WalRepStore::with_writer_id(nodes, 1).unwrap();
  let writer = WalRepStore::with_writer_id(
    backing
      .iter()
      .enumerate()
      .map(|(i, b)| ReplicaNode::new(format!("r{i}"), b.clone()))
      .collect(),
    2,
  )
  .unwrap();

  let key = ObjKey::parse("if57/wal-atomic").unwrap();
  let same_payload = b"constant-content-new-version".to_vec();

  for round in 0..100_u32 {
    let mode = round % 3;
    let payload_a = if mode == 2 {
      same_payload.clone()
    } else {
      format!("gen-a-{round:03}").into_bytes()
    };
    let payload_b = if mode == 2 {
      same_payload.clone()
    } else {
      format!("gen-b-{round:03}-longer").into_bytes()
    };

    let m_a = writer
      .put(&key, &payload_a, PutCond::overwrite())
      .await
      .unwrap();

    // Schedule generation switch (overwrite / delete+recreate / same-content new version) right at blob fetch.
    let w_bg = writer.clone();
    let k_bg = key.clone();
    let pb = payload_b.clone();
    let expected_b = Rc::new(RefCell::new(None::<ObjMeta>));
    let eb_clone = Rc::clone(&expected_b);
    let trigger = move || {
      let w_bg = w_bg.clone();
      let k_bg = k_bg.clone();
      let pb = pb.clone();
      let eb = Rc::clone(&eb_clone);
      hio::spawn_local(async move {
        if mode == 1 {
          let _ = w_bg.delete(&k_bg).await;
        }
        if let Ok(m_b) = w_bg.put(&k_bg, &pb, PutCond::overwrite()).await {
          *eb.borrow_mut() = Some(m_b);
        }
      });
    };
    for rep in &replicas {
      let t = trigger.clone();
      *rep.on_blob_get.borrow_mut() = Some(Box::new(t));
    }

    let before_heads = head_calls.get();
    let got = wal.get(&key).await.unwrap();
    assert_eq!(
      head_calls.get(),
      before_heads,
      "wal.get must not issue extra head calls"
    );
    assert_eq!(got.meta.size_byte, got.data.len() as u64);
    assert_eq!(
      got.meta.checksum,
      Checksum::compute(got.meta.checksum.alg, &got.data)
    );

    if got.meta.version == m_a.version {
      assert_eq!(got.data, payload_a);
      assert_eq!(got.meta.etag, m_a.etag);
    } else if let Some(m_b) = expected_b.borrow().as_ref() {
      assert_eq!(got.meta.version, m_b.version);
      assert_eq!(got.data, payload_b);
      assert_eq!(got.meta.etag, m_b.etag);
    } else {
      panic!("unexpected version {} in round {round}", got.meta.version);
    }
  }
}
