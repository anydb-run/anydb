use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, poll_fn},
  mem::take,
  pin::pin,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

pub type RepDelayCell = Rc<Cell<Option<(usize, Duration)>>>;

#[derive(Clone)]
pub struct AsyncBarrier {
  state: Rc<RefCell<BarrierState>>,
}

struct BarrierState {
  target: usize,
  arrived: usize,
  epoch_gen: u64,
  wakers: Vec<Waker>,
}

impl AsyncBarrier {
  pub fn new(target: usize) -> Self {
    Self {
      state: Rc::new(RefCell::new(BarrierState {
        target,
        arrived: 0,
        epoch_gen: 0,
        wakers: Vec::new(),
      })),
    }
  }

  pub async fn wait(&self) {
    let my_gen = {
      let mut st = self.state.borrow_mut();
      let g = st.epoch_gen;
      st.arrived += 1;
      if st.arrived >= st.target {
        st.arrived = 0;
        st.epoch_gen = g + 1;
        let wakers = take(&mut st.wakers);
        drop(st);
        for w in wakers {
          w.wake();
        }
        return;
      }
      g
    };
    poll_fn(|cx| {
      let mut st = self.state.borrow_mut();
      if st.epoch_gen != my_gen {
        Poll::Ready(())
      } else {
        st.wakers.push(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Clone)]
pub struct AsyncGate {
  state: Rc<RefCell<GateState>>,
}

struct GateState {
  open: bool,
  entered: bool,
  enter_waker: Option<Waker>,
  waiters: Vec<Waker>,
}

impl AsyncGate {
  pub fn closed() -> Self {
    Self {
      state: Rc::new(RefCell::new(GateState {
        open: false,
        entered: false,
        enter_waker: None,
        waiters: Vec::new(),
      })),
    }
  }

  pub fn is_entered(&self) -> bool {
    self.state.borrow().entered
  }

  pub async fn wait_entered(&self) {
    poll_fn(|cx| {
      let mut st = self.state.borrow_mut();
      if st.entered {
        Poll::Ready(())
      } else {
        st.enter_waker = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }

  pub fn open(&self) {
    let waiters: Vec<Waker> = {
      let mut st = self.state.borrow_mut();
      st.open = true;
      take(&mut st.waiters)
    };
    for w in waiters {
      w.wake();
    }
  }

  pub async fn pass(&self) {
    {
      let mut st = self.state.borrow_mut();
      st.entered = true;
      if let Some(w) = st.enter_waker.take() {
        w.wake();
      }
      if st.open {
        return;
      }
    }
    poll_fn(|cx| {
      let mut st = self.state.borrow_mut();
      if st.open {
        Poll::Ready(())
      } else {
        st.waiters.push(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Clone)]
pub struct WriterHooks {
  pub read_barrier: Option<AsyncBarrier>,
  pub read_hit: Rc<Cell<bool>>,
  pub prep_barrier: Option<AsyncBarrier>,
  pub prep_hit: Rc<Cell<bool>>,
  pub hold_prep_gate: Option<AsyncGate>,
  pub hold_prep_key_suffix: Option<&'static str>,
  pub hold_clear_gate: Option<AsyncGate>,
  pub hold_commit_gate: Option<AsyncGate>,
  pub fail_slot_put_on_rep: Rc<Cell<Option<usize>>>,
  pub fail_put_mask: Rc<Cell<u8>>,
  pub yield_meta_get_on_rep: Rc<Cell<Option<usize>>>,
  pub hang_meta_get_on_rep: Rc<Cell<Option<usize>>>,
  pub meta_get_delay_on_rep: RepDelayCell,
}

impl WriterHooks {
  pub fn none() -> Self {
    Self {
      read_barrier: None,
      read_hit: Rc::new(Cell::new(false)),
      prep_barrier: None,
      prep_hit: Rc::new(Cell::new(false)),
      hold_prep_gate: None,
      hold_prep_key_suffix: None,
      hold_clear_gate: None,
      hold_commit_gate: None,
      fail_slot_put_on_rep: Rc::new(Cell::new(None)),
      fail_put_mask: Rc::new(Cell::new(0)),
      yield_meta_get_on_rep: Rc::new(Cell::new(None)),
      hang_meta_get_on_rep: Rc::new(Cell::new(None)),
      meta_get_delay_on_rep: Rc::new(Cell::new(None)),
    }
  }
}

#[derive(Clone)]
pub struct HookReplica {
  pub rep_idx: usize,
  pub inner: MemObjStore,
  pub hooks: WriterHooks,
}

impl HookReplica {
  fn is_prepare_slot_payload(data: &[u8]) -> bool {
    // SlotState header: magic(4) + version(2) + flags(1) + reserved(1).
    data.len() >= 8 && &data[0..4] == b"WREP" && (data[6] & 0b10) != 0
  }

  fn is_commit_slot_payload(data: &[u8]) -> bool {
    data.len() >= 8 && &data[0..4] == b"WREP" && (data[6] & 0b11) == 0b01
  }
}

impl ObjStore for HookReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if (self.hooks.fail_put_mask.get() & (1 << self.rep_idx)) != 0 {
      return Err(ObjErr::Backend("injected put failure on replica".into()));
    }
    let is_meta = key.as_str().starts_with("m/");
    if is_meta {
      if self.hooks.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend(
          "injected uninstalled slot put failure".into(),
        ));
      }
      let is_prep = Self::is_prepare_slot_payload(data);
      let is_commit = Self::is_commit_slot_payload(data);
      if !is_prep
        && !is_commit
        && let Some(gate) = &self.hooks.hold_clear_gate
      {
        gate.pass().await;
      }
      if is_commit && let Some(gate) = &self.hooks.hold_commit_gate {
        gate.pass().await;
      }
      if self.hooks.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend(
          "injected uninstalled slot put failure".into(),
        ));
      }
      if is_prep
        && let Some(gate) = &self.hooks.hold_prep_gate
        && self
          .hooks
          .hold_prep_key_suffix
          .is_none_or(|sfx| key.as_str().ends_with(sfx))
      {
        gate.pass().await;
      }
      if is_prep && !self.hooks.prep_hit.get() {
        self.hooks.prep_hit.set(true);
        if let Some(b) = &self.hooks.prep_barrier {
          b.wait().await;
        }
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      if self.hooks.hang_meta_get_on_rep.get() == Some(self.rep_idx) {
        poll_fn(|_| Poll::<()>::Pending).await;
      }
      if let Some((rep, delay)) = self.hooks.meta_get_delay_on_rep.get()
        && rep == self.rep_idx
      {
        sleep(delay).await;
      }
      if self.hooks.yield_meta_get_on_rep.get() == Some(self.rep_idx) {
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
    }
    let res = self.inner.get(key).await;
    if key.as_str().starts_with("m/") && !self.hooks.read_hit.get() {
      self.hooks.read_hit.set(true);
      if let Some(b) = &self.hooks.read_barrier {
        b.wait().await;
      }
    }
    res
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

impl ObjStreamStore for HookReplica {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if (self.hooks.fail_put_mask.get() & (1 << self.rep_idx)) != 0 {
      return Err(ObjErr::Backend("injected put_stream failure".into()));
    }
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

pub fn make_pair(
  backing: &[MemObjStore; 3],
  h1: WriterHooks,
  h2: WriterHooks,
) -> (WalRepStore<HookReplica>, WalRepStore<HookReplica>) {
  (make_writer(backing, h1, 101), make_writer(backing, h2, 202))
}

pub fn make_writer(
  backing: &[MemObjStore; 3],
  hooks: WriterHooks,
  writer_id: u64,
) -> WalRepStore<HookReplica> {
  let nodes = (0..3)
    .map(|i| {
      ReplicaNode::new(
        format!("r{i}"),
        HookReplica {
          rep_idx: i,
          inner: backing[i].clone(),
          hooks: hooks.clone(),
        },
      )
    })
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

pub async fn stream_put_bytes(
  store: &WalRepStore<HookReplica>,
  key: ObjKey,
  cond: PutCond,
  payload: Vec<u8>,
) -> ObjResult<ObjMeta> {
  let mut parts = VecDeque::from(vec![payload]);
  store
    .put_stream(
      StreamPutInit {
        key,
        cond,
        chunk_byte: 4096,
        max_inflight: 2,
        checksum_alg: Default::default(),
      },
      || {
        let next = parts.pop_front();
        async move { Ok(next) }
      },
    )
    .await
}

pub async fn verify_all_majorities_read(
  backing: &[MemObjStore; 3],
  key: &ObjKey,
  want_data: &[u8],
  want_ver: u64,
) {
  for offline_id in ["r0", "r1", "r2"] {
    let reader = make_writer(backing, WriterHooks::none(), 999);
    assert!(reader.set_online(offline_id, false));
    let got = reader.get(key).await.unwrap();
    assert_eq!(got.data, want_data, "offline={offline_id}");
    assert_eq!(got.meta.version, want_ver, "offline={offline_id}");
    assert_eq!(reader.head(key).await.unwrap(), got.meta);
  }
}

pub async fn cancel_on_gate_entered<F: Future>(fut: F, gate: &AsyncGate) {
  let mut fut = pin!(fut);
  poll_fn(|cx| {
    if gate.is_entered() {
      return Poll::Ready(());
    }
    if fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(());
    }
    if gate.is_entered() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
}

pub async fn run_gate_op(
  wal: WalRepStore<HookReplica>,
  key: ObjKey,
  op_idx: usize,
  payload: Vec<u8>,
) -> ObjResult<()> {
  match op_idx % 3 {
    0 => wal
      .put(&key, &payload, PutCond::overwrite())
      .await
      .map(|_| ()),
    1 => stream_put_bytes(&wal, key, PutCond::overwrite(), payload)
      .await
      .map(|_| ()),
    _ => wal.delete(&key).await.map(|_| ()),
  }
}
