//! IF18 acceptance suite: slot-version CAS, cross-writer prepare/commit barriers,
//! delayed cleanup, post-prepare fence elevation, idempotent replay, and uninstalled targets.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, poll_fn},
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::spawn_local;

#[derive(Clone)]
struct AsyncBarrier {
  state: Rc<RefCell<BarrierState>>,
}

struct BarrierState {
  target: usize,
  arrived: usize,
  epoch_gen: u64,
  wakers: Vec<Waker>,
}

impl AsyncBarrier {
  fn new(target: usize) -> Self {
    Self {
      state: Rc::new(RefCell::new(BarrierState {
        target,
        arrived: 0,
        epoch_gen: 0,
        wakers: Vec::new(),
      })),
    }
  }

  async fn wait(&self) {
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
struct AsyncGate {
  state: Rc<RefCell<GateState>>,
}

struct GateState {
  open: bool,
  entered: bool,
  enter_waker: Option<Waker>,
  waiters: Vec<Waker>,
}

impl AsyncGate {
  fn closed() -> Self {
    Self {
      state: Rc::new(RefCell::new(GateState {
        open: false,
        entered: false,
        enter_waker: None,
        waiters: Vec::new(),
      })),
    }
  }

  fn is_entered(&self) -> bool {
    self.state.borrow().entered
  }

  async fn wait_entered(&self) {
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

  fn open(&self) {
    let waiters: Vec<Waker> = {
      let mut st = self.state.borrow_mut();
      st.open = true;
      take(&mut st.waiters)
    };
    for w in waiters {
      w.wake();
    }
  }

  async fn pass(&self) {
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
struct WriterHooks {
  read_barrier: Option<AsyncBarrier>,
  read_hit: Rc<Cell<bool>>,
  prep_barrier: Option<AsyncBarrier>,
  prep_hit: Rc<Cell<bool>>,
  hold_prep_gate: Option<AsyncGate>,
  hold_clear_gate: Option<AsyncGate>,
  hold_commit_gate: Option<AsyncGate>,
  fail_slot_put_on_rep: Rc<Cell<Option<usize>>>,
  yield_meta_get_on_rep: Rc<Cell<Option<usize>>>,
}

impl WriterHooks {
  fn none() -> Self {
    Self {
      read_barrier: None,
      read_hit: Rc::new(Cell::new(false)),
      prep_barrier: None,
      prep_hit: Rc::new(Cell::new(false)),
      hold_prep_gate: None,
      hold_clear_gate: None,
      hold_commit_gate: None,
      fail_slot_put_on_rep: Rc::new(Cell::new(None)),
      yield_meta_get_on_rep: Rc::new(Cell::new(None)),
    }
  }
}

#[derive(Clone)]
struct HookReplica {
  rep_idx: usize,
  inner: MemObjStore,
  hooks: WriterHooks,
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
    let is_meta = key.as_str().starts_with("m/");
    if is_meta {
      if self.hooks.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend("injected uninstalled slot put failure".into()));
      }
      let is_prep = Self::is_prepare_slot_payload(data);
      let is_commit = Self::is_commit_slot_payload(data);
      if !is_prep && !is_commit && let Some(gate) = &self.hooks.hold_clear_gate {
        gate.pass().await;
      }
      if is_commit && let Some(gate) = &self.hooks.hold_commit_gate {
        gate.pass().await;
      }
      if self.hooks.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend("injected uninstalled slot put failure".into()));
      }
      if is_prep && let Some(gate) = &self.hooks.hold_prep_gate {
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
    if key.as_str().starts_with("m/") && self.hooks.yield_meta_get_on_rep.get() == Some(self.rep_idx) {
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

fn make_pair(
  backing: &[MemObjStore; 3],
  h1: WriterHooks,
  h2: WriterHooks,
) -> (WalRepStore<HookReplica>, WalRepStore<HookReplica>) {
  let n1 = (0..3)
    .map(|i| {
      ReplicaNode::new(
        format!("r{i}"),
        HookReplica {
          rep_idx: i,
          inner: backing[i].clone(),
          hooks: h1.clone(),
        },
      )
    })
    .collect();
  let n2 = (0..3)
    .map(|i| {
      ReplicaNode::new(
        format!("r{i}"),
        HookReplica {
          rep_idx: i,
          inner: backing[i].clone(),
          hooks: h2.clone(),
        },
      )
    })
    .collect();
  (
    WalRepStore::with_writer_id(n1, 101).unwrap(),
    WalRepStore::with_writer_id(n2, 202).unwrap(),
  )
}

async fn stream_put_bytes(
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

async fn verify_all_majorities_read(
  backing: &[MemObjStore; 3],
  key: &ObjKey,
  want_data: &[u8],
  want_ver: u64,
) {
  for offline_id in ["r0", "r1", "r2"] {
    let nodes = (0..3)
      .map(|i| {
        ReplicaNode::new(
          format!("r{i}"),
          HookReplica {
            rep_idx: i,
            inner: backing[i].clone(),
            hooks: WriterHooks::none(),
          },
        )
      })
      .collect();
    let reader = WalRepStore::with_writer_id(nodes, 999).unwrap();
    assert!(reader.set_online(offline_id, false));
    let got = reader.get(key).await.unwrap();
    assert_eq!(got.data, want_data, "offline={offline_id}");
    assert_eq!(got.meta.version, want_ver, "offline={offline_id}");
    assert_eq!(reader.head(key).await.unwrap(), got.meta);
  }
}

#[hio::test]
async fn if18_two_writers_100_rounds_if_absent_and_if_version_small_and_stream() {
  for use_stream in [false, true] {
    for round in 0..100_u32 {
      let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
      let scope = "if18-scope";
      for r in &backing {
        r.fence_epoch(scope, Epoch(3)).await.unwrap();
      }

      // Case 1: IfAbsent from empty slot with read + prepare barriers.
      let rb1 = AsyncBarrier::new(2);
      let pb1 = AsyncBarrier::new(2);
      let mut h1 = WriterHooks::none();
      h1.read_barrier = Some(rb1.clone());
      h1.prep_barrier = Some(pb1.clone());
      let mut h2 = WriterHooks::none();
      h2.read_barrier = Some(rb1);
      h2.prep_barrier = Some(pb1);
      let (w1, w2) = make_pair(&backing, h1, h2);

      let k_abs = ObjKey::parse(&format!("if18/abs/{use_stream}/{round}")).unwrap();
      let v_a = format!("abs-a-{round}").into_bytes();
      let v_b = format!("abs-b-{round}").into_bytes();
      let cond_abs = PutCond::if_absent().with_fence(scope, Epoch(3));

      let w1_c = w1.clone();
      let w2_c = w2.clone();
      let ka = k_abs.clone();
      let kb = k_abs.clone();
      let ca = cond_abs.clone();
      let cb = cond_abs.clone();
      let va = v_a.clone();
      let vb = v_b.clone();
      let t1 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w1_c, ka, ca, va).await
        } else {
          w1_c.put(&ka, &va, ca).await
        }
      });
      let t2 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w2_c, kb, cb, vb).await
        } else {
          w2_c.put(&kb, &vb, cb).await
        }
      });
      let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
      let (winner_meta, winner_bytes) = match (r1, r2) {
        (Ok(m), Err(_)) => (m, v_a.as_slice()),
        (Err(_), Ok(m)) => (m, v_b.as_slice()),
        other => panic!("round {round} IfAbsent stream={use_stream} expected 1 winner, got {other:?}"),
      };
      verify_all_majorities_read(&backing, &k_abs, winner_bytes, winner_meta.version).await;

      // Case 2: IfVersion(winner_meta.version) from same committed version with barriers.
      let rb2 = AsyncBarrier::new(2);
      let pb2 = AsyncBarrier::new(2);
      let mut h3 = WriterHooks::none();
      h3.read_barrier = Some(rb2.clone());
      h3.prep_barrier = Some(pb2.clone());
      let mut h4 = WriterHooks::none();
      h4.read_barrier = Some(rb2);
      h4.prep_barrier = Some(pb2);
      let (w3, w4) = make_pair(&backing, h3, h4);

      let v_c = format!("cas-c-{round}").into_bytes();
      let v_d = format!("cas-d-{round}").into_bytes();
      let cond_cas = PutCond::if_version(winner_meta.version).with_fence(scope, Epoch(3));

      let w3_c = w3.clone();
      let w4_c = w4.clone();
      let kc = k_abs.clone();
      let kd = k_abs.clone();
      let cc = cond_cas.clone();
      let cd = cond_cas;
      let vc = v_c.clone();
      let vd = v_d.clone();
      let t3 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w3_c, kc, cc, vc).await
        } else {
          w3_c.put(&kc, &vc, cc).await
        }
      });
      let t4 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w4_c, kd, cd, vd).await
        } else {
          w4_c.put(&kd, &vd, cd).await
        }
      });
      let (r3, r4) = (t3.await.unwrap(), t4.await.unwrap());
      let (cas_meta, cas_bytes) = match (r3, r4) {
        (Ok(m), Err(_)) => (m, v_c.as_slice()),
        (Err(_), Ok(m)) => (m, v_d.as_slice()),
        other => panic!("round {round} IfVersion stream={use_stream} expected 1 winner, got {other:?}"),
      };
      assert!(cas_meta.version > winner_meta.version);
      verify_all_majorities_read(&backing, &k_abs, cas_bytes, cas_meta.version).await;
    }
  }
}

#[hio::test]
async fn if18_delayed_clear_post_prepare_fence_idempotent_replay_and_uninstalled_target() {
  // 1. Delayed clear_prepared_on until after a new commit must never regress committed content.
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if18/delay-clear").unwrap();
  let clear_gate = AsyncGate::closed();
  let mut h1 = WriterHooks::none();
  h1.hold_clear_gate = Some(clear_gate.clone());
  // Fail replica 1 and 2 for w1 so w1 prepares only on replica 0, fails quorum, and runs clear_prepared_on.
  h1.fail_slot_put_on_rep.set(Some(1));
  let (w1, w2) = make_pair(&backing, h1, WriterHooks::none());
  assert!(w1.set_online("r2", false));

  let k1 = key.clone();
  let t1 = spawn_local(async move { w1.put(&k1, b"aborted-v1", PutCond::if_absent()).await });
  clear_gate.wait_entered().await;

  // Before clear_prepared_on executes, w2 wins and commits a new value via PutCond::overwrite().
  let m_win = w2.put(&key, b"committed-winner", PutCond::overwrite()).await.unwrap();
  clear_gate.open();
  assert!(t1.await.unwrap().is_err());
  verify_all_majorities_read(&backing, &key, b"committed-winner", m_win.version).await;

  // 2. Fence elevated after prepare must reject commit with StaleEpoch and 0 regressions (both put & put_stream).
  for use_stream in [false, true] {
    let b2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    let fkey = ObjKey::parse("if18/fence-after-prep").unwrap();
    let (plain_w, _) = make_pair(&b2, WriterHooks::none(), WriterHooks::none());
    plain_w.fence_epoch("fscope", Epoch(5)).await.unwrap();
    let base = plain_w
      .put(&fkey, b"base-epoch5", PutCond::if_absent().with_fence("fscope", Epoch(5)))
      .await
      .unwrap();

    let commit_gate = AsyncGate::closed();
    let mut h_stale = WriterHooks::none();
    h_stale.hold_commit_gate = Some(commit_gate.clone());
    let (stale_w, admin_w) = make_pair(&b2, h_stale, WriterHooks::none());

    let fk = fkey.clone();
    let stale_task = spawn_local(async move {
      let cond = PutCond::if_version(base.version).with_fence("fscope", Epoch(5));
      if use_stream {
        stream_put_bytes(&stale_w, fk, cond, b"stale-stream".to_vec()).await
      } else {
        stale_w.put(&fk, b"stale-small", cond).await
      }
    });
    commit_gate.wait_entered().await;
    assert_eq!(admin_w.fence_epoch("fscope", Epoch(6)).await.unwrap(), Epoch(6));
    commit_gate.open();

    let err = stale_task.await.unwrap().unwrap_err();
    assert!(matches!(err, ObjErr::StaleEpoch { .. }), "got {err:?}");
    verify_all_majorities_read(&b2, &fkey, b"base-epoch5", base.version).await;
  }

  // 3. Uninstalled target (slot put fails on 1 of 2 prepared replicas) must NOT count toward quorum.
  let b3 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let ukey = ObjKey::parse("if18/uninstalled").unwrap();
  let commit_gate3 = AsyncGate::closed();
  let mut h_fail = WriterHooks::none();
  h_fail.hold_commit_gate = Some(commit_gate3.clone());
  let (w_fail, _) = make_pair(&b3, h_fail.clone(), WriterHooks::none());
  assert!(w_fail.set_online("r2", false));

  let uk = ukey.clone();
  let fail_task = spawn_local(async move { w_fail.put(&uk, b"must-not-commit", PutCond::if_absent()).await });
  commit_gate3.wait_entered().await;
  // Reject commit slot write on replica 1 so only replica 0 installs commit (< quorum 2).
  h_fail.fail_slot_put_on_rep.set(Some(1));
  commit_gate3.open();
  assert!(fail_task.await.unwrap().is_err());

  // 4. Idempotent slot replay check: reading committed slot does not bump underlying m/{key} version.
  let b4 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let ikey = ObjKey::parse("if18/idem-slot").unwrap();
  let (wi, _) = make_pair(&b4, WriterHooks::none(), WriterHooks::none());
  wi.put(&ikey, b"stable", PutCond::if_absent()).await.unwrap();
  let mkey = ObjKey::parse("m/if18/idem-slot").unwrap();
  let ver_before = b4[0].head(&mkey).await.unwrap().version;
  assert_eq!(wi.get(&ikey).await.unwrap().data, b"stable");
  assert_eq!(wi.head(&ikey).await.unwrap().size_byte, 6);
  let ver_after = b4[0].head(&mkey).await.unwrap().version;
  assert_eq!(ver_before, ver_after, "reads must not mutate committed slot version");
}

async fn cancel_on_gate_entered<F: Future>(fut: F, gate: &AsyncGate) {
  let mut fut = std::pin::pin!(fut);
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

fn make_writer(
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

#[hio::test]
async fn if103_quorum_prepare_cancel_recovers_same_epoch_small_and_stream() {
  let scope = "if103-cancel-scope";
  for first_stream in [false, true] {
    for recover_stream in [false, true] {
      for from_empty in [false, true] {
        let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
        for r in &backing {
          r.fence_epoch(scope, Epoch(3)).await.unwrap();
        }
        let key =
          ObjKey::parse(&format!("if103/cancel/{first_stream}/{recover_stream}/{from_empty}"))
            .unwrap();
        let mkey = ObjKey::parse(&format!("m/{}", key.as_str())).unwrap();

        let (visible_ver, base_mver) = if from_empty {
          (0_u64, 0_u64)
        } else {
          let seeder = make_writer(&backing, WriterHooks::none(), 100);
          let base = seeder
            .put(&key, b"base-v1", PutCond::if_absent().with_fence(scope, Epoch(3)))
            .await
            .unwrap();
          let mver = backing[0].head(&mkey).await.unwrap().version;
          (base.version, mver)
        };

        let commit_gate = AsyncGate::closed();
        let mut h1 = WriterHooks::none();
        h1.hold_commit_gate = Some(commit_gate.clone());
        let w1 = make_writer(&backing, h1, 101);
        let cond1 = if from_empty {
          PutCond::if_absent().with_fence(scope, Epoch(3))
        } else {
          PutCond::if_version(visible_ver).with_fence(scope, Epoch(3))
        };

        let k1 = key.clone();
        let c1 = cond1.clone();
        cancel_on_gate_entered(
          async move {
            if first_stream {
              stream_put_bytes(&w1, k1, c1, b"cancelled-stream-v2".to_vec()).await
            } else {
              w1.put(&k1, b"cancelled-small-v2", c1).await
            }
          },
          &commit_gate,
        )
        .await;
        assert!(commit_gate.is_entered());

        // Confirm 2 of 3 replicas hold prepared slots and 1 replica was untouched.
        let mut prepared_cnt = 0_usize;
        for r in &backing {
          let mver = r.head(&mkey).await.map_or(0, |m| m.version);
          if mver > base_mver {
            prepared_cnt += 1;
          }
        }
        assert_eq!(prepared_cnt, 2, "expected exactly quorum=2 prepared slots");

        // Rebuild writer and write at the current visible version in the same epoch.
        let w2 = make_writer(&backing, WriterHooks::none(), 303);
        let want_data = format!("recovered-{first_stream}-{recover_stream}-{from_empty}").into_bytes();
        let meta = if recover_stream {
          stream_put_bytes(&w2, key.clone(), cond1, want_data.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &want_data, cond1).await.unwrap()
        };
        assert_eq!(meta.epoch, Epoch(3), "epoch must not bump during recovery");
        assert!(meta.version > visible_ver);
        verify_all_majorities_read(&backing, &key, &want_data, meta.version).await;
      }
    }
  }
}

#[hio::test]
async fn if103_one_slot_committed_recovery_small_and_stream() {
  let scope = "if103-partial-scope";
  for use_stream in [false, true] {
    for direct_overwrite in [false, true] {
      let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
      for r in &backing {
        r.fence_epoch(scope, Epoch(3)).await.unwrap();
      }
      let key =
        ObjKey::parse(&format!("if103/one-commit/{use_stream}/{direct_overwrite}")).unwrap();
      let seeder = make_writer(&backing, WriterHooks::none(), 100);
      let base = seeder
        .put(&key, b"base-v1", PutCond::if_absent().with_fence(scope, Epoch(3)))
        .await
        .unwrap();

      let commit_gate = AsyncGate::closed();
      let mut h1 = WriterHooks::none();
      h1.hold_commit_gate = Some(commit_gate.clone());
      let w1 = make_writer(&backing, h1.clone(), 101);
      // Force quorum prepare onto r0 and r1; r2 stays offline on w1.
      assert!(w1.set_online("r2", false));

      let k1 = key.clone();
      let cond1 = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
      let t1 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w1, k1, cond1, b"partial-committed-v2".to_vec()).await
        } else {
          w1.put(&k1, b"partial-committed-v2", cond1).await
        }
      });
      commit_gate.wait_entered().await;
      // Only replica 0 installs commit; replica 1 rejects commit leaving prepared=partial.
      h1.fail_slot_put_on_rep.set(Some(1));
      commit_gate.open();
      assert!(t1.await.unwrap().is_err());

      // Delay replica 0 metadata reads so discover_quorum first sees (r1=prepared, r2=base).
      let h2 = WriterHooks::none();
      h2.yield_meta_get_on_rep.set(Some(0));
      let w2 = make_writer(&backing, h2, 303);

      if direct_overwrite {
        let cond_ov = PutCond::overwrite().with_fence(scope, Epoch(3));
        let payload = b"overwrite-after-1-commit".to_vec();
        let m2 = if use_stream {
          stream_put_bytes(&w2, key.clone(), cond_ov, payload.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &payload, cond_ov).await.unwrap()
        };
        assert_eq!(m2.epoch, Epoch(3));
        verify_all_majorities_read(&backing, &key, &payload, m2.version).await;
      } else {
        // Stale IfVersion(base) must finish committing the partial decision and reject with actual version.
        let stale_cond = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
        let err = if use_stream {
          stream_put_bytes(&w2, key.clone(), stale_cond, b"should-conflict".to_vec())
            .await
            .unwrap_err()
        } else {
          w2.put(&key, b"should-conflict", stale_cond).await.unwrap_err()
        };
        let actual_ver = match err {
          ObjErr::VersionConflict { expected, actual } => {
            assert_eq!(expected, base.version);
            assert!(actual > base.version);
            actual
          }
          other => panic!("expected VersionConflict, got {other:?}"),
        };
        verify_all_majorities_read(&backing, &key, b"partial-committed-v2", actual_ver).await;

        // Follow-up CAS write at the recovered visible version completes at Epoch(3).
        let next_cond = PutCond::if_version(actual_ver).with_fence(scope, Epoch(3));
        let payload = b"cas-after-1-commit".to_vec();
        let m3 = if use_stream {
          stream_put_bytes(&w2, key.clone(), next_cond, payload.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &payload, next_cond).await.unwrap()
        };
        assert_eq!(m3.epoch, Epoch(3));
        assert!(m3.version > actual_ver);
        verify_all_majorities_read(&backing, &key, &payload, m3.version).await;
      }
    }
  }
}

#[hio::test]
async fn if103_delayed_old_request_overwrite_rejected_small_and_stream() {
  let scope = "if103-delay-scope";
  for use_stream in [false, true] {
    // 1. Delayed old commit after newer writer recovered and committed.
    let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    for r in &backing {
      r.fence_epoch(scope, Epoch(3)).await.unwrap();
    }
    let key = ObjKey::parse(&format!("if103/delayed-commit/{use_stream}")).unwrap();
    let seeder = make_writer(&backing, WriterHooks::none(), 100);
    let base = seeder
      .put(&key, b"base-v1", PutCond::if_absent().with_fence(scope, Epoch(3)))
      .await
      .unwrap();

    let commit_gate = AsyncGate::closed();
    let mut h_old = WriterHooks::none();
    h_old.hold_commit_gate = Some(commit_gate.clone());
    let w_old = make_writer(&backing, h_old, 101);
    let k_old = key.clone();
    let cond_old = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
    let old_task = spawn_local(async move {
      if use_stream {
        stream_put_bytes(&w_old, k_old, cond_old, b"stale-old-commit".to_vec()).await
      } else {
        w_old.put(&k_old, b"stale-old-commit", cond_old).await
      }
    });
    commit_gate.wait_entered().await;

    let w_new = make_writer(&backing, WriterHooks::none(), 303);
    let win_payload = b"recovered-winner".to_vec();
    let cond_new = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
    let m_win = if use_stream {
      stream_put_bytes(&w_new, key.clone(), cond_new, win_payload.clone())
        .await
        .unwrap()
    } else {
      w_new.put(&key, &win_payload, cond_new).await.unwrap()
    };
    assert_eq!(m_win.epoch, Epoch(3));

    // Unblock delayed old commit: must fail and never overwrite m_win.
    commit_gate.open();
    assert!(old_task.await.unwrap().is_err());
    verify_all_majorities_read(&backing, &key, &win_payload, m_win.version).await;

    // 2. Delayed old prepare arriving after newer write committed.
    let backing2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    for r in &backing2 {
      r.fence_epoch(scope, Epoch(3)).await.unwrap();
    }
    let key2 = ObjKey::parse(&format!("if103/delayed-prepare/{use_stream}")).unwrap();
    let seeder2 = make_writer(&backing2, WriterHooks::none(), 100);
    let base2 = seeder2
      .put(&key2, b"base2-v1", PutCond::if_absent().with_fence(scope, Epoch(3)))
      .await
      .unwrap();

    let prep_gate = AsyncGate::closed();
    let mut h_old2 = WriterHooks::none();
    h_old2.hold_prep_gate = Some(prep_gate.clone());
    let w_old2 = make_writer(&backing2, h_old2, 102);
    let k_old2 = key2.clone();
    let cond_old2 = PutCond::if_version(base2.version).with_fence(scope, Epoch(3));
    let old_task2 = spawn_local(async move {
      if use_stream {
        stream_put_bytes(&w_old2, k_old2, cond_old2, b"stale-old-prepare".to_vec()).await
      } else {
        w_old2.put(&k_old2, b"stale-old-prepare", cond_old2).await
      }
    });
    prep_gate.wait_entered().await;

    let w_new2 = make_writer(&backing2, WriterHooks::none(), 404);
    let win_payload2 = b"newer-committed".to_vec();
    let cond_new2 = PutCond::if_version(base2.version).with_fence(scope, Epoch(3));
    let m_win2 = if use_stream {
      stream_put_bytes(&w_new2, key2.clone(), cond_new2, win_payload2.clone())
        .await
        .unwrap()
    } else {
      w_new2.put(&key2, &win_payload2, cond_new2).await.unwrap()
    };
    assert_eq!(m_win2.epoch, Epoch(3));

    prep_gate.open();
    assert!(old_task2.await.unwrap().is_err());
    verify_all_majorities_read(&backing2, &key2, &win_payload2, m_win2.version).await;
  }
}
