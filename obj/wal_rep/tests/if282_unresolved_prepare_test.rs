//! IF282 regression tests for unresolved prepare recovery and stale prepared cleanup.

use core::future::pending;
use std::{
  cell::{Cell, RefCell},
  error::Error,
  future::poll_fn,
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio::spawn_local;

const SLOT_HEADER_LEN: usize = 1;
const SLOT_ENTRY_LEN: usize = 53;
const SLOT_HAS_PREPARED: u8 = 0b10;

#[derive(Clone)]
struct ToggleStore {
  inner: MemObjStore,
  fail: Rc<Cell<bool>>,
  meta_get_cnt: Rc<Cell<usize>>,
  fail_once_get: Rc<Cell<Option<usize>>>,
  fail_from_get: Rc<Cell<Option<usize>>>,
  hang_get: Rc<Cell<bool>>,
}

impl ToggleStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fail: Rc::new(Cell::new(false)),
      meta_get_cnt: Rc::new(Cell::new(0)),
      fail_once_get: Rc::new(Cell::new(None)),
      fail_from_get: Rc::new(Cell::new(None)),
      hang_get: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for ToggleStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      let cnt = self.meta_get_cnt.get() + 1;
      self.meta_get_cnt.set(cnt);
      if self.hang_get.get() {
        pending::<()>().await;
      }
      if self.fail_once_get.get() == Some(cnt) {
        self.fail_once_get.set(None);
        return Err(ObjErr::RpcTransient("simulated probe timeout"));
      }
      if self.fail_from_get.get().is_some_and(|from| cnt >= from) {
        return Err(ObjErr::RpcTransient("simulated probe failure"));
      }
    }
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated scan timeout"));
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated list timeout"));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated fence timeout"));
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_mem_wal(backing: &[MemObjStore], writer_id: u64) -> WalRepStore<MemObjStore> {
  let nodes = backing
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

fn make_toggle_wal(
  reps: &[ToggleStore],
  budget: Duration,
  cooldown: Duration,
) -> WalRepStore<ToggleStore> {
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect();
  WalRepStore::with_writer_id(nodes, 7)
    .unwrap()
    .with_resolve_budget(budget)
    .with_cooldown(cooldown)
}

struct GateState {
  open: bool,
  entered: bool,
  enter_waker: Option<Waker>,
  waiters: Vec<Waker>,
}

/// Minimal commit gate used to pause a writer while it publishes a commit slot.
#[derive(Clone)]
struct CommitGate {
  state: Rc<RefCell<GateState>>,
}

impl CommitGate {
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
    for waker in waiters {
      waker.wake();
    }
  }

  async fn pass(&self) {
    {
      let mut st = self.state.borrow_mut();
      st.entered = true;
      if let Some(waker) = st.enter_waker.take() {
        waker.wake();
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

/// Replica store that can pause commit slot publishes and fail slot puts on one replica.
#[derive(Clone)]
struct GateReplica {
  rep_idx: usize,
  inner: MemObjStore,
  commit_gate: Option<CommitGate>,
  fail_slot_put_on_rep: Rc<Cell<Option<usize>>>,
}

impl GateReplica {
  fn is_commit_slot_payload(data: &[u8]) -> bool {
    // Compact SlotState header: 1-byte flags (bit 0 = committed, bit 1 = prepared).
    !data.is_empty() && (data[0] & 0b11) == 0b01
  }
}

impl ObjStore for GateReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("m/") {
      if self.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend(
          "injected uninstalled slot put failure".into(),
        ));
      }
      if Self::is_commit_slot_payload(data)
        && let Some(gate) = &self.commit_gate
      {
        gate.pass().await;
      }
      if self.fail_slot_put_on_rep.get() == Some(self.rep_idx) {
        return Err(ObjErr::Backend(
          "injected uninstalled slot put failure".into(),
        ));
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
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
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_gate_writer(
  backing: &[MemObjStore; 3],
  commit_gate: &CommitGate,
  fail_slot_put_on_rep: &Rc<Cell<Option<usize>>>,
  writer_id: u64,
) -> WalRepStore<GateReplica> {
  let nodes = (0..3)
    .map(|i| {
      ReplicaNode::new(
        format!("r{i}"),
        GateReplica {
          rep_idx: i,
          inner: backing[i].clone(),
          commit_gate: Some(commit_gate.clone()),
          fail_slot_put_on_rep: fail_slot_put_on_rep.clone(),
        },
      )
    })
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

async fn cool_replica_at(
  wal: &WalRepStore<ToggleStore>,
  reps: &[ToggleStore],
  cool_idx: usize,
  offline_li: &[&str],
  missing: &ObjKey,
) {
  reps[cool_idx].fail.set(true);
  for id in offline_li {
    assert!(wal.set_online(id, false));
  }
  for _ in 0..2 {
    let err = wal.get(missing).await.unwrap_err();
    assert!(matches!(err, ObjErr::QuorumUnavailable(_)));
  }
  reps[cool_idx].fail.set(false);
  for id in offline_li {
    assert!(wal.set_online(id, true));
  }
}

async fn cool_replica(wal: &WalRepStore<ToggleStore>, reps: &[ToggleStore], missing: &ObjKey) {
  cool_replica_at(wal, reps, 2, &["r1"], missing).await;
}

fn meta_key_for(key: &ObjKey) -> ObjKey {
  ObjKey::parse(&format!("m/{}", key.as_str())).unwrap()
}

async fn load_slot(store: &MemObjStore, key: &ObjKey) -> Vec<u8> {
  store.get(&meta_key_for(key)).await.unwrap().data
}

async fn store_slot(store: &MemObjStore, key: &ObjKey, raw: &[u8]) {
  store
    .put(&meta_key_for(key), raw, PutCond::overwrite())
    .await
    .unwrap();
}

fn set_entry_epoch(entry: &mut [u8], epoch: u64) {
  entry[0..8].copy_from_slice(&epoch.to_le_bytes());
}

fn set_entry_seq(entry: &mut [u8], seq: u64) {
  entry[8..16].copy_from_slice(&seq.to_le_bytes());
}

fn has_prepared(raw: &[u8]) -> bool {
  raw
    .first()
    .is_some_and(|flags| (flags & SLOT_HAS_PREPARED) != 0)
}

fn inject_prepared(raw: &[u8], mutate: impl FnOnce(&mut [u8; SLOT_ENTRY_LEN])) -> Vec<u8> {
  let committed = &raw[SLOT_HEADER_LEN..SLOT_HEADER_LEN + SLOT_ENTRY_LEN];
  let inline_tail = &raw[SLOT_HEADER_LEN + SLOT_ENTRY_LEN..];
  let mut prepared = [0_u8; SLOT_ENTRY_LEN];
  prepared.copy_from_slice(committed);
  mutate(&mut prepared);
  let mut out = Vec::with_capacity(SLOT_HEADER_LEN + SLOT_ENTRY_LEN * 2 + inline_tail.len());
  out.push((raw[0] & 0b0101) | SLOT_HAS_PREPARED);
  out.extend_from_slice(committed);
  out.extend_from_slice(&prepared);
  out.extend_from_slice(inline_tail);
  out
}

fn slot_with_prepared_entry(raw: &[u8], prepared_entry: &[u8]) -> Vec<u8> {
  let committed = &raw[SLOT_HEADER_LEN..SLOT_HEADER_LEN + SLOT_ENTRY_LEN];
  let inline_tail = &raw[SLOT_HEADER_LEN + SLOT_ENTRY_LEN..];
  assert_eq!(prepared_entry.len(), SLOT_ENTRY_LEN);
  let mut out = Vec::with_capacity(SLOT_HEADER_LEN + SLOT_ENTRY_LEN * 2 + inline_tail.len());
  out.push((raw[0] & 0b0101) | SLOT_HAS_PREPARED);
  out.extend_from_slice(committed);
  out.extend_from_slice(prepared_entry);
  out.extend_from_slice(inline_tail);
  out
}

async fn delete_blobs_for(store: &MemObjStore, logical: &str) {
  let suffix = format!("/{logical}");
  let mut cursor = None;
  loop {
    let mut req = ListPageReq::prefix("d/", 128);
    req.start_after = cursor.take();
    let page = store.list_page(&req).await.unwrap();
    for meta in &page.item_li {
      if meta.key.as_str().ends_with(&suffix) {
        assert!(store.delete(&meta.key, DeleteCond::any()).await.unwrap());
      }
    }
    if !page.truncated {
      break;
    }
    cursor = page.next_cursor;
  }
}

async fn mirror_store(src: &MemObjStore, dst: &MemObjStore) {
  let mut cursor = None;
  loop {
    let mut req = ListPageReq::prefix("", 256);
    req.start_after = cursor.take();
    let page = src.list_page(&req).await.unwrap();
    for meta in &page.item_li {
      let data = src.get(&meta.key).await.unwrap().data;
      dst
        .put(&meta.key, &data, PutCond::overwrite())
        .await
        .unwrap();
    }
    if !page.truncated {
      break;
    }
    cursor = page.next_cursor;
  }
}

async fn store_uniform_slot(backing: &[MemObjStore], key: &ObjKey) -> Vec<Vec<u8>> {
  let base = load_slot(&backing[0], key).await;
  for store in backing {
    store_slot(store, key, &base).await;
  }
  vec![base; backing.len()]
}

fn entry_slice(raw: &[u8]) -> &[u8] {
  &raw[SLOT_HEADER_LEN..SLOT_HEADER_LEN + SLOT_ENTRY_LEN]
}

async fn seed_lagging_prepared(
  backing: &[MemObjStore],
  key: &ObjKey,
) -> Result<u64, Box<dyn Error>> {
  let seeder = make_mem_wal(backing, 41);
  let v1 = seeder.put(key, b"v1", PutCond::if_absent()).await?;
  let r0_base = load_slot(&backing[0], key).await;
  let r1_base = load_slot(&backing[1], key).await;
  store_slot(&backing[2], key, &r0_base).await;
  assert!(seeder.set_online("r0", false));
  let v2 = seeder
    .put(key, b"v2", PutCond::if_version(v1.version))
    .await?;
  assert!(seeder.set_online("r0", true));
  let r2_raw = load_slot(&backing[2], key).await;
  let v2_entry = entry_slice(&r2_raw).to_vec();
  store_slot(&backing[1], key, &r1_base).await;
  delete_blobs_for(&backing[1], key.as_str()).await;
  let r0_prep = slot_with_prepared_entry(&r0_base, &v2_entry);
  store_slot(&backing[0], key, &r0_prep).await;
  Ok(v2.version)
}

async fn seed_five_lagging(backing: &[MemObjStore], key: &ObjKey) -> Result<(), Box<dyn Error>> {
  let seeder = make_mem_wal(backing, 51);
  let v1 = seeder.put(key, b"v1", PutCond::if_absent()).await?;
  let baseline = store_uniform_slot(backing, key).await;
  assert!(seeder.set_online("r0", false));
  assert!(seeder.set_online("r1", false));
  let _v2 = seeder
    .put(key, b"v2", PutCond::if_version(v1.version))
    .await?;
  assert!(seeder.set_online("r0", true));
  assert!(seeder.set_online("r1", true));
  let v2_entry = entry_slice(&load_slot(&backing[4], key).await).to_vec();
  for idx in [2_usize, 3] {
    store_slot(&backing[idx], key, &baseline[idx]).await;
    delete_blobs_for(&backing[idx], key.as_str()).await;
  }
  let r1_prep = slot_with_prepared_entry(&baseline[1], &v2_entry);
  store_slot(&backing[1], key, &r1_prep).await;
  Ok(())
}

#[hio::test]
async fn cooled_replica_probe_resolves_unresolved_prepare() -> Result<(), Box<dyn Error>> {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if282/cooled/resolve")?;
  let seeder = make_mem_wal(&backing, 10);
  let base = seeder.put(&key, b"v1", PutCond::if_absent()).await?;
  mirror_store(&backing[0], &backing[1]).await;
  mirror_store(&backing[0], &backing[2]).await;

  // Prepare v2 on r0 and r2, then let only r2 commit so r0 keeps prepared v2.
  let gate = CommitGate::closed();
  let fail_slot_put_on_rep = Rc::new(Cell::new(None));
  let writer = make_gate_writer(&backing, &gate, &fail_slot_put_on_rep, 20);
  assert!(writer.set_online("r1", false));
  let put_key = key.clone();
  let put_base = base.version;
  let task = spawn_local(async move {
    writer
      .put(&put_key, b"v2", PutCond::if_version(put_base))
      .await
  });
  gate.wait_entered().await;
  fail_slot_put_on_rep.set(Some(0));
  gate.open();
  let err = task.await.unwrap().unwrap_err();
  assert!(matches!(err, ObjErr::QuorumUnavailable(_)));

  let reps = [
    ToggleStore::new(backing[0].clone()),
    ToggleStore::new(backing[1].clone()),
    ToggleStore::new(backing[2].clone()),
  ];
  let wal = make_toggle_wal(&reps, Duration::from_millis(80), Duration::from_secs(5));
  let missing = ObjKey::parse("if282/cool/trip")?;
  cool_replica(&wal, &reps, &missing).await;

  let meta = wal.head(&key).await?;
  assert_eq!(meta.version, base.version + 1);
  assert_eq!(wal.get(&key).await?.data, b"v2");
  Ok(())
}

#[hio::test]
async fn catalog_page_falls_back_to_single_key_discovery() -> Result<(), Box<dyn Error>> {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let seed = make_mem_wal(&backing, 11);
  let k1 = ObjKey::parse("if282/page/a")?;
  let k2 = ObjKey::parse("if282/page/b")?;
  let meta1 = seed.put(&k1, b"p1", PutCond::if_absent()).await?;
  seed.put(&k2, b"p2", PutCond::if_absent()).await?;

  // Leave r0 with an unresolved prepared v2 while all replicas committed v1.
  let raw = load_slot(&backing[0], &k1).await;
  let injected = inject_prepared(&raw, |entry| set_entry_seq(entry, meta1.version + 1));
  store_slot(&backing[0], &k1, &injected).await;

  let reps = [
    ToggleStore::new(backing[0].clone()),
    ToggleStore::new(backing[1].clone()),
    ToggleStore::new(backing[2].clone()),
  ];
  let wal = make_toggle_wal(&reps, Duration::from_millis(80), Duration::from_secs(5));
  let missing = ObjKey::parse("if282/cool/trip")?;
  cool_replica(&wal, &reps, &missing).await;

  let scan = ListPageReq::prefix("if282/page/", 8);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li.len(), 2);
  assert_eq!(page.item_li[0].data, b"p1");
  assert_eq!(page.item_li[1].data, b"p2");
  Ok(())
}

#[hio::test]
async fn stale_prepared_slots_clear_only_when_superseded() -> Result<(), Box<dyn Error>> {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let wal = make_mem_wal(&backing, 31);

  // Same-epoch lower prepared on every replica is cleared once superseded.
  let k_stale = ObjKey::parse("if282/cleanup/same-epoch")?;
  let base = wal.put(&k_stale, b"same", PutCond::if_absent()).await?;
  let baseline = store_uniform_slot(&backing, &k_stale).await;
  for (store, raw) in backing.iter().zip(&baseline) {
    let stale = inject_prepared(raw, |entry| {
      set_entry_seq(entry, base.version.saturating_sub(1));
    });
    store_slot(store, &k_stale, &stale).await;
  }
  assert_eq!(wal.get(&k_stale).await?.data, b"same");
  for (store, raw) in backing.iter().zip(&baseline) {
    let after = load_slot(store, &k_stale).await;
    assert_eq!(after.as_slice(), raw.as_slice());
  }

  // Older-epoch prepared is cleared even when its sequence number is higher.
  let scope = "if282-cleanup-epoch";
  assert_eq!(wal.fence_epoch(scope, Epoch(1)).await?, Epoch(1));
  let k_epoch = ObjKey::parse("if282/cleanup/older-epoch")?;
  let epoch_base = wal
    .put(
      &k_epoch,
      b"epoch",
      PutCond::if_absent().with_fence(scope, Epoch(1)),
    )
    .await?;
  let epoch_baseline = store_uniform_slot(&backing, &k_epoch).await;
  for (store, raw) in backing.iter().zip(&epoch_baseline) {
    let stale = inject_prepared(raw, |entry| {
      set_entry_epoch(entry, 0);
      set_entry_seq(entry, epoch_base.version + 5);
    });
    store_slot(store, &k_epoch, &stale).await;
  }
  assert_eq!(wal.get(&k_epoch).await?.data, b"epoch");
  for (store, raw) in backing.iter().zip(&epoch_baseline) {
    let after = load_slot(store, &k_epoch).await;
    assert_eq!(after.as_slice(), raw.as_slice());
  }

  // Same-epoch higher prepared may still be in flight and must stay untouched.
  let k_active = ObjKey::parse("if282/cleanup/active-higher")?;
  let active_base = wal.put(&k_active, b"active", PutCond::if_absent()).await?;
  let active_uniform = store_uniform_slot(&backing, &k_active).await;
  let mut active_raw = Vec::with_capacity(3);
  for (store, raw) in backing.iter().zip(&active_uniform) {
    let injected = inject_prepared(raw, |entry| set_entry_seq(entry, active_base.version + 1));
    store_slot(store, &k_active, &injected).await;
    active_raw.push(injected);
  }
  assert_eq!(wal.get(&k_active).await?.data, b"active");
  for (store, raw) in backing.iter().zip(&active_raw) {
    let after = load_slot(store, &k_active).await;
    assert!(has_prepared(&after));
    assert_eq!(after.as_slice(), raw.as_slice());
  }

  // A prepared slot on a lagging replica stays intact when the majority only holds
  // an equal committed version, so an in-flight writer is not forced into a false
  // VersionConflict. The next prepare probe repairs the replica atomically.
  let k_global = ObjKey::parse("if282/cleanup/majority")?;
  let g1 = wal.put(&k_global, b"g1", PutCond::if_absent()).await?;
  store_uniform_slot(&backing, &k_global).await;
  assert!(wal.set_online("r0", false));
  let g2 = wal
    .put(&k_global, b"g2", PutCond::if_version(g1.version))
    .await?;
  assert!(wal.set_online("r0", true));
  let r0_base = load_slot(&backing[0], &k_global).await;
  let r1_raw = load_slot(&backing[1], &k_global).await;
  let v2_entry = entry_slice(&r1_raw);
  let injected = slot_with_prepared_entry(&r0_base, v2_entry);
  store_slot(&backing[0], &k_global, &injected).await;
  let meta = wal.head(&k_global).await?;
  assert_eq!(meta.version, g2.version);
  let after = load_slot(&backing[0], &k_global).await;
  assert_eq!(after.as_slice(), injected.as_slice());
  assert!(has_prepared(&after));
  assert!(wal.set_online("r2", false));
  let g3 = wal
    .put(&k_global, b"g3", PutCond::if_version(g2.version))
    .await?;
  assert!(wal.set_online("r2", true));
  assert_eq!(g3.version, g2.version + 1);
  assert!(!has_prepared(&load_slot(&backing[0], &k_global).await));
  Ok(())
}

#[hio::test]
async fn catalog_page_refreshes_online_for_cooled_payload_holder() -> Result<(), Box<dyn Error>> {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if282/page/cooled-holder")?;
  let v2_version = seed_lagging_prepared(&backing, &key).await?;
  let reps = [
    ToggleStore::new(backing[0].clone()),
    ToggleStore::new(backing[1].clone()),
    ToggleStore::new(backing[2].clone()),
  ];
  let wal = make_toggle_wal(&reps, Duration::from_millis(80), Duration::from_secs(5));
  let missing = ObjKey::parse("if282/cool/trip-holder")?;
  cool_replica(&wal, &reps, &missing).await;

  let scan = ListPageReq::prefix("if282/page/", 8);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li.len(), 1);
  assert_eq!(page.item_li[0].meta.version, v2_version);
  assert_eq!(page.item_li[0].data, b"v2");
  Ok(())
}

#[hio::test]
async fn put_probe_resolves_prepare_via_cooled_replica() -> Result<(), Box<dyn Error>> {
  let backing = [
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
  ];
  let key = ObjKey::parse("if282/slot/cooled-resolve")?;
  seed_five_lagging(&backing, &key).await?;
  let reps: Vec<ToggleStore> = backing
    .iter()
    .map(|store| ToggleStore::new(store.clone()))
    .collect();
  let wal = make_toggle_wal(&reps, Duration::from_millis(80), Duration::from_secs(5));
  let missing = ObjKey::parse("if282/cool/trip-slot")?;
  cool_replica_at(&wal, &reps, 4, &["r0", "r1"], &missing).await;
  for rep in &reps {
    rep.meta_get_cnt.set(0);
  }
  reps[0].fail_once_get.set(Some(3));

  let meta = wal.put(&key, b"v3", PutCond::overwrite()).await?;
  assert_eq!(meta.version, 3);
  assert_eq!(wal.get(&key).await?.data, b"v3");
  Ok(())
}

#[hio::test]
async fn put_probe_reports_unresolved_prepare_on_cooled_probe_failure() -> Result<(), Box<dyn Error>>
{
  for hang in [false, true] {
    let backing = [
      MemObjStore::new(),
      MemObjStore::new(),
      MemObjStore::new(),
      MemObjStore::new(),
      MemObjStore::new(),
    ];
    let key = ObjKey::parse(&format!("if282/slot/cooled-fail-{hang}"))?;
    seed_five_lagging(&backing, &key).await?;
    let reps: Vec<ToggleStore> = backing
      .iter()
      .map(|store| ToggleStore::new(store.clone()))
      .collect();
    let wal = make_toggle_wal(&reps, Duration::from_millis(60), Duration::from_secs(5));
    let missing = ObjKey::parse(&format!("if282/cool/trip-fail-{hang}"))?;
    cool_replica_at(&wal, &reps, 4, &["r0", "r1"], &missing).await;
    for rep in &reps {
      rep.meta_get_cnt.set(0);
    }
    reps[0].fail_from_get.set(Some(3));
    reps[2].fail_from_get.set(Some(2));
    if hang {
      reps[4].hang_get.set(true);
    } else {
      reps[4].fail.set(true);
    }

    let err = wal
      .put(&key, b"v3", PutCond::overwrite())
      .await
      .unwrap_err();
    assert!(matches!(err, ObjErr::UnresolvedPrepare(_)), "err={err:?}");
  }
  Ok(())
}
