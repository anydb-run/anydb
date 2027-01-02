//! LR2_10 regression tests for unresolved-prepare discovery and slot-level guards.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

const SLOT_HEADER_LEN: usize = 16;
const SLOT_ENTRY_LEN: usize = 80;
const SLOT_HAS_PREPARED: u8 = 0b10;

type InjectStep = (MemObjStore, ObjKey, Vec<u8>);
type InjectActions = Rc<RefCell<Option<(Vec<InjectStep>, Option<Rc<Cell<bool>>>)>>>;

#[derive(Clone)]
struct FaultStore {
  inner: MemObjStore,
  meta_get_delay: Rc<Cell<Option<Duration>>>,
  fail_meta_get: Rc<Cell<bool>>,
  meta_get_cnt: Rc<Cell<usize>>,
  on_meta_get_at: Rc<Cell<Option<usize>>>,
  on_meta_get_actions: InjectActions,
}

impl FaultStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      meta_get_delay: Rc::new(Cell::new(None)),
      fail_meta_get: Rc::new(Cell::new(false)),
      meta_get_cnt: Rc::new(Cell::new(0)),
      on_meta_get_at: Rc::new(Cell::new(None)),
      on_meta_get_actions: Rc::new(RefCell::new(None)),
    }
  }

  fn trigger_on_meta_get(
    &self,
    at: usize,
    writes: Vec<InjectStep>,
    fail_flag: Option<Rc<Cell<bool>>>,
  ) {
    self.meta_get_cnt.set(0);
    self.on_meta_get_at.set(Some(at));
    *self.on_meta_get_actions.borrow_mut() = Some((writes, fail_flag));
  }
}

impl ObjStore for FaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      let cnt = self.meta_get_cnt.get() + 1;
      self.meta_get_cnt.set(cnt);
      if self.on_meta_get_at.get() == Some(cnt) {
        self.on_meta_get_at.set(None);
        let taken = self.on_meta_get_actions.borrow_mut().take();
        if let Some((writes, fail_flag)) = taken {
          for (store, key, raw) in writes {
            store
              .put(&meta_key_for(&key), &raw, PutCond::overwrite())
              .await?;
          }
          if let Some(flag) = fail_flag {
            flag.set(true);
          }
        }
      }
      if self.fail_meta_get.get() {
        return Err(ObjErr::RpcTransient("simulated probe failure"));
      }
      if let Some(delay) = self.meta_get_delay.get() {
        sleep(delay).await;
      }
    }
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

fn make_mem_wal(backing: &[MemObjStore], writer_id: u64) -> WalRepStore<MemObjStore> {
  let nodes = backing
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

fn make_fault_wal(
  reps: &[FaultStore],
  writer_id: u64,
  budget: Duration,
) -> WalRepStore<FaultStore> {
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id)
    .unwrap()
    .with_resolve_budget(budget)
}

fn meta_key_for(key: &ObjKey) -> ObjKey {
  ObjKey::parse(&format!("m/{}", key.as_str())).unwrap()
}

fn entry_slice(raw: &[u8]) -> &[u8] {
  &raw[SLOT_HEADER_LEN..SLOT_HEADER_LEN + SLOT_ENTRY_LEN]
}

fn has_prepared(raw: &[u8]) -> bool {
  raw
    .get(6)
    .is_some_and(|flags| (flags & SLOT_HAS_PREPARED) != 0)
}

fn stamp_wrs2_hdr(hdr: &mut [u8], flags: u8) {
  hdr[6] = flags;
  let crc = crc32c_simd::crc32c(&hdr[..12]);
  hdr[12..16].copy_from_slice(&crc.to_le_bytes());
}

fn build_prepared_only(entry: &[u8]) -> Vec<u8> {
  assert_eq!(entry.len(), SLOT_ENTRY_LEN);
  let mut out = vec![0_u8; SLOT_HEADER_LEN + SLOT_ENTRY_LEN];
  out[0..4].copy_from_slice(b"WRS2");
  out[4..6].copy_from_slice(&2_u16.to_le_bytes());
  stamp_wrs2_hdr(&mut out[..SLOT_HEADER_LEN], SLOT_HAS_PREPARED);
  out[SLOT_HEADER_LEN..].copy_from_slice(entry);
  out
}

fn build_committed_and_prepared(committed_raw: &[u8], prepared_entry: &[u8]) -> Vec<u8> {
  let committed = entry_slice(committed_raw);
  let inline_tail = &committed_raw[SLOT_HEADER_LEN + SLOT_ENTRY_LEN..];
  assert_eq!(prepared_entry.len(), SLOT_ENTRY_LEN);
  let mut out = Vec::with_capacity(SLOT_HEADER_LEN + SLOT_ENTRY_LEN * 2 + inline_tail.len());
  out.extend_from_slice(&committed_raw[..SLOT_HEADER_LEN]);
  let flags = (committed_raw[6] & 0b0101) | SLOT_HAS_PREPARED;
  stamp_wrs2_hdr(&mut out[..SLOT_HEADER_LEN], flags);
  out.extend_from_slice(committed);
  out.extend_from_slice(prepared_entry);
  out.extend_from_slice(inline_tail);
  out
}

async fn load_slot(store: &MemObjStore, key: &ObjKey) -> Vec<u8> {
  store.get(&meta_key_for(key)).await.unwrap().data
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

async fn seed_two_committed_raw(
  backing: &[MemObjStore],
  key: &ObjKey,
  v1_data: &[u8],
  v2_data: &[u8],
) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>), Box<dyn Error>> {
  let seeder = make_mem_wal(backing, 11);
  let v1 = seeder.put(key, v1_data, PutCond::if_absent()).await?;
  let v1_raw = load_slot(&backing[0], key).await;
  let v2 = seeder
    .put(key, v2_data, PutCond::if_version(v1.version))
    .await?;
  assert_eq!(v2.version, 2);
  let v2_raw = load_slot(&backing[0], key).await;
  let v2_entry = entry_slice(&v2_raw).to_vec();
  Ok((v1_raw, v2_raw, v2_entry))
}

async fn seed_prepared_and_committed_split(
  key: &ObjKey,
  backing: &[MemObjStore],
) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>), Box<dyn Error>> {
  let tmp = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let seeder = make_mem_wal(&tmp, 21);
  let v1 = seeder.put(key, b"v1", PutCond::if_absent()).await?;
  let v1_raw = load_slot(&tmp[0], key).await;
  let v2 = seeder
    .put(key, b"v2-epoch0", PutCond::if_version(v1.version))
    .await?;
  assert_eq!(v2.version, 2);
  let v2_raw = load_slot(&tmp[0], key).await;
  let v2_entry = entry_slice(&v2_raw).to_vec();
  mirror_store(&tmp[0], &backing[0]).await;
  mirror_store(&tmp[0], &backing[1]).await;
  mirror_store(&tmp[0], &backing[2]).await;
  // Reset slots to v1 while keeping the immutable v2 blob on all backing stores.
  for store in backing {
    store
      .put(&meta_key_for(key), &v1_raw, PutCond::overwrite())
      .await?;
  }
  Ok((v1_raw, v2_raw, v2_entry))
}

#[hio::test]
async fn bypass_a_cross_epoch_prepare_probes_and_rejects_seq_regression()
-> Result<(), Box<dyn Error>> {
  // Sub-case A1: epoch-1 writer sees (c=v1@e0/s1, p=v2@e0/s2) on r0 in prepare_slot_on
  // while r2 committed v2@e0/s2 right after discover_quorum read v1.
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("lr2_10/bypass_a/cross_epoch")?;
  let (v1_raw, v2_raw, v2_entry) = seed_prepared_and_committed_split(&key, &backing).await?;
  let r0_prep_raw = build_committed_and_prepared(&v1_raw, &v2_entry);

  let reps = [
    FaultStore::new(backing[0].clone()),
    FaultStore::new(backing[1].clone()),
    FaultStore::new(backing[2].clone()),
  ];
  let wal = make_fault_wal(&reps, 31, Duration::from_millis(100));
  let scope = "lr2-10-a1";
  assert_eq!(wal.fence_epoch(scope, Epoch(1)).await?, Epoch(1));

  // On r0's second metadata get (inside prepare_slot_on), install the epoch-0 prepare on r0
  // and commit on r2 so the epoch-1 writer must probe and detect v2 instead of clobbering it.
  reps[0].trigger_on_meta_get(
    2,
    vec![
      (backing[0].clone(), key.clone(), r0_prep_raw),
      (backing[2].clone(), key.clone(), v2_raw),
    ],
    None,
  );

  let err = wal
    .put(
      &key,
      b"epoch1-seq2",
      PutCond::overwrite().with_fence(scope, Epoch(1)),
    )
    .await
    .unwrap_err();
  assert!(
    matches!(err, ObjErr::VersionConflict { .. }),
    "expected VersionConflict, got {err:?}"
  );
  let got = wal.get(&key).await?;
  assert_eq!(got.data, b"v2-epoch0");
  assert_eq!(got.meta.epoch, Epoch(0));
  assert_eq!(got.meta.version, 2);

  // Sub-case A2: epoch-1 writer with same seq as committed epoch-0 entry is rejected directly.
  let backing2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key2 = ObjKey::parse("lr2_10/bypass_a/seq_guard")?;
  let (_, v2_raw2, _) = seed_prepared_and_committed_split(&key2, &backing2).await?;
  let reps2 = [
    FaultStore::new(backing2[0].clone()),
    FaultStore::new(backing2[1].clone()),
    FaultStore::new(backing2[2].clone()),
  ];
  let wal2 = make_fault_wal(&reps2, 32, Duration::from_millis(100));
  let scope2 = "lr2-10-a2";
  assert_eq!(wal2.fence_epoch(scope2, Epoch(1)).await?, Epoch(1));
  reps2[0].trigger_on_meta_get(
    2,
    vec![
      (backing2[0].clone(), key2.clone(), v2_raw2.clone()),
      (backing2[2].clone(), key2.clone(), v2_raw2),
    ],
    None,
  );
  let err2 = wal2
    .put(
      &key2,
      b"regress-seq",
      PutCond::overwrite().with_fence(scope2, Epoch(1)),
    )
    .await
    .unwrap_err();
  assert!(
    matches!(err2, ObjErr::VersionConflict { .. }),
    "expected VersionConflict, got {err2:?}"
  );
  let got2 = wal2.get(&key2).await?;
  assert_eq!(got2.data, b"v2-epoch0");
  assert_eq!(got2.meta.epoch, Epoch(0));
  assert_eq!(got2.meta.version, 2);

  // Sub-case A3: cross-epoch prepare with a failing peer must return UnresolvedPrepare.
  let backing3 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key3 = ObjKey::parse("lr2_10/bypass_a/fail_probe")?;
  let (v1_raw3, _, v2_entry3) = seed_prepared_and_committed_split(&key3, &backing3).await?;
  let r0_prep3 = build_committed_and_prepared(&v1_raw3, &v2_entry3);
  let reps3 = [
    FaultStore::new(backing3[0].clone()),
    FaultStore::new(backing3[1].clone()),
    FaultStore::new(backing3[2].clone()),
  ];
  let wal3 = make_fault_wal(&reps3, 33, Duration::from_millis(60));
  let scope3 = "lr2-10-a3";
  assert_eq!(wal3.fence_epoch(scope3, Epoch(1)).await?, Epoch(1));
  reps3[0].trigger_on_meta_get(
    2,
    vec![(backing3[0].clone(), key3.clone(), r0_prep3)],
    Some(reps3[2].fail_meta_get.clone()),
  );
  let err3 = wal3
    .put(
      &key3,
      b"must-not-clobber",
      PutCond::overwrite().with_fence(scope3, Epoch(1)),
    )
    .await
    .unwrap_err();
  assert!(
    matches!(err3, ObjErr::UnresolvedPrepare(_)),
    "expected UnresolvedPrepare, got {err3:?}"
  );
  assert!(has_prepared(&load_slot(&backing3[0], &key3).await));
  Ok(())
}

#[hio::test]
async fn bypass_b_probes_lower_unresolved_version_after_higher_ruled_out()
-> Result<(), Box<dyn Error>> {
  let backing: [MemObjStore; 5] = [
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
  ];
  let key = ObjKey::parse("lr2_10/bypass_b/multi_prepare")?;

  // Build v2 (seq=2) on a helper store and copy its blob onto r4.
  let tmp = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let (_, v2_raw, v2_entry) = seed_two_committed_raw(&tmp, &key, b"v1", b"committed-v2").await?;
  let seeder = make_mem_wal(&tmp, 99);
  let _v3 = seeder
    .put(&key, b"aborted-v3", PutCond::if_version(2))
    .await?;
  let v3_entry = entry_slice(&load_slot(&tmp[0], &key).await).to_vec();

  // r0, r1: prepared v2; r2: prepared v3; r3: empty (rules out v3); r4: committed v2.
  let p_v2 = build_prepared_only(&v2_entry);
  let p_v3 = build_prepared_only(&v3_entry);
  backing[0]
    .put(&meta_key_for(&key), &p_v2, PutCond::overwrite())
    .await?;
  backing[1]
    .put(&meta_key_for(&key), &p_v2, PutCond::overwrite())
    .await?;
  backing[2]
    .put(&meta_key_for(&key), &p_v3, PutCond::overwrite())
    .await?;
  mirror_store(&tmp[0], &backing[4]).await;
  backing[4]
    .put(&meta_key_for(&key), &v2_raw, PutCond::overwrite())
    .await?;

  let reps: Vec<FaultStore> = backing
    .iter()
    .map(|store| FaultStore::new(store.clone()))
    .collect();
  // Ensure initial quorum collects [r0, r1, r2], then r3 responds before r4.
  reps[3].meta_get_delay.set(Some(Duration::from_millis(15)));
  reps[4].meta_get_delay.set(Some(Duration::from_millis(40)));
  let wal = make_fault_wal(&reps, 41, Duration::from_millis(150));

  let got = wal.get(&key).await?;
  assert_eq!(got.data, b"committed-v2");
  assert_eq!(got.meta.version, 2);
  Ok(())
}

#[hio::test]
async fn bug4_lower_commit_does_not_stop_probe_for_higher_unresolved_prepare()
-> Result<(), Box<dyn Error>> {
  let backing: [MemObjStore; 5] = [
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
  ];
  let key = ObjKey::parse("lr2_10/bug4/committed_resolved")?;

  let tmp = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let (v1_raw, v2_raw, v2_entry) =
    seed_two_committed_raw(&tmp, &key, b"lower-v1", b"higher-v2").await?;
  let v1_entry = entry_slice(&v1_raw).to_vec();

  // r0: prepared v1; r1, r2: prepared v2; r3: committed v1; r4: committed v2.
  let p_v1 = build_prepared_only(&v1_entry);
  let p_v2 = build_prepared_only(&v2_entry);
  backing[0]
    .put(&meta_key_for(&key), &p_v1, PutCond::overwrite())
    .await?;
  backing[1]
    .put(&meta_key_for(&key), &p_v2, PutCond::overwrite())
    .await?;
  backing[2]
    .put(&meta_key_for(&key), &p_v2, PutCond::overwrite())
    .await?;
  mirror_store(&tmp[0], &backing[3]).await;
  backing[3]
    .put(&meta_key_for(&key), &v1_raw, PutCond::overwrite())
    .await?;
  mirror_store(&tmp[0], &backing[4]).await;
  backing[4]
    .put(&meta_key_for(&key), &v2_raw, PutCond::overwrite())
    .await?;

  let reps: Vec<FaultStore> = backing
    .iter()
    .map(|store| FaultStore::new(store.clone()))
    .collect();
  // Initial quorum collects [r0, r1, r2]; r3 returns c=v1 before r4 returns c=v2.
  reps[3].meta_get_delay.set(Some(Duration::from_millis(15)));
  reps[4].meta_get_delay.set(Some(Duration::from_millis(40)));
  let wal = make_fault_wal(&reps, 51, Duration::from_millis(150));

  let got = wal.get(&key).await?;
  assert_eq!(got.data, b"higher-v2");
  assert_eq!(got.meta.version, 2);
  Ok(())
}

#[hio::test]
async fn bypass_c_offline_replica_blocks_discover_and_slot_clear() -> Result<(), Box<dyn Error>> {
  // Part C1: discover_quorum must return UnresolvedPrepare when an offline replica
  // may still hold the commit for an unresolved prepared version.
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("lr2_10/bypass_c/discover")?;
  let (v1_raw, v2_raw, v2_entry) = seed_prepared_and_committed_split(&key, &backing).await?;
  let r0_prep_raw = build_committed_and_prepared(&v1_raw, &v2_entry);
  backing[0]
    .put(&meta_key_for(&key), &r0_prep_raw, PutCond::overwrite())
    .await?;
  backing[2]
    .put(&meta_key_for(&key), &v2_raw, PutCond::overwrite())
    .await?;

  let wal = make_mem_wal(&backing, 61);
  assert!(wal.set_online("r2", false));
  let err = wal.get(&key).await.unwrap_err();
  assert!(
    matches!(err, ObjErr::UnresolvedPrepare(_)),
    "expected UnresolvedPrepare, got {err:?}"
  );
  let put_err = wal
    .put(&key, b"v3-must-fail", PutCond::if_version(1))
    .await
    .unwrap_err();
  assert!(
    matches!(put_err, ObjErr::UnresolvedPrepare(_)),
    "expected UnresolvedPrepare, got {put_err:?}"
  );
  assert!(wal.set_online("r2", true));
  assert_eq!(wal.get(&key).await?.data, b"v2-epoch0");

  // Part C2: probe_and_resolve_prepared in slot.rs must also reject clearing a prepared
  // entry when an offline replica could still hold its commit.
  let backing2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key2 = ObjKey::parse("lr2_10/bypass_c/slot_probe")?;
  let (v1_raw2, v2_raw2, v2_entry2) = seed_prepared_and_committed_split(&key2, &backing2).await?;
  let r0_prep2 = build_committed_and_prepared(&v1_raw2, &v2_entry2);
  backing2[2]
    .put(&meta_key_for(&key2), &v2_raw2, PutCond::overwrite())
    .await?;
  let reps2 = [
    FaultStore::new(backing2[0].clone()),
    FaultStore::new(backing2[1].clone()),
    FaultStore::new(backing2[2].clone()),
  ];
  let wal2 = make_fault_wal(&reps2, 62, Duration::from_millis(100));
  assert!(wal2.set_online("r2", false));
  let scope_c2 = "lr2-10-c2";
  assert_eq!(wal2.fence_epoch(scope_c2, Epoch(1)).await?, Epoch(1));
  reps2[0].trigger_on_meta_get(2, vec![(backing2[0].clone(), key2.clone(), r0_prep2)], None);
  let slot_err = wal2
    .put(
      &key2,
      b"v3-must-not-clear",
      PutCond::overwrite().with_fence(scope_c2, Epoch(1)),
    )
    .await
    .unwrap_err();
  assert!(
    matches!(slot_err, ObjErr::UnresolvedPrepare(_)),
    "expected UnresolvedPrepare, got {slot_err:?}"
  );
  assert!(has_prepared(&load_slot(&backing2[0], &key2).await));
  assert!(wal2.set_online("r2", true));
  assert_eq!(wal2.get(&key2).await?.data, b"v2-epoch0");
  Ok(())
}

#[hio::test]
async fn negative_fully_observed_or_impossible_prepare_proceeds() -> Result<(), Box<dyn Error>> {
  // N1: all 3 replicas responded and none committed v2 -> no false UnresolvedPrepare.
  let b3 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let k3 = ObjKey::parse("lr2_10/negative/all_seen")?;
  let (v1_raw, _, v2_entry) = seed_prepared_and_committed_split(&k3, &b3).await?;
  let prep_raw = build_committed_and_prepared(&v1_raw, &v2_entry);
  b3[0]
    .put(&meta_key_for(&k3), &prep_raw, PutCond::overwrite())
    .await?;
  b3[1]
    .put(&meta_key_for(&k3), &prep_raw, PutCond::overwrite())
    .await?;
  let w3 = make_mem_wal(&b3, 71);
  assert_eq!(w3.get(&k3).await?.data, b"v1");
  let v3 = w3.put(&k3, b"v3", PutCond::if_version(1)).await?;
  assert_eq!(v3.version, 3);
  assert_eq!(w3.get(&k3).await?.data, b"v3");

  // N2: 5-replica cluster with r4 offline, but r1/r2/r3 all lack v2 (5 - 3 = 2 < quorum 3).
  let b5: [MemObjStore; 5] = [
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
    MemObjStore::new(),
  ];
  let k5 = ObjKey::parse("lr2_10/negative/impossible_quorum")?;
  let tmp = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let (v1_raw5, _, v2_entry5) = seed_two_committed_raw(&tmp, &k5, b"v1", b"uncommitted-v2").await?;
  let prep_raw5 = build_committed_and_prepared(&v1_raw5, &v2_entry5);
  for store in &b5 {
    mirror_store(&tmp[0], store).await;
    store
      .put(&meta_key_for(&k5), &v1_raw5, PutCond::overwrite())
      .await?;
  }
  b5[0]
    .put(&meta_key_for(&k5), &prep_raw5, PutCond::overwrite())
    .await?;
  let w5 = make_mem_wal(&b5, 72);
  assert!(w5.set_online("r4", false));
  assert_eq!(w5.get(&k5).await?.data, b"v1");
  let put5 = w5.put(&k5, b"v3-five", PutCond::if_version(1)).await?;
  assert_eq!(put5.version, 3);
  assert_eq!(w5.get(&k5).await?.data, b"v3-five");
  Ok(())
}
