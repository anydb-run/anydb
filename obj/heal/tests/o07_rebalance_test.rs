//! O07 acceptance suite: same-length conflict preservation, concurrent source overwrite
//! protection, pre-switch & post-switch crash recovery, and zero double-counting.

use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  HealErr, HealResult, LocatorSwitch, PoolRebalancer, RebalanceCfg, RebalanceCheckpoint,
  RebalanceStats, SeenGenerations, StoreLocatorSwitch, SwitchCommit,
};
use anydb_spi_obj::{
  Checksum, DeleteCond, DeleteMatch, ListCursor, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;

#[derive(Clone)]
struct HookSrc {
  inner: MemObjStore,
  overwrite_on_delete: Rc<Cell<bool>>,
  fail_delete: Rc<Cell<bool>>,
  overwrite_on_head_n: Rc<Cell<Option<usize>>>,
  head_calls: Rc<Cell<usize>>,
}

impl HookSrc {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      overwrite_on_delete: Rc::new(Cell::new(false)),
      fail_delete: Rc::new(Cell::new(false)),
      overwrite_on_head_n: Rc::new(Cell::new(None)),
      head_calls: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for HookSrc {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let n = self.head_calls.get() + 1;
    self.head_calls.set(n);
    if self.overwrite_on_head_n.get() == Some(n) {
      self.overwrite_on_head_n.set(None);
      self.inner.put(key, b"new", PutCond::overwrite()).await?;
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if matches!(cond.match_cond, DeleteMatch::IfVersion(_)) {
      if self.fail_delete.get() {
        return Err(ObjErr::Backend(
          "injected crash before conditional delete".into(),
        ));
      }
      if self.overwrite_on_delete.get() {
        self.overwrite_on_delete.set(false);
        self.inner.put(key, b"new", PutCond::overwrite()).await?;
      }
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct HookSwitch {
  inner: StoreLocatorSwitch<MemObjStore>,
  fail_commit: Rc<Cell<bool>>,
}

impl HookSwitch {
  fn new(meta: MemObjStore) -> Self {
    Self {
      inner: StoreLocatorSwitch::new(meta),
      fail_commit: Rc::new(Cell::new(false)),
    }
  }
}

impl LocatorSwitch for HookSwitch {
  async fn lookup_commit(
    &self,
    key: &ObjKey,
    src_version: u64,
  ) -> HealResult<Option<SwitchCommit>> {
    self.inner.lookup_commit(key, src_version).await
  }

  async fn commit_switch(&self, commit: &SwitchCommit) -> HealResult<()> {
    if self.fail_commit.get() {
      return Err(HealErr::Switch(Box::from(
        "injected crash before switch commit",
      )));
    }
    self.inner.commit_switch(commit).await
  }

  async fn clear_commit(&self, key: &ObjKey, src_version: u64) -> HealResult<()> {
    self.inner.clear_commit(key, src_version).await
  }
}

#[hio::test]
async fn o07_same_length_conflict_preserves_source_and_reports_zero_migrated() {
  let src = HookSrc::new();
  let dst = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let key = ObjKey::parse("obj/a").unwrap();
  src.put(&key, b"one", PutCond::if_absent()).await.unwrap();
  dst.put(&key, b"two", PutCond::if_absent()).await.unwrap();

  let reb = PoolRebalancer::new(RebalanceCfg::default());

  // Both simple wrapper and checked API must keep source intact with migrated == 0.
  let s1 = reb.rebalance_prefix(&src, &dst, "obj/").await.unwrap();
  assert_eq!(s1.migrated, 0);
  assert_eq!(s1.skipped, 1);
  assert_eq!(s1.conflicts, 1);
  assert_eq!(src.get(&key).await.unwrap().data, b"one");
  assert_eq!(dst.get(&key).await.unwrap().data, b"two");

  let s2 = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(s2.migrated, 0);
  assert_eq!(s2.skipped, 1);
  assert_eq!(s2.conflicts, 1);
  assert_eq!(src.get(&key).await.unwrap().data, b"one");
  assert_eq!(dst.get(&key).await.unwrap().data, b"two");
}

#[hio::test]
async fn o07_concurrent_source_overwrite_never_misdeletes_new_version() {
  // Case A: source overwritten between get and pre-switch head check.
  let src_a = HookSrc::new();
  let dst_a = MemObjStore::new();
  let sw_a = StoreLocatorSwitch::new(MemObjStore::new());
  let key = ObjKey::parse("obj/race").unwrap();
  src_a.put(&key, b"old", PutCond::if_absent()).await.unwrap();
  // Head call #1 = pre_switch right after atomic get (trigger overwrite right here).
  src_a.overwrite_on_head_n.set(Some(1));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let sa = reb
    .rebalance_prefix_checked(&src_a, &dst_a, &sw_a, "obj/")
    .await
    .unwrap();
  assert_eq!(sa.migrated, 0);
  assert_eq!(sa.version_conflicts, 1);
  assert_eq!(sa.skipped, 1);
  assert_eq!(src_a.get(&key).await.unwrap().data, b"new");

  // Case B: source overwritten right after commit_switch before delete_if_version.
  let src_b = HookSrc::new();
  let dst_b = MemObjStore::new();
  let sw_b = StoreLocatorSwitch::new(MemObjStore::new());
  src_b.put(&key, b"old", PutCond::if_absent()).await.unwrap();
  src_b.overwrite_on_delete.set(true);

  let sb = reb
    .rebalance_prefix_checked(&src_b, &dst_b, &sw_b, "obj/")
    .await
    .unwrap();
  assert_eq!(sb.migrated, 0);
  assert_eq!(sb.version_conflicts, 1);
  assert_eq!(sb.skipped, 1);
  assert_eq!(src_b.get(&key).await.unwrap().data, b"new");
  assert_eq!(dst_b.get(&key).await.unwrap().data, b"old");
}

#[hio::test]
async fn o07_crash_before_switch_commit_recovers_cleanly_without_double_count() {
  let src = HookSrc::new();
  let dst = MemObjStore::new();
  let sw = HookSwitch::new(MemObjStore::new());
  let key = ObjKey::parse("obj/pre").unwrap();
  src
    .put(&key, b"payload-pre", PutCond::if_absent())
    .await
    .unwrap();

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  sw.fail_commit.set(true);
  assert!(matches!(
    reb.rebalance_prefix_checked(&src, &dst, &sw, "obj/").await,
    Err(HealErr::Switch(_))
  ));
  assert_eq!(src.get(&key).await.unwrap().data, b"payload-pre");
  assert_eq!(dst.get(&key).await.unwrap().data, b"payload-pre");

  // Re-run after crash: verifies dst digest matches src, commits switch, deletes v1.
  sw.fail_commit.set(false);
  let pass2 = reb
    .rebalance_prefix_checked(&src, &dst, &sw, "obj/")
    .await
    .unwrap();
  assert_eq!(pass2.migrated, 1);
  assert_eq!(pass2.cleaned_up, 0);
  assert_eq!(pass2.conflicts, 0);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, b"payload-pre");

  // Repeated execution must not double-count.
  let pass3 = reb
    .rebalance_prefix_checked(&src, &dst, &sw, "obj/")
    .await
    .unwrap();
  assert_eq!(pass3.migrated, 0);
  assert_eq!(pass3.cleaned_up, 0);
  assert_eq!(pass3.skipped, 0);
}

#[hio::test]
async fn o07_crash_after_switch_commit_cleans_up_without_double_count_or_new_ver_loss() {
  let src = HookSrc::new();
  let dst = MemObjStore::new();
  let sw_meta = MemObjStore::new();
  let sw = HookSwitch::new(sw_meta.clone());
  let key = ObjKey::parse("obj/post").unwrap();
  src
    .put(&key, b"payload-post", PutCond::if_absent())
    .await
    .unwrap();

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  src.fail_delete.set(true);
  assert!(matches!(
    reb.rebalance_prefix_checked(&src, &dst, &sw, "obj/").await,
    Err(HealErr::Obj(_))
  ));
  assert_eq!(src.get(&key).await.unwrap().data, b"payload-post");
  assert_eq!(dst.get(&key).await.unwrap().data, b"payload-post");

  // Re-run after restart: finds committed switch, cleans up v1 without incrementing migrated.
  src.fail_delete.set(false);
  let reopened_sw = StoreLocatorSwitch::new(sw_meta.clone());
  let pass2 = reb
    .rebalance_prefix_checked(&src, &dst, &reopened_sw, "obj/")
    .await
    .unwrap();
  assert_eq!(pass2.migrated, 0);
  assert_eq!(pass2.cleaned_up, 1);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  let remaining_switch = sw_meta
    .list_page(&ListPageReq::prefix("sys/mig/switch/", 16))
    .await
    .unwrap();
  assert!(remaining_switch.item_li.is_empty());

  // Repeated execution is a pure no-op.
  let pass3 = reb
    .rebalance_prefix_checked(&src, &dst, &reopened_sw, "obj/")
    .await
    .unwrap();
  assert_eq!(pass3.migrated, 0);
  assert_eq!(pass3.cleaned_up, 0);
  assert_eq!(pass3.skipped, 0);

  // Switch committed for v1 followed by src overwrite to v2 before recovery: v2 must survive!
  let src2 = HookSrc::new();
  let dst2 = MemObjStore::new();
  let sw2 = HookSwitch::new(MemObjStore::new());
  let k2 = ObjKey::parse("obj/post-race").unwrap();
  src2.put(&k2, b"ver-1", PutCond::if_absent()).await.unwrap();
  src2.fail_delete.set(true);
  assert!(matches!(
    reb
      .rebalance_prefix_checked(&src2, &dst2, &sw2, "obj/")
      .await,
    Err(HealErr::Obj(_))
  ));
  src2.fail_delete.set(false);
  src2.put(&k2, b"ver-2", PutCond::overwrite()).await.unwrap();

  let rec = reb
    .rebalance_prefix_checked(&src2, &dst2, &sw2, "obj/")
    .await
    .unwrap();
  assert_eq!(rec.conflicts, 1);
  assert_eq!(rec.migrated, 0);
  assert_eq!(src2.get(&k2).await.unwrap().data, b"ver-2");
  assert_eq!(dst2.get(&k2).await.unwrap().data, b"ver-1");
}

#[test]
fn switch_commit_icode_frame_roundtrips_and_rejects_corruption() {
  let commit = SwitchCommit {
    key: ObjKey::parse("mig/pack_01").unwrap(),
    src_version: 17,
    src_epoch: Epoch(9),
    dst_version: 42,
    size_byte: 4096,
    checksum: Checksum::crc32c(b"verify-switch-commit"),
  };
  let encoded = commit.encode().unwrap();
  assert_eq!(&encoded[..4], b"MSWT");
  assert_eq!(u16::from_le_bytes([encoded[4], encoded[5]]), 2);
  assert_eq!(SwitchCommit::decode(&encoded).unwrap(), commit);

  // Bitflip in header and payload trigger AnyFrame CRC32C mismatch.
  let mut bad_hdr = encoded.clone();
  bad_hdr[8] ^= 0x01;
  assert!(matches!(
    SwitchCommit::decode(&bad_hdr),
    Err(HealErr::Switch(_))
  ));
  let mut bad_payload = encoded.clone();
  let last_idx = bad_payload.len() - 1;
  bad_payload[last_idx] ^= 0x01;
  assert!(matches!(
    SwitchCommit::decode(&bad_payload),
    Err(HealErr::Switch(_))
  ));

  // Trailing bytes beyond AnyFrame payload_len and unknown incompat_flags are rejected.
  let mut trailing = encoded.clone();
  trailing.push(0x42);
  assert!(matches!(
    SwitchCommit::decode(&trailing),
    Err(HealErr::Switch(_))
  ));
  let mut bad_incompat = encoded.clone();
  bad_incompat[11] |= 0x80;
  let hdr_crc = crc32c_simd::crc32c(&bad_incompat[..20]);
  bad_incompat[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
  assert!(matches!(
    SwitchCommit::decode(&bad_incompat),
    Err(HealErr::Switch(_))
  ));

  // Truncated buffer rejected.
  assert!(matches!(
    SwitchCommit::decode(&encoded[..9]),
    Err(HealErr::Switch(_))
  ));

  // RebalanceCheckpoint (RCKP v2) roundtrip and negative checks.
  let mut seen = SeenGenerations::with_capacity(8);
  seen.insert(("obj/a".into(), 11));
  let ckpt = RebalanceCheckpoint {
    next_cursor: Some(ListCursor::new("obj/a")),
    seen_generations: seen,
    total: RebalanceStats {
      migrated: 1,
      skipped: 2,
      conflicts: 0,
      version_conflicts: 0,
      cleaned_up: 3,
      bytes_moved: 4096,
    },
    batch_cnt: 4,
    completed: false,
    stream_chunk_byte: 65536,
  };
  let ckpt_raw = ckpt.encode().unwrap();
  assert_eq!(&ckpt_raw[..4], b"RCKP");
  assert_eq!(u16::from_le_bytes([ckpt_raw[4], ckpt_raw[5]]), 2);
  let ckpt_dec = RebalanceCheckpoint::decode(&ckpt_raw).unwrap();
  assert_eq!(ckpt_dec.total, ckpt.total);
  assert_eq!(ckpt_dec.batch_cnt, 4);
  assert!(ckpt_dec.seen_generations.contains(&("obj/a".into(), 11)));
  let mut bad_ckpt = ckpt_raw.clone();
  bad_ckpt[24] ^= 0x55;
  assert!(matches!(
    RebalanceCheckpoint::decode(&bad_ckpt),
    Err(HealErr::Switch(_))
  ));
  let mut ckpt_trailing = ckpt_raw;
  ckpt_trailing.push(0x99);
  assert!(matches!(
    RebalanceCheckpoint::decode(&ckpt_trailing),
    Err(HealErr::Switch(_))
  ));
}
