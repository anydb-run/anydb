//! Regression tests for `R3L5_01`:
//! 1. Dual-node empty-pool concurrent cold start under `persist_topo_cas` contention.
//! 2. High-bit epoch-partitioned version isolation beyond `1_000_000` seq and 32-bit rollover.
//! 3. Concurrent multi-node `flush_storage_stats` CAS merge without overwrite loss or `max_ver` regression.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  PutMatch, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::{Runtime, spawn_local, time::sleep};
use ihash::{HashSet, HashSetExt};

#[derive(Clone, Default)]
struct ColdStartRaceMeta {
  inner: MemObjStore,
  head_not_found_gate: Rc<Cell<usize>>,
  waiters: Rc<RefCell<Vec<Waker>>>,
  stats_aux_puts: Rc<Cell<usize>>,
  saw_overwrite_on_aux: Rc<Cell<bool>>,
  yield_on_aux: Rc<Cell<bool>>,
}

impl ColdStartRaceMeta {
  fn new_head_barrier(wait_cnt: usize) -> Self {
    Self {
      inner: MemObjStore::new(),
      head_not_found_gate: Rc::new(Cell::new(wait_cnt)),
      waiters: Rc::new(RefCell::new(Vec::new())),
      stats_aux_puts: Rc::new(Cell::new(0)),
      saw_overwrite_on_aux: Rc::new(Cell::new(false)),
      yield_on_aux: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for ColdStartRaceMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == "sys/pool/stats/aux" {
      self.stats_aux_puts.set(self.stats_aux_puts.get() + 1);
      if matches!(cond.match_cond, PutMatch::Overwrite) {
        self.saw_overwrite_on_aux.set(true);
      }
      if self.yield_on_aux.get() {
        sleep(Duration::from_millis(1)).await;
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let res = self.inner.get(key).await;
    if key.as_str() == "sys/pool/topo/head" && res.is_err() && self.head_not_found_gate.get() > 0 {
      let rem = self.head_not_found_gate.get() - 1;
      self.head_not_found_gate.set(rem);
      if rem == 0 {
        for w in self.waiters.borrow_mut().drain(..) {
          w.wake();
        }
      } else {
        poll_fn(|cx| {
          if self.head_not_found_gate.get() == 0 {
            Poll::Ready(())
          } else {
            self.waiters.borrow_mut().push(cx.waker().clone());
            Poll::Pending
          }
        })
        .await;
      }
    } else if key.as_str() == "sys/pool/stats/aux" && self.yield_on_aux.get() {
      sleep(Duration::from_millis(1)).await;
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

fn make_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let specs = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://r3l5-01-d{idx}").into_boxed_str(),
      online: true,
      store: d.clone(),
    })
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: specs,
    }],
  )
}

#[test]
fn r3l5_01_dual_node_empty_pool_cold_start_race_no_version_collision_after_delete() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // Force both nodes to observe empty topo simultaneously and race on `persist_topo_cas`.
    let meta = ColdStartRaceMeta::new_head_barrier(2);
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool = make_pool(&drives);

    let m_a = meta.clone();
    let p_a = pool.clone();
    let t_a =
      spawn_local(async move { PoolCluster::open(m_a, ClusterCfg::default(), vec![p_a]).await });

    let m_b = meta.clone();
    let p_b = pool.clone();
    let t_b =
      spawn_local(async move { PoolCluster::open(m_b, ClusterCfg::default(), vec![p_b]).await });

    let node_a = t_a.await.unwrap().unwrap();
    let node_b = t_b.await.unwrap().unwrap();

    // Both nodes must obtain strictly distinct high-bit node_epochs via VER_EPOCH_KEY CAS.
    assert_ne!(
      node_a.ver_epoch(),
      node_b.ver_epoch(),
      "concurrent cold-start nodes must lease distinct high-bit node_epoch values"
    );
    let epoch_obj = meta
      .get(&ObjKey::parse("sys/pool/ver/epoch").unwrap())
      .await
      .unwrap();
    assert_eq!(epoch_obj.data.len(), 8);

    // Node A writes K, deletes K (removing sys/pool/obj/K tombstone while leaving old shards on drives),
    // then Node B immediately writes K without any AlreadyExists / WriteQuorumFailed collision.
    let key = ObjKey::parse("r3l5_01/recreate-race").unwrap();
    let payload_a = vec![0xA1_u8; 8192];
    let payload_b = vec![0xB2_u8; 8192];

    let meta_a = node_a
      .put_ec(
        &key,
        &payload_a,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(node_a.delete_ec(&key).await.unwrap());

    let meta_b = node_b
      .put_ec(
        &key,
        &payload_b,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert_ne!(meta_a.version, meta_b.version);
    assert_ne!(meta_a.version >> 32, meta_b.version >> 32);
    assert_eq!(node_a.get_ec(&key).await.unwrap(), payload_b);
    assert_eq!(node_b.get_ec(&key).await.unwrap(), payload_b);
  });
}

#[test]
fn r3l5_01_high_bit_epoch_isolation_beyond_1m_seq_and_rollover() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool = make_pool(&drives);

    let node_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()])
      .await
      .unwrap();
    let node_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()])
      .await
      .unwrap();
    assert_ne!(node_a.ver_epoch(), node_b.ver_epoch());

    // Advance Node A's local sequence past the old 1_000_000 stride boundary.
    node_a.advance_ver_seq(1_000_050);
    let key = ObjKey::parse("r3l5_01/stride-crossing").unwrap();
    let mut seen_versions = HashSet::new();

    for round in 0..8_u8 {
      let data_a = vec![0x10_u8.wrapping_add(round); 8192];
      let ma = node_a
        .put_ec(
          &key,
          &data_a,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
      assert!(
        seen_versions.insert(ma.version),
        "duplicate version {} on node A round {round}",
        ma.version
      );
      if round == 0 {
        assert_eq!(ma.version >> 32, node_a.ver_epoch());
        assert!((ma.version & 0xFFFF_FFFF) >= 1_000_050);
      }
      assert_eq!(node_b.get_ec(&key).await.unwrap(), data_a);
      assert!(node_a.delete_ec(&key).await.unwrap());

      let data_b = vec![0x80_u8.wrapping_add(round); 8192];
      let mb = node_b
        .put_ec(
          &key,
          &data_b,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
      assert!(
        seen_versions.insert(mb.version),
        "duplicate version {} on node B round {round}",
        mb.version
      );
      assert_eq!(mb.version >> 32, node_b.ver_epoch());
      assert_eq!(node_a.get_ec(&key).await.unwrap(), data_b);
      assert!(node_b.delete_ec(&key).await.unwrap());
    }

    // Exercise low-32-bit sequence overflow: Node A must CAS-claim a new epoch automatically.
    let epoch_before_rollover = node_a.ver_epoch();
    node_a.advance_ver_seq(u64::from(u32::MAX));
    let m_edge = node_a
      .put_ec(
        &key,
        &vec![0xE1_u8; 8192],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert_eq!(m_edge.version >> 32, epoch_before_rollover);
    assert_eq!(m_edge.version & 0xFFFF_FFFF, u64::from(u32::MAX));
    assert!(seen_versions.insert(m_edge.version));

    assert!(node_a.delete_ec(&key).await.unwrap());
    assert!(
      node_a.ver_epoch() > node_b.ver_epoch(),
      "low-bit seq overflow must CAS-advance to a fresh exclusive epoch"
    );

    let m_after = node_a
      .put_ec(
        &key,
        &vec![0xE2_u8; 8192],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(seen_versions.insert(m_after.version));
    assert_eq!(m_after.version >> 32, node_a.ver_epoch());
    assert!(node_a.delete_ec(&key).await.unwrap());

    let m_b_final = node_b
      .put_ec(
        &key,
        &vec![0xE3_u8; 8192],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(seen_versions.insert(m_b_final.version));
    assert_eq!(node_b.get_ec(&key).await.unwrap(), vec![0xE3_u8; 8192]);
  });
}

#[test]
fn r3l5_01_concurrent_multi_node_flush_storage_stats_no_overwrite_loss_or_max_ver_regression() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let meta = ColdStartRaceMeta::default();
    meta.yield_on_aux.set(true);
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool = make_pool(&drives);

    let node_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()])
      .await
      .unwrap();
    let node_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()])
      .await
      .unwrap();

    let a_task = {
      let a = node_a.clone();
      spawn_local(async move {
        let mut max_v = 0_u64;
        for idx in 0..100_usize {
          let key = ObjKey::parse(&format!("r3l5_01/stats-a-{idx:03}")).unwrap();
          let m = a
            .put_ec(
              &key,
              &vec![0x41_u8; 4096],
              PutCond::if_absent().with_codec(CodecKind::Raw),
            )
            .await
            .unwrap();
          max_v = max_v.max(m.version);
        }
        a.flush_storage_stats().await.unwrap();
        max_v
      })
    };

    let b_task = {
      let b = node_b.clone();
      spawn_local(async move {
        let mut max_v = 0_u64;
        for idx in 0..80_usize {
          let key = ObjKey::parse(&format!("r3l5_01/stats-b-{idx:03}")).unwrap();
          let m = b
            .put_ec(
              &key,
              &vec![0x42_u8; 2048],
              PutCond::if_absent().with_codec(CodecKind::Raw),
            )
            .await
            .unwrap();
          max_v = max_v.max(m.version);
        }
        b.flush_storage_stats().await.unwrap();
        max_v
      })
    };

    let max_a = a_task.await.unwrap();
    let max_b = b_task.await.unwrap();
    let global_max_ver = max_a.max(max_b);
    assert!(
      !meta.saw_overwrite_on_aux.get(),
      "PutCond::overwrite must never be used on stats/aux"
    );
    assert!(meta.stats_aux_puts.get() >= 2);

    // Lower-epoch Node A writing another object and flushing must never regress max_ver_watermark.
    let key_extra = ObjKey::parse("r3l5_01/stats-a-extra").unwrap();
    let m_extra = node_a
      .put_ec(
        &key_extra,
        &vec![0x43_u8; 4096],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(m_extra.version < max_b);
    node_a.flush_storage_stats().await.unwrap();
    assert!(!meta.saw_overwrite_on_aux.get());

    // Open Node C in O(1) to verify merged shared checkpoint contains all 181 objects.
    meta.yield_on_aux.set(false);
    let node_c = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool])
      .await
      .unwrap();
    let expected_logical = 101 * 4096 + 80 * 2048;
    // 4+2 EC on 4096B -> 6 * 1024 = 6144B; on 2048B -> 6 * 512 = 3072B.
    let expected_phys = 101 * 6144 + 80 * 3072;

    let ckpt_stats = node_c.storage_stats();
    assert_eq!(ckpt_stats.live_obj_cnt, 181);
    assert_eq!(ckpt_stats.logical_bytes, expected_logical);
    assert_eq!(ckpt_stats.stored_bytes, expected_logical);
    assert_eq!(ckpt_stats.physical_shard_bytes, expected_phys);

    // Verify offline reconciliation agrees 100% and Node C's epoch jumped strictly past global_max_ver.
    let reconciled = node_c
      .reconcile_storage_stats_paged(64, Duration::ZERO)
      .await
      .unwrap();
    assert_eq!(reconciled, ckpt_stats);
    assert!(node_c.ver_epoch() > (global_max_ver >> 32));

    let k_after = ObjKey::parse("r3l5_01/stats-c-after").unwrap();
    let m_c = node_c
      .put_ec(
        &k_after,
        &vec![0x44_u8; 4096],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(m_c.version > global_max_ver);
  });
}
