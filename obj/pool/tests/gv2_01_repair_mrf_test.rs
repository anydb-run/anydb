//! Regression tests for GV2_01: non-blocking foreground repair signaling past
//! `DEFAULT_REPAIR_MRF_CAP`, cancellation-safe RAII `mrf_cnt` accounting, and restart drain.

use core::time::Duration;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_REPAIR_MRF_CAP, DEFAULT_REPAIR_QUEUE_CAP, DriveSpec, ErasureSetCfg, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Either, Runtime, select, spawn_local, time::sleep, yield_now};

type TestRes = Result<(), String>;
type FaultPoolSetup = (PoolCfg<FaultDrive>, Vec<FaultDrive>);

const REPAIR_PREFIX: &str = "sys/pool/repair/";

#[derive(Clone)]
struct FaultDrive {
  inner: MemObjStore,
  fail: Rc<Cell<bool>>,
}

impl FaultDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::Backend("disk offline".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.fail.get() {
      return Err(ObjErr::Backend("disk offline".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail.get() {
      return Err(ObjErr::Backend("disk offline".into()));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct ControlledMeta {
  inner: MemObjStore,
  suspend_repair_put: Rc<Cell<bool>>,
  fail_repair_put: Rc<Cell<bool>>,
  put_entered: Rc<Cell<usize>>,
}

impl ObjStore for ControlledMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with(REPAIR_PREFIX) {
      if self.fail_repair_put.get() {
        return Err(ObjErr::Protocol(
          "simulated durable repair write failure".into(),
        ));
      }
      if self.suspend_repair_put.get() {
        self
          .put_entered
          .set(self.put_entered.get().saturating_add(1));
        while self.suspend_repair_put.get() {
          yield_now().await;
        }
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_4_plus_2_pool(pool_id: u32, stripe_byte: u32) -> Result<FaultPoolSetup, String> {
  let profile = EcProfile::new(4, 2, stripe_byte).map_err(|e| e.to_string())?;
  let stores: Vec<FaultDrive> = (0..profile.total_cnt())
    .map(|_| FaultDrive::new())
    .collect();
  let drive_li = stores
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("p{pool_id}-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  Ok((cfg, stores))
}

async fn count_repair_markers(meta: &MemObjStore) -> Result<usize, String> {
  let mut cursor: Option<ListCursor> = None;
  let mut total = 0_usize;
  loop {
    let page = meta
      .list_page(&ListPageReq {
        prefix: REPAIR_PREFIX.into(),
        start_after: cursor,
        limit: 256,
      })
      .await
      .map_err(|e| e.to_string())?;
    total = total.saturating_add(page.item_li.len());
    if page.item_li.is_empty() || !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  Ok(total)
}

fn xorshift64(state: &mut u64) -> u64 {
  let mut x = *state;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *state = x;
  x
}

#[test]
fn gv2_01_foreground_exceeds_mrf_cap_with_random_cancellations_and_reopen_drain() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 64)?;
    let meta = ControlledMeta::default();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()])
      .await
      .map_err(|e| e.to_string())?;

    let total = DEFAULT_REPAIR_MRF_CAP + 100;
    let payload: Vec<u8> = (0..128_usize).map(|i| (i & 0xff) as u8).collect();
    let mut keys = Vec::with_capacity(total);
    for idx in 0..total {
      let key = ObjKey::parse(&format!("gv2_01/obj-{idx:05}")).map_err(|e| e.to_string())?;
      cluster
        .put_ec(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .map_err(|e| e.to_string())?;
      keys.push(key);
    }

    // Degrade drive 0 so every foreground get_ec triggers enqueue_repair_durable_or_mem.
    drives[0].fail.set(true);

    // Exercise 220 randomized future cancellations while meta.put is suspended.
    let mut prng = 0x9e37_79b9_7f4a_7c15_u64;
    let mut cancel_cnt = 0_usize;
    let mut step = 0_usize;
    while cancel_cnt < 220 {
      let key = &keys[step % total];
      let do_cancel = cancel_cnt < 200 || (xorshift64(&mut prng) & 1) == 1;
      if do_cancel {
        meta.suspend_repair_put.set(true);
        let before = meta.put_entered.get();
        let outcome = select(cluster.get_ec(key), async {
          while meta.put_entered.get() == before {
            yield_now().await;
          }
        })
        .await;
        meta.suspend_repair_put.set(false);
        assert!(matches!(outcome, Either::Right(())));
        cancel_cnt += 1;
      } else {
        let got = cluster.get_ec(key).await.map_err(|e| e.to_string())?;
        assert_eq!(got, payload);
      }
      step += 1;
    }
    let persisted_after_cancels = count_repair_markers(&meta.inner).await?;
    assert_eq!(cluster.repair_mrf_cnt(), persisted_after_cancels);

    // Drive all DEFAULT_REPAIR_MRF_CAP + 100 distinct corrupted-path keys through foreground reads.
    // Foreground reads must never block on wait_repair_mrf_slot even past MRF cap.
    for key in &keys {
      let res = select(cluster.get_ec(key), sleep(Duration::from_secs(2))).await;
      match res {
        Either::Left(Ok(got)) => assert_eq!(got, payload),
        Either::Left(Err(err)) => return Err(format!("foreground read failed: {err}")),
        Either::Right(()) => {
          return Err(format!("foreground read hung on key {}", key.as_str()));
        }
      }
    }

    let persisted_at_cap = count_repair_markers(&meta.inner).await?;
    assert_eq!(persisted_at_cap, DEFAULT_REPAIR_MRF_CAP);
    assert_eq!(cluster.repair_mrf_cnt(), DEFAULT_REPAIR_MRF_CAP);
    assert!(cluster.repair_mrf_dropped_cnt() >= 100);
    assert!(cluster.repair_dropped_cnt() >= 100);
    assert!(cluster.take_recovery_sweep());

    // Restart node and verify drain_persisted_repair_keys + ack_repair_keys empties MRF to zero.
    drives[0].fail.set(false);
    drop(cluster);
    let reopened = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(reopened.repair_mrf_cnt(), DEFAULT_REPAIR_MRF_CAP);
    assert!(reopened.has_persisted_repair_backlog());

    let mut drained_cnt = 0_usize;
    loop {
      let batch = reopened
        .drain_persisted_repair_keys(256)
        .await
        .map_err(|e| e.to_string())?;
      if batch.is_empty() {
        break;
      }
      let acked = reopened
        .ack_repair_keys(&batch)
        .await
        .map_err(|e| e.to_string())?;
      assert_eq!(acked, batch.len());
      drained_cnt += acked;
    }

    assert_eq!(drained_cnt, DEFAULT_REPAIR_MRF_CAP);
    assert_eq!(reopened.repair_mrf_cnt(), 0);
    assert_eq!(reopened.pending_repair_cnt(), 0);
    assert!(!reopened.has_persisted_repair_backlog());
    assert_eq!(count_repair_markers(&meta.inner).await?, 0);
    Ok(())
  }))
}

#[test]
fn gv2_01_cancelled_mrf_reservation_rolls_back_and_wakes_waiter() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let meta = ControlledMeta::default();
    let cluster: PoolCluster<MemObjStore, ControlledMeta> =
      PoolCluster::with_meta_store(meta.clone(), ClusterCfg::default());
    cluster.set_repair_mrf_cap(1);

    let k1 = ObjKey::parse("gv2_01/cancel-k1").map_err(|e| e.to_string())?;
    let k2 = ObjKey::parse("gv2_01/waiter-k2").map_err(|e| e.to_string())?;

    meta.suspend_repair_put.set(true);
    let waiter_done = Rc::new(Cell::new(false));
    let c2 = cluster.clone();
    let d2 = Rc::clone(&waiter_done);
    let k2_clone = k2.clone();
    let waiter = spawn_local(async move {
      let res = c2.enqueue_repair_key_durable(&k2_clone).await;
      d2.set(res.unwrap_or(false));
    });

    // k1 enters meta.put, holding the sole MRF slot (mrf_cnt == 1), forcing k2 to wait.
    let before = meta.put_entered.get();
    let k1_res = select(cluster.enqueue_repair_key_durable(&k1), async {
      while meta.put_entered.get() == before {
        yield_now().await;
      }
      // Give waiter a chance to observe mrf_cnt == 1 and park on slot_notify.
      yield_now().await;
      assert!(!waiter_done.get());
    })
    .await;
    assert!(matches!(k1_res, Either::Right(())));

    // Dropping k1 future while meta.put is suspended must revert mrf_cnt to 0 and wake waiter.
    assert_eq!(cluster.repair_mrf_cnt(), 0);
    assert_eq!(count_repair_markers(&meta.inner).await?, 0);

    meta.suspend_repair_put.set(false);
    waiter.await.map_err(|e| e.to_string())?;
    assert!(waiter_done.get());
    assert_eq!(cluster.repair_mrf_cnt(), 1);
    assert_eq!(count_repair_markers(&meta.inner).await?, 1);

    assert!(
      cluster
        .ack_repair_key(&k2)
        .await
        .map_err(|e| e.to_string())?
    );
    assert_eq!(cluster.repair_mrf_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn gv2_01_persist_failure_records_error_and_dropped_metrics_and_triggers_sweep() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 64)?;
    let meta = ControlledMeta::default();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;

    let count = DEFAULT_REPAIR_QUEUE_CAP + 8;
    let payload = b"gv2-01-err-metrics".to_vec();
    let mut keys = Vec::with_capacity(count);
    for idx in 0..count {
      let key = ObjKey::parse(&format!("gv2_01/err-{idx:04}")).map_err(|e| e.to_string())?;
      cluster
        .put_ec(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .map_err(|e| e.to_string())?;
      keys.push(key);
    }

    drives[0].fail.set(true);
    meta.fail_repair_put.set(true);
    for key in &keys {
      let got = cluster.get_ec(key).await.map_err(|e| e.to_string())?;
      assert_eq!(got, payload);
    }

    assert_eq!(cluster.repair_persist_err_cnt(), count as u64);
    assert_eq!(cluster.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);
    assert_eq!(cluster.repair_dropped_cnt(), 8);
    assert_eq!(cluster.repair_mrf_cnt(), 0);
    assert!(cluster.take_recovery_sweep());
    Ok(())
  }))
}
