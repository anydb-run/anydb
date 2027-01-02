//! SY1_43 unit tests verifying bounded deduplicated repair signaling, degraded/partial-write
//! detection, drive recovery sweep triggers, and EC heal-plan inspection in `obj/pool`.

use core::time::Duration;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_REPAIR_MRF_CAP, DEFAULT_REPAIR_QUEUE_CAP, DriveHealth, DriveSpec,
  ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, time::sleep};

type TestRes = Result<(), String>;
type FaultPoolSetup = (PoolCfg<FaultDrive>, Vec<FaultDrive>);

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

async fn sole_shard_key(drive: &FaultDrive) -> Result<ObjKey, String> {
  let page = drive
    .list_page(&ListPageReq::prefix("", 16))
    .await
    .map_err(|e| e.to_string())?;
  if page.item_li.len() != 1 {
    return Err(format!("expected 1 shard, got {}", page.item_li.len()));
  }
  Ok(page.item_li[0].key.clone())
}

#[test]
fn sy1_43_repair_queue_deduplicates_and_bounds_capacity() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let cluster: PoolCluster<MemObjStore, MemObjStore> =
      PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
    let dup_key = ObjKey::parse("sy1_43/dup").map_err(|e| e.to_string())?;
    assert!(cluster.enqueue_repair_key(&dup_key));
    assert!(!cluster.enqueue_repair_key(&dup_key));
    assert_eq!(cluster.pending_repair_cnt(), 1);

    for idx in 1..DEFAULT_REPAIR_QUEUE_CAP {
      let key = ObjKey::parse(&format!("sy1_43/k-{idx}")).map_err(|e| e.to_string())?;
      assert!(cluster.enqueue_repair_key(&key));
    }
    let overflow = ObjKey::parse("sy1_43/overflow").map_err(|e| e.to_string())?;
    assert!(!cluster.enqueue_repair_key(&overflow));
    assert_eq!(cluster.repair_dropped_cnt(), 1);
    assert_eq!(cluster.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);

    let drained = cluster.drain_repair_keys(DEFAULT_REPAIR_QUEUE_CAP + 8);
    assert_eq!(drained.len(), DEFAULT_REPAIR_QUEUE_CAP);
    assert_eq!(cluster.pending_repair_cnt(), 0);
    assert!(cluster.enqueue_repair_key(&overflow));
    Ok(())
  }))
}

#[test]
fn sy1_43_degraded_read_and_range_read_signal_repair_plan() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256)?;
    let cluster = PoolCluster::with_meta_store(
      MemObjStore::new(),
      ClusterCfg {
        checksum_alg: ChecksumAlg::Crc32c,
        ..ClusterCfg::default()
      },
    );
    let ticket = cluster.preflight_expand(cfg).map_err(|e| e.to_string())?;
    cluster
      .commit_expand_persisted(ticket)
      .await
      .map_err(|e| e.to_string())?;

    let key = ObjKey::parse("sy1_43/degraded-obj").map_err(|e| e.to_string())?;
    let payload: Vec<u8> = (0..1024_usize)
      .map(|idx| ((idx * 31 + 5) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(cluster.pending_repair_cnt(), 0);

    // Corrupt drive 0 shard; get_ec recovers payload and signals key for repair.
    let k0 = sole_shard_key(&drives[0]).await?;
    drives[0]
      .delete(&k0, DeleteCond::any())
      .await
      .map_err(|e| e.to_string())?;
    let got = cluster.get_ec(&key).await.map_err(|e| e.to_string())?;
    assert_eq!(got, payload);
    assert_eq!(cluster.drain_repair_keys(8), vec![key.clone()]);

    // Delete drive 1 shard as well; degraded range_read_ec signals key cleanly.
    let k1 = sole_shard_key(&drives[1]).await?;
    drives[1]
      .delete(&k1, DeleteCond::any())
      .await
      .map_err(|e| e.to_string())?;
    let slice = cluster
      .range_read_ec(&key, RangeSpec { off: 64, len: 256 })
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(slice, payload[64..320]);
    assert_eq!(cluster.drain_repair_keys(8), vec![key.clone()]);

    let plan = cluster
      .inspect_ec_heal_plan(&key)
      .await
      .map_err(|e| e.to_string())?
      .ok_or("missing heal plan")?;
    assert!(plan.all_online);
    assert!(plan.all_healthy);
    assert_eq!(plan.drive_li.len(), 6);
    assert_eq!(plan.chunks.len(), 1);
    assert_eq!(plan.chunks[0].stored_len, 1024);
    assert_eq!(plan.chunks[0].shard_key_li.len(), 6);

    // Inline small object has no EC shards to heal.
    let inline_key = ObjKey::parse("sy1_43/inline").map_err(|e| e.to_string())?;
    cluster
      .put_inline(&inline_key, b"tiny-inline", PutCond::if_absent())
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      cluster
        .inspect_ec_heal_plan(&inline_key)
        .await
        .map_err(|e| e.to_string())?
        .is_none()
    );
    Ok(())
  }))
}

#[test]
fn sy1_43_partial_write_and_drive_recovery_wake_repair_loop() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256)?;
    let cluster = PoolCluster::with_meta_store(
      MemObjStore::new(),
      ClusterCfg {
        checksum_alg: ChecksumAlg::Crc32c,
        health: HealthCfg {
          slow_threshold: Duration::from_secs(10),
          degraded_threshold: 1,
          trip_threshold: 2,
          cooldown: Duration::from_millis(20),
        },
        ..ClusterCfg::default()
      },
    );
    let ticket = cluster.preflight_expand(cfg).map_err(|e| e.to_string())?;
    cluster
      .commit_expand_persisted(ticket)
      .await
      .map_err(|e| e.to_string())?;

    // Drive 0 offline -> write quorum succeeds partially and signals key after commit.
    assert!(cluster.set_drive_online("p1-d0", false));
    let key = ObjKey::parse("sy1_43/partial-write").map_err(|e| e.to_string())?;
    let data = vec![0x5Au8; 1024];
    cluster
      .put_ec(&key, &data, PutCond::if_absent().with_codec(CodecKind::Raw))
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(cluster.drain_repair_keys(8), vec![key.clone()]);
    assert!(!cluster.take_recovery_sweep());

    let offline_plan = cluster
      .inspect_ec_heal_plan(&key)
      .await
      .map_err(|e| e.to_string())?
      .ok_or("missing plan")?;
    assert!(!offline_plan.all_online);

    // Turning drive 0 back online wakes wait_repair_or_sweep and flips recovery_sweep.
    let woke = Rc::new(Cell::new(false));
    let c_clone = cluster.clone();
    let w_clone = Rc::clone(&woke);
    let waiter = hio::spawn_local(async move {
      c_clone.wait_repair_or_sweep().await;
      w_clone.set(true);
    });
    hio::yield_now().await;
    assert!(!woke.get());
    assert!(cluster.set_drive_online("p1-d0", true));
    waiter.await.map_err(|e| e.to_string())?;
    assert!(woke.get());
    assert!(cluster.take_recovery_sweep());
    assert!(!cluster.take_recovery_sweep());

    // Stream partial write signals repair after multi-chunk commit.
    assert!(cluster.set_drive_online("p1-d1", false));
    let skey = ObjKey::parse("sy1_43/stream-partial").map_err(|e| e.to_string())?;
    let mut init = StreamPutInit::new(
      skey.clone(),
      PutCond::if_absent().with_codec(CodecKind::Raw),
    );
    init.chunk_byte = 64 * 1024;
    init.checksum_alg = ChecksumAlg::Crc32c;
    let sent = Rc::new(Cell::new(0_usize));
    cluster
      .put_stream(init, || {
        let s = Rc::clone(&sent);
        async move {
          let cur = s.get();
          if cur >= 2 {
            return Ok(None);
          }
          s.set(cur + 1);
          Ok(Some(vec![0xA5u8; 32 * 1024]))
        }
      })
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(cluster.drain_repair_keys(8), vec![skey]);
    assert!(cluster.set_drive_online("p1-d1", true));
    assert!(cluster.take_recovery_sweep());

    // Trip CircuitOpen on p1-d2 via two backend errors, wait cooldown, then recover Healthy.
    drives[2].fail.set(true);
    for idx in 0..2 {
      let cb_key = ObjKey::parse(&format!("sy1_43/cb-trip-{idx}")).map_err(|e| e.to_string())?;
      cluster
        .put_ec(
          &cb_key,
          &data,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    assert_eq!(cluster.drain_repair_keys(8).len(), 2);
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::CircuitOpen);

    sleep(Duration::from_millis(30)).await;
    drives[2].fail.set(false);
    let probe_key = ObjKey::parse("sy1_43/cb-recover").map_err(|e| e.to_string())?;
    cluster
      .put_ec(
        &probe_key,
        &data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::Returning);
    for idx in 1..3_u32 {
      let next_key =
        ObjKey::parse(&format!("sy1_43/cb-recover-{idx}")).map_err(|e| e.to_string())?;
      cluster
        .put_ec(
          &next_key,
          &data,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::Healthy);
    assert!(cluster.take_recovery_sweep());
    Ok(())
  }))
}

#[test]
fn gv1_16_durable_repair_queue_persists_across_reopen_and_silent_corrupt_read() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256)?;
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()])
      .await
      .map_err(|e| e.to_string())?;
    let key = ObjKey::parse("gv1_16/silent-corrupt.bin").map_err(|e| e.to_string())?;
    let payload: Vec<u8> = (0..1024_usize)
      .map(|i: usize| (i.wrapping_mul(29) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|e| e.to_string())?;

    // Corrupt shard 0 payload in place (preserving length) to trigger subset probe recovery.
    let sk0 = sole_shard_key(&drives[0]).await?;
    let orig = drives[0].inner.get(&sk0).await.map_err(|e| e.to_string())?;
    let mut bad = orig.data;
    bad[0] ^= 0xff;
    drives[0]
      .inner
      .put(&sk0, &bad, PutCond::overwrite())
      .await
      .map_err(|e| e.to_string())?;

    assert_eq!(
      cluster.get_ec(&key).await.map_err(|e| e.to_string())?,
      payload
    );
    assert!(cluster.pending_repair_cnt() >= 1);
    assert_eq!(
      cluster
        .persist_repair_queue()
        .await
        .map_err(|e| e.to_string())?,
      1
    );

    let extra_key = ObjKey::parse("gv1_16/durable-extra").map_err(|e| e.to_string())?;
    assert!(
      cluster
        .enqueue_repair_key_durable(&extra_key)
        .await
        .map_err(|e| e.to_string())?
    );
    drop(cluster);

    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(reopened.pending_repair_cnt(), 2);
    let mut drained = reopened.drain_repair_keys(8);
    drained.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(drained, vec![extra_key.clone(), key.clone()]);
    assert!(
      reopened
        .ack_repair_key(&key)
        .await
        .map_err(|e| e.to_string())?
    );
    assert!(
      reopened
        .ack_repair_key(&extra_key)
        .await
        .map_err(|e| e.to_string())?
    );
    Ok(())
  }))
}

#[test]
fn gv1_16_overflow_beyond_1024_persisted_survives_reopen_and_drains_all() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, _drives) = make_4_plus_2_pool(1, 256)?;
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()])
      .await
      .map_err(|e| e.to_string())?;

    let total = DEFAULT_REPAIR_QUEUE_CAP + 76;
    for idx in 0..total {
      let key = ObjKey::parse(&format!("gv1_16/overflow-{idx:04}")).map_err(|e| e.to_string())?;
      let queued = cluster
        .enqueue_repair_key_durable(&key)
        .await
        .map_err(|e| e.to_string())?;
      assert_eq!(queued, idx < DEFAULT_REPAIR_QUEUE_CAP);
    }
    assert_eq!(cluster.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);
    assert!(cluster.has_persisted_repair_backlog());
    drop(cluster);

    let reopened = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(reopened.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);
    assert!(reopened.has_persisted_repair_backlog());

    let mut seen = Vec::new();
    loop {
      let batch = reopened
        .drain_persisted_repair_keys(128)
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
      seen.extend(batch.into_iter().map(|k| k.as_str().to_owned()));
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), total);
    assert_eq!(reopened.pending_repair_cnt(), 0);
    assert!(!reopened.has_persisted_repair_backlog());
    assert!(
      meta
        .list_page(&ListPageReq::prefix("sys/pool/repair/", 16))
        .await
        .map_err(|e| e.to_string())?
        .item_li
        .is_empty()
    );
    Ok(())
  }))
}

#[test]
fn gv1_16_silent_corruption_probe_flags_only_corrupt_drives_and_keeps_serving() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256)?;
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    let key = ObjKey::parse("gv1_16/two-silent-corrupt").map_err(|e| e.to_string())?;
    let payload: Vec<u8> = (0..1024_usize)
      .map(|idx| (idx.wrapping_mul(37) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|e| e.to_string())?;

    // Corrupt shards on one data drive and one parity drive while keeping their lengths.
    for drive_idx in [0_usize, 4_usize] {
      let skey = sole_shard_key(&drives[drive_idx]).await?;
      let orig = drives[drive_idx]
        .inner
        .get(&skey)
        .await
        .map_err(|e| e.to_string())?;
      let mut bad = orig.data;
      bad[0] ^= 0xff;
      drives[drive_idx]
        .inner
        .put(&skey, &bad, PutCond::overwrite())
        .await
        .map_err(|e| e.to_string())?;
    }

    assert_eq!(
      cluster.get_ec(&key).await.map_err(|e| e.to_string())?,
      payload
    );
    assert_eq!(cluster.drive_health("p1-d0"), DriveHealth::Suspect);
    assert_eq!(cluster.drive_health("p1-d4"), DriveHealth::Suspect);
    assert_eq!(cluster.drive_health("p1-d1"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p1-d3"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p1-d5"), DriveHealth::Healthy);
    assert_eq!(cluster.pending_repair_cnt(), 1);

    // Probing restored every slot, so a second degraded read still reconstructs cleanly.
    assert_eq!(
      cluster.get_ec(&key).await.map_err(|e| e.to_string())?,
      payload
    );
    assert_eq!(cluster.pending_repair_cnt(), 1);
    Ok(())
  }))
}

#[test]
fn gv1_16_bounded_mrf_applies_backpressure_and_syncs_count_across_reopen() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    const { assert!(DEFAULT_REPAIR_MRF_CAP > DEFAULT_REPAIR_QUEUE_CAP) };
    let (cfg, _drives) = make_4_plus_2_pool(1, 256)?;
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()])
      .await
      .map_err(|e| e.to_string())?;
    cluster.set_repair_mrf_cap(2);
    assert_eq!(cluster.repair_mrf_cap(), 2);

    let first = ObjKey::parse("gv1_16/mrf-0").map_err(|e| e.to_string())?;
    let second = ObjKey::parse("gv1_16/mrf-1").map_err(|e| e.to_string())?;
    let third = ObjKey::parse("gv1_16/mrf-2").map_err(|e| e.to_string())?;
    assert!(
      cluster
        .enqueue_repair_key_durable(&first)
        .await
        .map_err(|e| e.to_string())?
    );
    assert!(
      cluster
        .enqueue_repair_key_durable(&second)
        .await
        .map_err(|e| e.to_string())?
    );
    assert_eq!(cluster.repair_mrf_cnt(), 2);

    // The third marker blocks until an ack frees persistent MRF capacity.
    let done = Rc::new(Cell::new(false));
    let c_clone = cluster.clone();
    let d_clone = Rc::clone(&done);
    let third_clone = third.clone();
    let waiter = hio::spawn_local(async move {
      let queued = c_clone.enqueue_repair_key_durable(&third_clone).await;
      d_clone.set(queued.unwrap_or(false));
    });
    hio::yield_now().await;
    assert!(!done.get());
    assert!(
      cluster
        .ack_repair_key(&first)
        .await
        .map_err(|e| e.to_string())?
    );
    waiter.await.map_err(|e| e.to_string())?;
    assert!(done.get());
    assert_eq!(cluster.repair_mrf_cnt(), 2);

    // Reopening recovers the persisted MRF count without losing markers.
    drop(cluster);
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(reopened.repair_mrf_cnt(), 2);
    assert_eq!(
      reopened
        .ack_repair_keys(&[second, third])
        .await
        .map_err(|e| e.to_string())?,
      2
    );
    assert_eq!(reopened.repair_mrf_cnt(), 0);
    Ok(())
  }))
}

#[derive(Clone)]
struct FlakyMeta {
  inner: MemObjStore,
  fail_put: Rc<Cell<u32>>,
}

impl FlakyMeta {
  fn new(fail_put: u32) -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_put: Rc::new(Cell::new(fail_put)),
    }
  }
}

impl ObjStore for FlakyMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let left = self.fail_put.get();
    if left > 0 {
      self.fail_put.set(left - 1);
      return Err(ObjErr::Backend("transient meta failure".into()));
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

#[test]
fn gv1_16_durable_mrf_retries_transient_put_failures_with_backoff() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let meta = FlakyMeta::new(2);
    let cluster: PoolCluster<MemObjStore, FlakyMeta> =
      PoolCluster::with_meta_store(meta.clone(), ClusterCfg::default());
    let key = ObjKey::parse("gv1_16/retry-backoff").map_err(|e| e.to_string())?;
    assert!(
      cluster
        .enqueue_repair_key_durable(&key)
        .await
        .map_err(|e| e.to_string())?
    );
    assert_eq!(meta.fail_put.get(), 0);
    assert_eq!(cluster.repair_mrf_cnt(), 1);
    assert_eq!(cluster.drain_repair_keys(8), vec![key.clone()]);
    assert!(
      cluster
        .ack_repair_key(&key)
        .await
        .map_err(|e| e.to_string())?
    );
    assert_eq!(cluster.repair_mrf_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn healthy_ec_read_does_not_enqueue_repair() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, _drives) = make_4_plus_2_pool(1, 1024)?;
    let pool = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    let key = ObjKey::parse("sy1_43/healthy-read").map_err(|e| e.to_string())?;
    let payload: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();
    pool
      .put_ec(&key, &payload, PutCond::default())
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(pool.pending_repair_cnt(), 0);
    assert_eq!(pool.repair_mrf_cnt(), 0);

    let got = pool.get_ec(&key).await.map_err(|e| e.to_string())?;
    assert_eq!(got, payload);
    assert_eq!(pool.pending_repair_cnt(), 0);
    assert_eq!(pool.repair_mrf_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn circuit_open_drive_becomes_healable_after_cooldown() -> TestRes {
  let rt = Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_4_plus_2_pool(1, 1024)?;
    let cluster_cfg = ClusterCfg {
      health: HealthCfg {
        slow_threshold: Duration::from_millis(200),
        degraded_threshold: 1,
        trip_threshold: 2,
        cooldown: Duration::from_millis(60),
      },
      ..ClusterCfg::default()
    };
    let pool = PoolCluster::open(meta, cluster_cfg, vec![cfg])
      .await
      .map_err(|e| e.to_string())?;
    let key = ObjKey::parse("sy1_43/circuit-heal-cooldown").map_err(|e| e.to_string())?;
    let payload: Vec<u8> = (0..16 * 1024).map(|i| (i % 199) as u8).collect();
    pool
      .put_ec(&key, &payload, PutCond::default())
      .await
      .map_err(|e| e.to_string())?;

    // Trip drive 0 circuit breaker via two failed reads.
    drives[0].fail.set(true);
    for _ in 0..2 {
      let got = pool.get_ec(&key).await.map_err(|e| e.to_string())?;
      assert_eq!(got, payload);
    }
    assert_eq!(pool.drive_health("p1-d0"), DriveHealth::CircuitOpen);

    let plan_open = pool
      .inspect_ec_heal_plan(&key)
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| "missing heal plan".to_owned())?;
    assert!(!plan_open.drive_healthy_li[0]);

    sleep(Duration::from_millis(90)).await;
    let plan_after = pool
      .inspect_ec_heal_plan(&key)
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| "missing heal plan after cooldown".to_owned())?;
    assert!(plan_after.drive_healthy_li[0]);
    Ok(())
  }))
}
