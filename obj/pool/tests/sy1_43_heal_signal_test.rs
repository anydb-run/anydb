//! SY1_43 unit tests verifying bounded deduplicated repair signaling, degraded/partial-write
//! detection, drive recovery sweep triggers, and EC heal-plan inspection in `obj/pool`.

use core::time::Duration;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_REPAIR_QUEUE_CAP, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::time::sleep;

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
  let rt = hio::Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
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
    assert_eq!(cluster.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);

    let drained = cluster.drain_repair_keys(DEFAULT_REPAIR_QUEUE_CAP + 8);
    assert_eq!(drained.len(), DEFAULT_REPAIR_QUEUE_CAP);
    assert_eq!(cluster.pending_repair_cnt(), 0);
    assert!(cluster.enqueue_repair_key(&overflow));
    Ok(())
  })
}

#[test]
fn sy1_43_degraded_read_and_range_read_signal_repair_plan() -> TestRes {
  let rt = hio::Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256)?;
    let cluster = PoolCluster::with_meta_store(
      MemObjStore::new(),
      ClusterCfg {
        checksum_alg: ChecksumAlg::Crc32c,
        ..ClusterCfg::default()
      },
    );
    let ticket = cluster.preflight_expand(cfg).map_err(|e| e.to_string())?;
    cluster.commit_expand(ticket).map_err(|e| e.to_string())?;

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
    drives[0].delete(&k0).await.map_err(|e| e.to_string())?;
    let got = cluster.get_ec(&key).await.map_err(|e| e.to_string())?;
    assert_eq!(got, payload);
    assert_eq!(cluster.drain_repair_keys(8), vec![key.clone()]);

    // Delete drive 1 shard as well; degraded range_read_ec signals key cleanly.
    let k1 = sole_shard_key(&drives[1]).await?;
    drives[1].delete(&k1).await.map_err(|e| e.to_string())?;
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
  })
}

#[test]
fn sy1_43_partial_write_and_drive_recovery_wake_repair_loop() -> TestRes {
  let rt = hio::Runtime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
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
    cluster.commit_expand(ticket).map_err(|e| e.to_string())?;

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
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::Healthy);
    assert!(cluster.take_recovery_sweep());
    Ok(())
  })
}
