//! SR1_01 tests: multi-node hot topology sync, locator persistence, and multi-pool restart.

use core::error::Error as StdError;
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveLocator, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolState,
  TopoPoolDesc, TopoPoolResolver,
};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::Encode;
use ihash::{HashMap, HashMapExt};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn make_drives(
  prefix: &str,
  count: usize,
  uuid_seed: u8,
) -> Vec<(DriveSpec<MemObjStore>, DriveLocator)> {
  (0..count)
    .map(|idx| {
      let ep: Box<str> = format!("{prefix}-d{idx}").into();
      let mut vol_uuid = [0_u8; 16];
      vol_uuid[0] = uuid_seed;
      vol_uuid[15] = idx as u8 + 1;
      let spec = DriveSpec::new(ep.clone(), MemObjStore::new());
      let loc = DriveLocator {
        vol_uuid,
        node_id: Box::from(format!("node-{}", (idx % 3) + 1)),
        local_path: Box::from(format!("/data/{prefix}/d{idx}")),
        remote_addr: Box::from(format!(
          "127.0.0.1:{}",
          19000 + u16::from(uuid_seed) * 10 + idx as u16
        )),
      };
      (spec, loc)
    })
    .collect()
}

fn build_pool_and_locators(
  pool_id: u32,
  prefix: &str,
  profile: EcProfile,
  weight: u32,
  uuid_seed: u8,
) -> (PoolCfg<MemObjStore>, Vec<(Box<str>, DriveLocator)>) {
  let pairs = make_drives(prefix, profile.total_cnt(), uuid_seed);
  let mut drive_li = Vec::with_capacity(pairs.len());
  let mut locators = Vec::with_capacity(pairs.len());
  for (spec, loc) in pairs {
    locators.push((spec.endpoint.clone(), loc));
    drive_li.push(spec);
  }
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    profile,
    weight,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  (cfg, locators)
}

fn resolver_from_registry(
  registry: Rc<HashMap<Box<str>, MemObjStore>>,
) -> TopoPoolResolver<MemObjStore> {
  Rc::new(move |desc: TopoPoolDesc| {
    let reg = Rc::clone(&registry);
    Box::pin(async move {
      let mut set_li = Vec::with_capacity(desc.sets.len());
      for set in &desc.sets {
        let mut drive_li = Vec::with_capacity(set.drives.len());
        for drv in &set.drives {
          let store = reg.get(drv.endpoint.as_ref()).cloned().ok_or_else(|| {
            PoolErr::Obj(ObjErr::InvalidArg(
              format!("missing drive backend for {}", drv.endpoint).into(),
            ))
          })?;
          drive_li.push(DriveSpec {
            endpoint: drv.endpoint.clone(),
            online: drv.online,
            store,
          });
        }
        set_li.push(ErasureSetCfg {
          set_id: set.set_id,
          drive_li,
        });
      }
      Ok(PoolCfg::new(desc.pool_id, desc.profile, desc.weight, set_li).with_tier(desc.tier))
    })
  })
}

fn register_pool_drives(registry: &mut HashMap<Box<str>, MemObjStore>, cfg: &PoolCfg<MemObjStore>) {
  for set in &cfg.set_li {
    for drv in &set.drive_li {
      registry.insert(drv.endpoint.clone(), drv.store.clone());
    }
  }
}

#[hio::test]
async fn sr1_01_three_node_hot_expand_weight_and_drive_online_sync() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(2, 1, 256)?;
  let (pool1, loc1) = build_pool_and_locators(1, "p1", profile, 100, 1);
  let (pool2, loc2) = build_pool_and_locators(2, "p2", profile, 100, 2);

  let mut reg = HashMap::new();
  register_pool_drives(&mut reg, &pool1);
  register_pool_drives(&mut reg, &pool2);
  let resolver = resolver_from_registry(Rc::new(reg));

  let node1 = PoolCluster::open_with_locators(
    meta.clone(),
    ClusterCfg::default(),
    vec![pool1.clone()],
    &loc1,
  )
  .await?;
  let node2 = PoolCluster::open_with_locators(
    meta.clone(),
    ClusterCfg::default(),
    vec![pool1.clone()],
    &loc1,
  )
  .await?;
  let node3 = PoolCluster::open_with_locators(
    meta.clone(),
    ClusterCfg::default(),
    vec![pool1.clone()],
    &loc1,
  )
  .await?;
  node2.set_topo_resolver(Rc::clone(&resolver));
  node3.set_topo_resolver(Rc::clone(&resolver));

  assert_eq!(node1.pool_cnt(), 1);
  assert_eq!(node2.pool_cnt(), 1);
  assert_eq!(node3.pool_cnt(), 1);

  // Expand pool 2 on node 1 with durable drive locators.
  let ticket = node1.preflight_expand(pool2.clone())?;
  let expand_gen = node1
    .commit_expand_persisted_with_locators(ticket, &loc2)
    .await?;
  assert_eq!(expand_gen, 2);

  // Drain pool 1 so new writes route deterministically into pool 2.
  let drain_gen = node1.drain_pool_persisted(PoolId(1)).await?;
  assert_eq!(drain_gen, 3);
  let obj_key = ObjKey::parse("sr1-01/pool2-obj")?;
  let payload = vec![0xab_u8; 1024];
  node1
    .put_ec(
      &obj_key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  let loc = node1
    .locator_async(&obj_key)
    .await?
    .ok_or("missing object locator")?;
  assert_eq!(loc.pool_id, PoolId(2));

  // Node 2 has not called sync_persisted_topo yet: reading pool 2 object triggers on-demand refresh.
  let read_on_node2 = node2.get_ec(&obj_key).await?;
  assert_eq!(read_on_node2, payload);
  assert_eq!(node2.pool_cnt(), 2);
  assert_eq!(node2.generation(), 3);
  assert_eq!(node2.pool_state(PoolId(1)), Some(PoolState::Draining));
  assert_eq!(node2.pool_state(PoolId(2)), Some(PoolState::Active));

  // Node 3 explicitly pulls topology via sync_persisted_topo.
  let report = node3
    .sync_persisted_topo(|desc| resolver(desc.clone()))
    .await?;
  assert_eq!(report.generation, 3);
  assert_eq!(report.mounted_pools, 1);
  assert_eq!(report.updated_pools, 1);
  assert_eq!(node3.get_ec(&obj_key).await?, payload);

  // Weight update and drive online toggle on node 1 propagate to nodes 2 and 3.
  let wgen = node1.set_pool_weight_persisted(PoolId(2), 42).await?;
  let dgen = node1
    .set_drive_online_persisted("p2-d0", false)
    .await?
    .ok_or("p2-d0 must exist")?
    .generation;
  assert!(dgen > wgen);

  let r2 = node2
    .sync_persisted_topo(|desc| resolver(desc.clone()))
    .await?;
  let r3 = node3
    .sync_persisted_topo(|desc| resolver(desc.clone()))
    .await?;
  assert_eq!(r2.generation, dgen);
  assert_eq!(r2.updated_pools, 1);
  assert_eq!(r2.updated_drives, 1);
  assert_eq!(r3.generation, dgen);
  assert_eq!(node2.drive_online("p2-d0"), Some(false));
  assert_eq!(node3.drive_online("p2-d0"), Some(false));

  // Degraded read from pool 2 still reconstructs cleanly after p2-d0 went offline.
  assert_eq!(node2.get_ec(&obj_key).await?, payload);
  assert_eq!(node3.get_ec(&obj_key).await?, payload);

  // Re-online p2-d0 and verify sync propagates back.
  node1.set_drive_online_persisted("p2-d0", true).await?;
  node2
    .sync_persisted_topo(|desc| resolver(desc.clone()))
    .await?;
  node3
    .sync_persisted_topo(|desc| resolver(desc.clone()))
    .await?;
  assert_eq!(node2.drive_online("p2-d0"), Some(true));
  assert_eq!(node3.drive_online("p2-d0"), Some(true));
  Ok(())
}

#[hio::test]
async fn sr1_01_multi_pool_restart_recovers_all_non_decommissioned_pools() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(2, 1, 256)?;
  let (pool1, loc1) = build_pool_and_locators(1, "rp1", profile, 100, 11);
  let (pool2, loc2) = build_pool_and_locators(2, "rp2", profile, 100, 12);
  let (pool3, loc3) = build_pool_and_locators(3, "rp3", profile, 100, 13);

  let mut reg = HashMap::new();
  register_pool_drives(&mut reg, &pool1);
  register_pool_drives(&mut reg, &pool2);
  register_pool_drives(&mut reg, &pool3);
  let resolver = resolver_from_registry(Rc::new(reg));

  let cluster =
    PoolCluster::open_with_locators(meta.clone(), ClusterCfg::default(), vec![pool1], &loc1)
      .await?;

  let k1 = ObjKey::parse("sr1-01/obj-p1")?;
  let v1 = vec![0x11_u8; 768];
  cluster
    .put_ec(&k1, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await?;

  let t2 = cluster.preflight_expand(pool2)?;
  cluster
    .commit_expand_persisted_with_locators(t2, &loc2)
    .await?;
  cluster.drain_pool_persisted(PoolId(1)).await?;

  let k2 = ObjKey::parse("sr1-01/obj-p2")?;
  let v2 = vec![0x22_u8; 1024];
  cluster
    .put_ec(&k2, &v2, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await?;

  let t3 = cluster.preflight_expand(pool3)?;
  cluster
    .commit_expand_persisted_with_locators(t3, &loc3)
    .await?;
  cluster.drain_pool_persisted(PoolId(3)).await?;
  cluster.decommission_pool_persisted(PoolId(3)).await?;

  // Reopen cluster from persisted topology only (no hardcoded PoolId(1)).
  let reopened =
    PoolCluster::open_from_persisted(meta, ClusterCfg::default(), |desc| resolver(desc.clone()))
      .await?;
  assert_eq!(reopened.pool_cnt(), 2);
  assert_eq!(reopened.pool_state(PoolId(1)), Some(PoolState::Draining));
  assert_eq!(reopened.pool_state(PoolId(2)), Some(PoolState::Active));
  assert_eq!(reopened.pool_state(PoolId(3)), None);

  assert_eq!(reopened.get_ec(&k1).await?, v1);
  assert_eq!(reopened.get_ec(&k2).await?, v2);

  // Verify persisted DriveLocator survived restart intact.
  let got_loc = reopened
    .drive_locator("rp2-d1")
    .ok_or("missing persisted locator for rp2-d1")?;
  assert_eq!(got_loc, loc2[1].1);

  // New writes after restart route cleanly into pool 2.
  let k3 = ObjKey::parse("sr1-01/obj-p2-after-restart")?;
  let v3 = vec![0x33_u8; 512];
  reopened
    .put_ec(&k3, &v3, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await?;
  assert_eq!(
    reopened
      .locator_async(&k3)
      .await?
      .ok_or("missing locator")?
      .pool_id,
    PoolId(2)
  );
  assert_eq!(reopened.get_ec(&k3).await?, v3);
  Ok(())
}

#[hio::test]
async fn sr1_01_vol_uuid_conflict_and_corrupt_locator_len_rejected() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(2, 1, 256)?;
  let (pool1, loc1) = build_pool_and_locators(1, "cp1", profile, 100, 21);
  let (pool2, mut loc2) = build_pool_and_locators(2, "cp2", profile, 100, 22);

  let cluster =
    PoolCluster::open_with_locators(meta.clone(), ClusterCfg::default(), vec![pool1], &loc1)
      .await?;

  // Reuse a vol_uuid from pool 1 inside pool 2 and verify CAS commit rejects it.
  loc2[0].1.vol_uuid = loc1[0].1.vol_uuid;
  let ticket = cluster.preflight_expand(pool2)?;
  let err = cluster
    .commit_expand_persisted_with_locators(ticket, &loc2)
    .await
    .err()
    .ok_or("conflicting vol_uuid must be rejected")?;
  assert!(matches!(err, PoolErr::DuplicateEndpoint(_)), "{err:?}");

  // Verify corrupt locator vector length is rejected on decode.
  #[derive(Encode)]
  struct BadLocator<'a> {
    vol_uuid: [u8; 16],
    node_id: &'a str,
    local_path: &'a str,
    remote_addr: &'a str,
  }
  #[derive(Encode)]
  struct BadSet<'a> {
    set_id: u32,
    endpoints: &'a [Box<str>],
    online_li: &'a [bool],
    locators: Vec<BadLocator<'a>>,
  }
  #[derive(Encode)]
  struct BadPool<'a> {
    pool_id: u32,
    data_cnt: u8,
    parity_cnt: u8,
    stripe_byte: u32,
    weight: u32,
    state: u8,
    tier: &'a str,
    sets: Vec<BadSet<'a>>,
  }
  #[derive(Encode)]
  struct BadTopo<'a> {
    cluster_gen: u64,
    max_ec_width: u16,
    pools: Vec<BadPool<'a>>,
  }

  let eps: Vec<Box<str>> = (0..3).map(|i| format!("bad-d{i}").into()).collect();
  let online = [true, true, true];
  let wire = BadTopo {
    cluster_gen: 1,
    max_ec_width: 8,
    pools: vec![BadPool {
      pool_id: 1,
      data_cnt: 2,
      parity_cnt: 1,
      stripe_byte: 256,
      weight: 1,
      state: 1,
      tier: "standard",
      sets: vec![BadSet {
        set_id: 0,
        endpoints: &eps,
        online_li: &online,
        locators: vec![BadLocator {
          vol_uuid: [1; 16],
          node_id: "",
          local_path: "",
          remote_addr: "",
        }],
      }],
    }],
  };
  let mut raw = Vec::from(*b"PTOP");
  raw.extend_from_slice(&4_u16.to_le_bytes());
  raw.push(1);
  raw.extend_from_slice(&0_u32.to_le_bytes());
  raw.extend_from_slice(&icode::encode(&wire));
  let crc = crc32c(&raw);
  raw.extend_from_slice(&crc.to_le_bytes());

  let corrupt_meta = MemObjStore::new();
  corrupt_meta
    .put(
      &ObjKey::parse("sys/pool/topo/head")?,
      &raw,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  let err = PoolCluster::<MemObjStore, MemObjStore>::open_from_persisted(
    corrupt_meta,
    ClusterCfg::default(),
    |_| async { Err(PoolErr::NoActivePool) },
  )
  .await
  .err()
  .ok_or("corrupt locator length must fail open")?;
  assert!(
    matches!(
      err,
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 3,
        actual: 1
      })
    ),
    "{err:?}"
  );
  Ok(())
}
