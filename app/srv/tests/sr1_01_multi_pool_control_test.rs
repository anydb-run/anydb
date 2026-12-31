#![cfg(feature = "role-obj")]
//! SR1_01 tests: control-plane expansion persists locators and recovers multiple pools on restart.

use core::error::Error as StdError;
#[cfg(not(feature = "quic-mtls"))]
use core::time::Duration;
#[cfg(not(feature = "quic-mtls"))]
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(not(feature = "quic-mtls"))]
use anydb_base::encode_hex;
#[cfg(not(feature = "quic-mtls"))]
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{
  ClusterCfg, DriveLocator, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolState,
  single_drive_profile,
};
#[cfg(not(feature = "quic-mtls"))]
use anydb_obj_server::{ObjRpcServer, PeerObjClient, PoolSlotHandle};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, PutCond};
use anydb_spi_type::{PoolId, SetId};
#[cfg(not(feature = "quic-mtls"))]
use anydb_srv::server::{
  node_obj::{ClusterDriveSpec, ClusterPoolSpec, ClusterSetSpec, RemoteExpandCfg},
  stat::{local_obj_pool_control, spawn_obj_pool_stats_reporter},
};
use anydb_srv::server::{
  node_obj::{LocalDriveSpec, LocalPoolSpec, LocalSetSpec, PoolControlPlane},
  obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
};
#[cfg(not(feature = "quic-mtls"))]
use hio::current_net_core;
#[cfg(not(feature = "quic-mtls"))]
use hio_exec::{spawn_local, yield_now};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

struct CleanTempDir(PathBuf);

impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_dir(tag: &str) -> TestResult<CleanTempDir> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(CleanTempDir(dir))
}

fn local_spec(pool_id: u32, prefix: &str, path_li: &[PathBuf]) -> LocalPoolSpec {
  LocalPoolSpec {
    pool_id,
    data_cnt: 2,
    parity_cnt: 1,
    stripe_byte: 4096,
    weight: 100,
    tier: None,
    sets: vec![LocalSetSpec {
      set_id: 0,
      drives: path_li
        .iter()
        .enumerate()
        .map(|(idx, path)| LocalDriveSpec {
          endpoint: format!("{prefix}-d{idx}"),
          path: path.to_string_lossy().into_owned(),
        })
        .collect(),
    }],
  }
}

#[hio::test]
async fn sr1_01_expand_local_pool_persists_locators_and_survives_restart() -> TestResult {
  let root = temp_dir("sr1-01-ctrl")?;
  let meta_dir = root.0.join("meta");
  fs::create_dir_all(&meta_dir)?;

  let p1_dirs: Vec<PathBuf> = (0..3).map(|i| root.0.join(format!("p1-d{i}"))).collect();
  let p2_dirs: Vec<PathBuf> = (0..3).map(|i| root.0.join(format!("p2-d{i}"))).collect();
  for dir in p1_dirs.iter().chain(&p2_dirs) {
    fs::create_dir_all(dir)?;
  }

  let meta_disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?);
  let meta_store = NodePoolMetaStore::Single(meta_disk);

  let mut p1_drives = Vec::with_capacity(3);
  let mut p1_locators = Vec::with_capacity(3);
  for (idx, path) in p1_dirs.iter().enumerate() {
    let canonical = fs::canonicalize(path)?;
    let disk = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(canonical.clone())).await?);
    let ep: Box<str> = format!("p1-d{idx}").into();
    p1_locators.push((
      ep.clone(),
      DriveLocator {
        vol_uuid: disk.vol_uuid(),
        node_id: Box::from("1"),
        local_path: Box::from(canonical.to_string_lossy().into_owned()),
        remote_addr: Box::from(""),
      },
    ));
    p1_drives.push(DriveSpec::new(ep, NodeObjDrive::Local(disk)));
  }
  let mut profile = single_drive_profile(8192);
  profile.data_cnt = 2;
  profile.parity_cnt = 1;
  profile.stripe_byte = 4096;
  let p1_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: p1_drives,
    }],
  );

  let cluster = PoolCluster::open_with_locators(
    meta_store.clone(),
    ClusterCfg::default(),
    vec![p1_cfg],
    &p1_locators,
  )
  .await?;
  let k1 = ObjKey::parse("sr1-01/srv-p1")?;
  let v1 = vec![0x41_u8; 4096];
  cluster
    .put_ec(&k1, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await?;

  let control = PoolControlPlane::new(cluster.clone(), vec![root.0.clone()]);
  let expand_gen = control
    .expand_local_pool(local_spec(2, "p2", &p2_dirs))
    .await?;
  assert_eq!(expand_gen, 2);
  let loc_p2 = cluster
    .drive_locator("p2-d0")
    .ok_or("expanded drive locator must be recorded")?;
  assert_ne!(loc_p2.vol_uuid, [0; 16]);
  assert!(!loc_p2.local_path.is_empty());

  cluster.drain_pool_persisted(PoolId(1)).await?;
  let k2 = ObjKey::parse("sr1-01/srv-p2")?;
  let v2 = vec![0x42_u8; 4096];
  cluster
    .put_ec(&k2, &v2, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await?;
  drop(control);
  drop(cluster);

  // Cold restart: reopen all pools strictly from persisted PTOP locators.
  let reopened = PoolCluster::open_from_persisted(meta_store, ClusterCfg::default(), |desc| {
    let desc = desc.clone();
    async move {
      let mut set_li = Vec::with_capacity(desc.sets.len());
      for set in &desc.sets {
        let mut drive_li = Vec::with_capacity(set.drives.len());
        for drv in &set.drives {
          let path = PathBuf::from(drv.locator.local_path.as_ref());
          let disk = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(path)).await?);
          if disk.vol_uuid() != drv.locator.vol_uuid {
            return Err(PoolErr::Obj(ObjErr::InvalidArg(
              "vol_uuid mismatch after reopen".into(),
            )));
          }
          drive_li.push(DriveSpec {
            endpoint: drv.endpoint.clone(),
            online: drv.online,
            store: NodeObjDrive::Local(disk),
          });
        }
        set_li.push(ErasureSetCfg {
          set_id: set.set_id,
          drive_li,
        });
      }
      Ok(PoolCfg::new(desc.pool_id, desc.profile, desc.weight, set_li).with_tier(desc.tier))
    }
  })
  .await?;

  assert_eq!(reopened.pool_cnt(), 2);
  assert_eq!(reopened.pool_state(PoolId(1)), Some(PoolState::Draining));
  assert_eq!(reopened.pool_state(PoolId(2)), Some(PoolState::Active));
  assert_eq!(reopened.get_ec(&k1).await?, v1);
  assert_eq!(reopened.get_ec(&k2).await?, v2);
  Ok(())
}

#[hio::test]
async fn sr1_01_spec_serde_rejects_mixed_or_unknown_fields() -> TestResult {
  let local_json = br#"{
    "pool_id": 2,
    "data_cnt": 2,
    "parity_cnt": 1,
    "stripe_byte": 4096,
    "weight": 100,
    "tier": null,
    "sets": [{
      "set_id": 0,
      "drives": [{ "endpoint": "d0", "path": "/tmp/d0" }]
    }]
  }"#;
  let parsed_local: LocalPoolSpec = sonic_rs::from_slice(local_json)?;
  assert_eq!(parsed_local.sets[0].drives[0].path, "/tmp/d0");

  let mixed_local_json = br#"{
    "pool_id": 2,
    "data_cnt": 2,
    "parity_cnt": 1,
    "stripe_byte": 4096,
    "weight": 100,
    "sets": [{
      "set_id": 0,
      "drives": [{
        "endpoint": "d0",
        "path": "/tmp/d0",
        "vol_uuid": "0102030405060708090a0b0c0d0e0f10"
      }]
    }]
  }"#;
  assert!(sonic_rs::from_slice::<LocalPoolSpec>(mixed_local_json).is_err());

  #[cfg(not(feature = "quic-mtls"))]
  {
    let cluster_json = br#"{
      "pool_id": 2,
      "data_cnt": 2,
      "parity_cnt": 1,
      "stripe_byte": 4096,
      "weight": 100,
      "sets": [{
        "set_id": 0,
        "drives": [{
          "endpoint": "d0",
          "remote_addr": "127.0.0.1:19001",
          "vol_uuid": "0102030405060708090a0b0c0d0e0f10"
        }]
      }]
    }"#;
    let parsed_cluster: ClusterPoolSpec = sonic_rs::from_slice(cluster_json)?;
    assert_eq!(parsed_cluster.sets[0].drives[0].endpoint, "d0");
    assert!(sonic_rs::from_slice::<ClusterPoolSpec>(mixed_local_json).is_err());
    assert!(sonic_rs::from_slice::<ClusterPoolSpec>(local_json).is_err());
    assert!(sonic_rs::from_slice::<LocalPoolSpec>(cluster_json).is_err());
  }
  Ok(())
}

#[cfg(not(feature = "quic-mtls"))]
fn is_local_owner_like(
  self_node_id: &str,
  self_obj_addrs: &[SocketAddr],
  loc: &DriveLocator,
) -> bool {
  if loc.remote_addr.is_empty() {
    return loc.node_id.is_empty()
      || (!self_node_id.is_empty() && loc.node_id.as_ref() == self_node_id);
  }
  if let Ok(addr) = loc.remote_addr.parse::<SocketAddr>()
    && self_obj_addrs.contains(&addr)
  {
    return true;
  }
  !self_node_id.is_empty() && loc.node_id.as_ref() == self_node_id
}

#[cfg(not(feature = "quic-mtls"))]
async fn open_pool1(
  p1_dirs: &[PathBuf],
  meta_store: NodePoolMetaStore,
  self_addr: SocketAddr,
) -> TestResult<PoolCluster<NodeObjDrive, NodePoolMetaStore>> {
  let mut p1_drives = Vec::with_capacity(p1_dirs.len());
  let mut p1_locators = Vec::with_capacity(p1_dirs.len());
  for (idx, path) in p1_dirs.iter().enumerate() {
    let canonical = fs::canonicalize(path)?;
    let disk = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(canonical)).await?);
    let ep: Box<str> = format!("p1-d{idx}").into();
    p1_locators.push((
      ep.clone(),
      DriveLocator {
        vol_uuid: disk.vol_uuid(),
        node_id: Box::from("1"),
        local_path: Box::from(""),
        remote_addr: Box::from(self_addr.to_string()),
      },
    ));
    p1_drives.push(DriveSpec::new(ep, NodeObjDrive::Local(disk)));
  }
  let mut profile = single_drive_profile(8192);
  profile.data_cnt = 2;
  profile.parity_cnt = 1;
  profile.stripe_byte = 4096;
  let p1_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: p1_drives,
    }],
  );
  Ok(
    PoolCluster::open_with_locators(
      meta_store,
      ClusterCfg::default(),
      vec![p1_cfg],
      &p1_locators,
    )
    .await?,
  )
}

#[cfg(not(feature = "quic-mtls"))]
#[hio::test]
async fn sr1_01_remote_cfg_cluster_expand_and_sibling_hot_sync() -> TestResult {
  let root = temp_dir("sr1-01-cluster-expand")?;
  let meta_dir = root.0.join("meta");
  let remote_dir = root.0.join("remote-d2");
  let p1_dirs: Vec<PathBuf> = (0..3).map(|i| root.0.join(format!("p1-d{i}"))).collect();
  let p2_local_dirs: Vec<PathBuf> = (0..2).map(|i| root.0.join(format!("p2-d{i}"))).collect();
  for dir in [&meta_dir, &remote_dir]
    .into_iter()
    .chain(&p1_dirs)
    .chain(&p2_local_dirs)
  {
    fs::create_dir_all(dir)?;
  }

  let meta_disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?);
  let meta_store = NodePoolMetaStore::Single(meta_disk);

  let self_addr: SocketAddr = "127.0.0.1:19101".parse()?;
  let sibling_addr: SocketAddr = "127.0.0.1:19201".parse()?;
  let cluster = open_pool1(&p1_dirs, meta_store.clone(), self_addr).await?;

  // Open a sibling cluster at generation 1 before expanding pool 2.
  let sibling_seed_dirs = p1_dirs.clone();
  let sibling =
    PoolCluster::open_from_persisted(meta_store.clone(), ClusterCfg::default(), move |desc| {
      let desc = desc.clone();
      let dirs = sibling_seed_dirs.clone();
      async move {
        let mut drive_li = Vec::with_capacity(desc.sets[0].drives.len());
        for (idx, drv) in desc.sets[0].drives.iter().enumerate() {
          let disk =
            LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(dirs[idx].clone())).await?);
          drive_li.push(DriveSpec {
            endpoint: drv.endpoint.clone(),
            online: drv.online,
            store: NodeObjDrive::Local(disk),
          });
        }
        Ok(
          PoolCfg::new(
            desc.pool_id,
            desc.profile,
            desc.weight,
            vec![ErasureSetCfg {
              set_id: desc.sets[0].set_id,
              drive_li,
            }],
          )
          .with_tier(desc.tier),
        )
      }
    })
    .await?;
  assert_eq!(sibling.pool_cnt(), 1);

  // Spin up a real loopback ObjRpcServer backing the remote drive for pool 2.
  let remote_disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(remote_dir.clone())).await?);
  let remote_uuid = remote_disk.vol_uuid();
  let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 0)),
  )?;
  let rpc_addr = srv_ep.local_addr()?;
  let rpc_srv = ObjRpcServer::new_multi_with_pool_handle(
    srv_ep,
    vec![(remote_disk.clone(), remote_uuid)],
    PoolSlotHandle::<LocalDiskObj>::new(),
  )?;
  let rpc_task = spawn_local(async move {
    let _ = rpc_srv.serve().await;
  });

  // Register through stat.rs and resolve via local_obj_pool_control to verify full wiring.
  let stop = Shutdown::new();
  let remote_cfg = RemoteExpandCfg {
    node_id: Box::from("1"),
    self_obj_addr: Some(self_addr),
    core_idx: 0,
    endpoints: None,
    peer_mtls: None,
    connect_timeout: Duration::from_secs(5),
    rpc_timeout: Duration::from_secs(5),
    shutdown: Some(stop.clone()),
  };
  let stats_handle = spawn_obj_pool_stats_reporter(
    1,
    cluster.clone(),
    vec![root.0.clone()],
    Some(remote_cfg),
    &stop,
  )?;
  let control = local_obj_pool_control(1).ok_or("local_obj_pool_control must return Some")?;

  let mut local_uuids = Vec::with_capacity(2);
  for path in &p2_local_dirs {
    let d = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(path.clone())).await?);
    local_uuids.push(encode_hex(&d.vol_uuid()));
  }

  // Self remote_addr without local_path must fail preflight cleanly.
  let missing_local_spec = ClusterPoolSpec {
    pool_id: 2,
    data_cnt: 2,
    parity_cnt: 1,
    stripe_byte: 4096,
    weight: 100,
    tier: None,
    sets: vec![ClusterSetSpec {
      set_id: 0,
      drives: vec![
        ClusterDriveSpec {
          endpoint: String::from("p2-d0"),
          node_id: None,
          local_path: None,
          remote_addr: Some(self_addr.to_string()),
          vol_uuid: local_uuids[0].clone(),
        },
        ClusterDriveSpec {
          endpoint: String::from("p2-d1"),
          node_id: None,
          local_path: Some(p2_local_dirs[1].to_string_lossy().into_owned()),
          remote_addr: None,
          vol_uuid: local_uuids[1].clone(),
        },
        ClusterDriveSpec {
          endpoint: String::from("p2-d2"),
          node_id: None,
          local_path: None,
          remote_addr: Some(rpc_addr.to_string()),
          vol_uuid: encode_hex(&remote_uuid),
        },
      ],
    }],
  };
  assert!(
    control
      .preflight_cluster_pool(&missing_local_spec)
      .await
      .is_err()
  );

  let expand_spec = ClusterPoolSpec {
    pool_id: 2,
    data_cnt: 2,
    parity_cnt: 1,
    stripe_byte: 4096,
    weight: 100,
    tier: None,
    sets: vec![ClusterSetSpec {
      set_id: 0,
      drives: vec![
        ClusterDriveSpec {
          endpoint: String::from("p2-d0"),
          node_id: None,
          local_path: Some(p2_local_dirs[0].to_string_lossy().into_owned()),
          remote_addr: Some(self_addr.to_string()),
          vol_uuid: local_uuids[0].clone(),
        },
        ClusterDriveSpec {
          endpoint: String::from("p2-d1"),
          node_id: None,
          local_path: Some(p2_local_dirs[1].to_string_lossy().into_owned()),
          remote_addr: None,
          vol_uuid: local_uuids[1].clone(),
        },
        ClusterDriveSpec {
          endpoint: String::from("p2-d2"),
          node_id: None,
          local_path: None,
          remote_addr: Some(rpc_addr.to_string()),
          vol_uuid: encode_hex(&remote_uuid),
        },
      ],
    }],
  };
  let _ = control.preflight_cluster_pool(&expand_spec).await?;
  let expand_gen = control.expand_cluster_pool(expand_spec).await?;
  assert_eq!(expand_gen, 2);

  let loc_d0 = cluster
    .drive_locator("p2-d0")
    .ok_or("missing p2-d0 locator")?;
  assert_eq!(loc_d0.node_id.as_ref(), "1");
  assert_eq!(loc_d0.remote_addr.as_ref(), self_addr.to_string());
  assert!(!loc_d0.local_path.is_empty());

  let loc_d1 = cluster
    .drive_locator("p2-d1")
    .ok_or("missing p2-d1 locator")?;
  assert_eq!(loc_d1.node_id.as_ref(), "1");
  assert_eq!(loc_d1.remote_addr.as_ref(), self_addr.to_string());
  assert!(!loc_d1.local_path.is_empty());

  let loc_d2 = cluster
    .drive_locator("p2-d2")
    .ok_or("missing p2-d2 locator")?;
  assert_eq!(loc_d2.node_id.as_ref(), "");
  assert_eq!(loc_d2.remote_addr.as_ref(), rpc_addr.to_string());
  assert!(loc_d2.local_path.is_empty());
  assert_eq!(loc_d2.vol_uuid, remote_uuid);

  // Drain pool 1 so new EC writes land on pool 2 (exercising both local and remote peer RPC).
  cluster.drain_pool_persisted(PoolId(1)).await?;
  let key = ObjKey::parse("sr1-01/cluster-p2")?;
  let payload = vec![0x5a_u8; 4096];
  cluster
    .put_ec(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  assert_eq!(cluster.get_ec(&key).await?, payload);

  // Sibling node 2 hot-syncs pool 2 and must not classify node 1 or remote drives as local.
  let owner_checks: Rc<RefCell<Vec<(String, bool)>>> = Rc::new(RefCell::new(Vec::new()));
  let checks_ref = Rc::clone(&owner_checks);
  let sibling_local_dirs = p2_local_dirs.clone();
  let report = sibling
    .sync_persisted_topo(move |desc| {
      let desc = desc.clone();
      let checks = Rc::clone(&checks_ref);
      let local_dirs = sibling_local_dirs.clone();
      async move {
        let mut drive_li = Vec::with_capacity(desc.sets[0].drives.len());
        for (idx, drv) in desc.sets[0].drives.iter().enumerate() {
          let is_local = is_local_owner_like("2", &[sibling_addr], &drv.locator);
          checks
            .borrow_mut()
            .push((drv.endpoint.to_string(), is_local));
          let store = if idx < 2 {
            let disk = LocalDiskObj::new(
              DiskObjStore::open_dir(DiskCfg::new(local_dirs[idx].clone())).await?,
            );
            NodeObjDrive::Local(disk)
          } else {
            let cli_ep = PlainEndpoint::bind(
              current_net_core(),
              SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
              PlainCfg::new(DcidRoute::new(0, 1)),
            )
            .map_err(|err| PoolErr::Obj(ObjErr::Backend(err.to_string().into())))?;
            let conn = cli_ep
              .connect(rpc_addr)
              .await
              .map_err(|err| PoolErr::Obj(ObjErr::Backend(err.to_string().into())))?;
            let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
              Rc::new(anydb_obj_server::ObjPeerConn::with_bulk_conns(
                Rc::new(cli_ep),
                vec![(
                  hio_rpc::PathMeta::new(rpc_addr).with_planes(hio_rpc::PlaneMask::BULK),
                  conn,
                )],
              )?),
              remote_uuid,
              Duration::from_secs(5),
            ));
            NodeObjDrive::Remote(cli)
          };
          drive_li.push(DriveSpec {
            endpoint: drv.endpoint.clone(),
            online: drv.online,
            store,
          });
        }
        Ok(
          PoolCfg::new(
            desc.pool_id,
            desc.profile,
            desc.weight,
            vec![ErasureSetCfg {
              set_id: desc.sets[0].set_id,
              drive_li,
            }],
          )
          .with_tier(desc.tier),
        )
      }
    })
    .await?;
  assert_eq!(report.mounted_pools, 1);
  assert_eq!(sibling.pool_cnt(), 2);
  let checks = owner_checks.borrow();
  assert_eq!(checks.len(), 3);
  for (ep, is_local) in checks.iter() {
    assert!(
      !is_local,
      "sibling node 2 must not treat `{ep}` as local after hot topo sync"
    );
  }
  assert_eq!(sibling.get_ec(&key).await?, payload);

  stop.trigger();
  let _ = stats_handle.await;
  yield_now().await;
  drop(control);
  drop(rpc_task);
  Ok(())
}
