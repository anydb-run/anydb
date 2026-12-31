use core::time::Duration;
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::NodeId;
use anydb_srv::{
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{
    node::{boot_node_obj, core_io_ctx_cfg_for_core},
    node_kv::boot_node_kv,
    pg::{cancel_server_cnt, check_cancel_core_cnt},
  },
};
use hio::{PlatDriver, Runtime, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

use crate::common::{base_cfg, bulk_peer, free_peer_block, unique_dir};

#[test]
fn if126_pure_consumer_roles_zero_local_disk_and_fail_missing_remotes() {
  let dir = unique_dir("if126");
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.data_dir = None;
  cfg.node.enabled_role_li = vec![NodeRole::Compact];
  let role_err = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])
    .expect_err("compact without kv_peer_li/obj_peer_li must fail role validation");
  assert!(
    matches!(&role_err, SrvError::Invalid(msg) if msg.contains("compact")),
    "{role_err}"
  );

  let mut consumer_roles = validate_node_roles(
    &{
      let mut c = cfg.clone();
      c.node.kv_peer_li = vec![free_peer_block()];
      c.node.obj_peer_li = vec![free_peer_block()];
      c
    },
    CompiledRoleMask::current(),
    &[],
  )
  .expect("compact roles with endpoints");
  assert!(
    !consumer_roles.uses_local_disk(),
    "pure consumer must not mark local disk usage"
  );

  let runtime = Runtime::new().expect("rt");
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let obj_err = boot_node_obj(&cfg, consumer_roles, 0, &stop)
      .await
      .err()
      .expect("compact without obj_peer_li must refuse readiness");
    assert!(
      matches!(&obj_err, SrvError::Invalid(msg) if msg.contains("obj_peer_li")),
      "{obj_err}"
    );
    assert!(
      !dir.join("obj-core-0").exists(),
      "consumer must create 0 local obj dirs"
    );
    let kv_err = boot_node_kv(&cfg, consumer_roles, 1, 0, None, &stop)
      .await
      .err()
      .expect("compact without kv_peer_li must refuse readiness");
    assert!(
      matches!(&kv_err, SrvError::Invalid(msg) if msg.contains("kv_peer_li")),
      "{kv_err}"
    );
  }));

  // Unreachable server on configured kv_peer_li / obj_peer_li must fail readiness cleanly with 0 local dirs.
  cfg.node.kv_peer_li = vec![free_peer_block()];
  cfg.node.obj_peer_li = vec![free_peer_block()];
  consumer_roles =
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("compact roles");
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let obj_err = boot_node_obj(&cfg, consumer_roles, 0, &stop)
      .await
      .err()
      .expect("unreachable obj_peer_li must refuse readiness");
    assert!(
      !matches!(&obj_err, SrvError::Invalid(_)),
      "unreachable obj_peer_li should surface connection error, got {obj_err}"
    );
    assert!(
      !dir.join("obj-core-0").exists(),
      "unreachable obj_peer_li must create 0 local dirs"
    );
    let kv_err = boot_node_kv(&cfg, consumer_roles, 1, 0, None, &stop)
      .await
      .err()
      .expect("unreachable kv_peer_li must refuse readiness");
    assert!(
      !matches!(&kv_err, SrvError::Invalid(_)),
      "unreachable kv_peer_li should surface connection error, got {kv_err}"
    );
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if131_persisted_ec_pool_validates_params_and_multi_drive_dir_routing() {
  let (dir, peer_base) = (unique_dir("if131"), free_peer_block());
  let mut cfg = base_cfg(&dir);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  let (roles, key) = (
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles"),
    ObjKey::parse("if131/ec-check").expect("key"),
  );
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("boot ec pool");
    let obj = obj_opt.expect("PoolCluster obj");
    obj
      .put(&key, b"ec-payload", PutCond::overwrite())
      .await
      .expect("ec put");
    assert_eq!(obj.get(&key).await.expect("ec get").data, b"ec-payload");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  }));
  let mut bad_cfg = cfg.clone();
  bad_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 0,
    },
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 0,
    },
  ];
  let bad_roles =
    validate_node_roles(&bad_cfg, CompiledRoleMask::current(), &[]).expect("bad roles");
  let rt2 = Runtime::new().expect("rt2");
  rt2.block_on(Box::pin(async {
    let err = match boot_node_obj(&bad_cfg, bad_roles, 0, &Shutdown::new()).await {
      Ok(_) => panic!("mismatched ec"),
      Err(e) => e,
    };
    assert!(err.to_string().contains("pool"), "{err}");
  }));
  rt2.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("reopen matching ec pool");
    assert_eq!(
      obj_opt
        .expect("obj")
        .get(&key)
        .await
        .expect("ec reload")
        .data,
      b"ec-payload"
    );
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 7)),
    )
    .expect("cli ep");
    let conn = ep
      .connect(SocketAddr::new(peer_base.ip(), peer_base.port() + 1))
      .await
      .expect("connect obj rpc");
    let (c0, c1): (PeerObjClient<PlatDriver>, PeerObjClient<PlatDriver>) = (
      bulk_peer(RpcClient::new(conn.clone()), 0, Duration::from_secs(3)),
      bulk_peer(RpcClient::new(conn.clone()), 1, Duration::from_secs(3)),
    );
    c0.put(
      &ObjKey::parse("drive/0").expect("dk0"),
      b"d0",
      PutCond::overwrite(),
    )
    .await
    .expect("put d0");
    c1.put(
      &ObjKey::parse("drive/1").expect("dk1"),
      b"d1",
      PutCond::overwrite(),
    )
    .await
    .expect("put d1");
    assert!(dir.join("obj-core-0").exists() && dir.join("obj-core-0-d1").exists());
    let payload = icode::encode(&vec![[0xA1_u8; 16], [0xB2_u8; 16]]);
    let mut tampered = Vec::with_capacity(8 + payload.len() + 4);
    tampered.extend_from_slice(b"PECL");
    tampered.extend_from_slice(&[1, 1, 1, 0]);
    tampered.extend_from_slice(&payload);
    let mut crc = !0_u32;
    for &byte in &tampered {
      crc ^= u32::from(byte);
      for _ in 0..8 {
        let mask = (crc & 1).wrapping_neg();
        crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
      }
    }
    tampered.extend_from_slice(&(!crc).to_le_bytes());
    c0.put(
      &ObjKey::parse("sys/node/pool_layout").expect("lk"),
      &tampered,
      PutCond::overwrite(),
    )
    .await
    .expect("tamper slot order");
    drop((c0, c1));
    conn.close().await;
    drop(ep);
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    hio_exec::sleep(Duration::from_millis(150)).await;
  }));
  rt2.block_on(Box::pin(async {
    let err = match boot_node_obj(&cfg, roles, 0, &Shutdown::new()).await {
      Ok(_) => panic!("tampered slot order"),
      Err(e) => e,
    };
    assert!(err.to_string().contains("mismatch"), "{err}");
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if134_cancel_server_cnt_counts_uds_once_and_caps_at_64() {
  assert_eq!(cancel_server_cnt(33, false, true, true), 0);
  assert_eq!(cancel_server_cnt(33, true, false, true), 34);
  check_cancel_core_cnt(34).expect("34 cancel cores fits PID limit");
  assert_eq!(cancel_server_cnt(31, true, true, true), 63);
  assert_eq!(cancel_server_cnt(64, true, false, false), 64);
  check_cancel_core_cnt(64).expect("64 cancel cores fits PID limit");
  let over = cancel_server_cnt(64, true, false, true);
  assert_eq!(over, 65);
  let over_err = check_cancel_core_cnt(over).expect_err("65 cancel cores must exceed limit");
  assert!(
    matches!(&over_err, SrvError::Server(msg) if msg.contains("65 listeners")),
    "{over_err}"
  );
  let tls_over = cancel_server_cnt(33, true, true, true);
  assert_eq!(tls_over, 67);
  let tls_err = check_cancel_core_cnt(tls_over).expect_err("67 cancel cores must exceed limit");
  assert!(
    matches!(&tls_err, SrvError::Server(msg) if msg.contains("67 listeners")),
    "{tls_err}"
  );
}

#[test]
fn if135_per_core_io_ctx_cfg_across_four_layouts() {
  let dir = unique_dir("if135");
  // Layout 1: 4 cores, swapped 4096 / 1024 devices -> core 0 & 2 share 4096 (2048); core 1 & 3 share 1024 (512).
  let mut cfg1 = base_cfg(&dir);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj];
  cfg1.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 0,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 1024,
      ec_k: 1,
      ec_m: 0,
    },
  ];
  let r_obj = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("r_obj");
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 0, 4, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 1, 4, r_obj).sched_max_cost,
    512
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 2, 4, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 3, 4, r_obj).sched_max_cost,
    512
  );

  // Layout 2: odd 3 cores sharing 2 dir drives -> core 0 & 2 share dev0 (2 cores => 2048), core 1 owns dev1 (1024).
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 0, 3, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 1, 3, r_obj).sched_max_cost,
    1024
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 2, 3, r_obj).sched_max_cost,
    2048
  );

  // Layout 3: single-core multi-raw (2048 + 4096 = 6144, 64 fixed buf slots).
  let mut cfg3 = base_cfg(&dir);
  cfg3.node.enabled_role_li = vec![NodeRole::Obj];
  cfg3.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/nvme0n1"),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/nvme1n1"),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  let io3 = core_io_ctx_cfg_for_core(&cfg3, 0, 2, r_obj);
  assert_eq!(io3.sched_max_cost, 6144);
  assert_eq!(io3.fixed_buf_slots, 64);

  // Layout 4: pure remote query / consumer role opens 0 fixed buffer slots.
  let mut cfg4 = base_cfg(&dir);
  cfg4.engine.shared.data_dir = None;
  cfg4.node.enabled_role_li = vec![NodeRole::Compact];
  cfg4.node.kv_peer_li = vec![free_peer_block()];
  cfg4.node.obj_peer_li = vec![free_peer_block()];
  let r_remote = validate_node_roles(&cfg4, CompiledRoleMask::current(), &[]).expect("r_remote");
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg4, 0, 4, r_remote).fixed_buf_slots,
    0
  );
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_if116_role_mask_and_cron_epoch_isolation() {
  use anydb_cron_sched::{KvCronStore, ShardCronSched};
  use anydb_spi_cron::{CronErr, CronJobMeta, CronResult, CronTarget};
  use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};

  let mask = CompiledRoleMask::current();
  assert_eq!(
    mask.worker,
    cfg!(all(feature = "role-worker", feature = "worker_workerd")),
    "worker role mask must match compiled worker implementation (worker_workerd)"
  );

  let runtime = Runtime::new().expect("rt cron");
  runtime.block_on(Box::pin(async {
    struct FailTarget;
    impl CronTarget for FailTarget {
      async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
        Err(CronErr::Target(Box::from("injected cron error")))
      }
    }
    struct Sink;
    impl ErrorSink for Sink {
      async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
        Ok(())
      }
    }
    let kv = MemKvStore::new();
    let sched = ShardCronSched::new(1, NodeId(1), KvCronStore::new(kv.clone()), FailTarget, Sink);
    sched.set_owner_epoch(2);
    let stats = sched.tick(1_700_000_000, 8).await.expect("cron tick");
    assert_eq!(stats.polled, 0);
  }));
}
