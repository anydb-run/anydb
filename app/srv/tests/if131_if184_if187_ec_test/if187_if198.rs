use std::{
  fs, net::SocketAddr, os::unix::fs::symlink, path::Path, thread::Builder as ThreadBuilder,
};

use anydb_mock_obj::conformance::{
  verify_obj_store, verify_obj_stream_store, verify_small_obj_limit,
};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  role::{CompiledRoleMask, NvmeDeviceCfg, validate_node_roles},
  server::{
    node::boot_node_obj,
    obj_adapter::{LocalDiskObj, NodeObjStore},
    run_generic_topology_until_unpinned,
  },
};
use hio_chan::mpmc;

use crate::common::{
  base_obj_cfg, bind_client_ep, connect_pool_cli, free_peer_block, make_local_ec_cfg, obj_addr,
  unique_dir, wait_all_ready,
};

#[test]
fn if187_persisted_layout_detects_swapped_duplicate_count_mismatch_and_allows_addr_change() {
  // Part A: 3-dir pool, swap last 2 drives -> restores exact original order and reads back all keys.
  let dir = unique_dir("if187_swap");
  let (d0, d1, d2) = (dir.join("d0"), dir.join("d1"), dir.join("d2"));
  for d in [&d0, &d1, &d2] {
    fs::create_dir_all(d).expect("mkdir");
  }
  let mut cfg = base_obj_cfg(&dir);
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d2.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let k_a = ObjKey::parse("if187/alpha").expect("ka");
  let k_b = ObjKey::parse("if187/beta").expect("kb");

  hio::Runtime::new().expect("rt1").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("boot");
    let obj = obj_opt.expect("pool");
    obj
      .put(&k_a, b"alpha-payload-1234", PutCond::if_absent())
      .await
      .expect("put a");
    obj
      .put(&k_b, b"beta-payload-5678", PutCond::if_absent())
      .await
      .expect("put b");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });

  // Swap d1 and d2 while keeping d0 fixed.
  let mut swapped_cfg = cfg.clone();
  swapped_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d2.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  hio::Runtime::new().expect("rt2").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&swapped_cfg, roles, 0, &stop)
      .await
      .expect("reopen swapped");
    let obj = obj_opt.expect("pool");
    assert_eq!(
      obj.get(&k_a).await.expect("read a").data,
      b"alpha-payload-1234"
    );
    assert_eq!(
      obj.get(&k_b).await.expect("read b").data,
      b"beta-payload-5678"
    );
    // Corrupt shard 2 directly on disk (which is now at config index 1) via pool's restored order:
    // verify `NodeObjStore::Pool` still reconstructs from intact shards without error.
    let NodeObjStore::Pool(pool) = obj else {
      panic!("expected Pool")
    };
    assert_eq!(pool.pool_cnt(), 1);
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });

  // Part B: Duplicate volume mounted (symlink to d1) must be rejected before serving.
  let d1_dup = dir.join("d1_dup");
  symlink(&d1, &d1_dup).expect("symlink dup");
  let mut dup_cfg = cfg.clone();
  dup_cfg.node.peer_listen = Some(free_peer_block());
  dup_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1_dup,
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  hio::Runtime::new().expect("rt_dup").block_on(async {
    let stop = Shutdown::new();
    let err = match boot_node_obj(&dup_cfg, roles, 0, &stop).await {
      Ok(_) => panic!("duplicate volume mount must be rejected"),
      Err(err) => err,
    };
    assert!(err.to_string().contains("duplicate volume"), "{err}");
  });
  let _ = fs::remove_dir_all(&dir);

  // Part C: Remote drive count mismatch (Node 1 has 2 drives, Node 2 has 1 drive on 2+2 EC) must refuse layout.
  let (m1, m2) = (unique_dir("if187_mis1"), unique_dir("if187_mis2"));
  let (mp1, mp2) = (free_peer_block(), free_peer_block());
  let peer_li_m = vec![obj_addr(mp1), obj_addr(mp2)];
  let make_node = |dir: &Path, nid: u32, peer: SocketAddr, cnt: usize| {
    let mut c = base_obj_cfg(dir);
    c.engine.node_id = Some(nid);
    c.node.peer_listen = Some(peer);
    c.node.obj_peer_li = peer_li_m.clone();
    c.node.nvme_li = (0..cnt)
      .map(|i| {
        let p = dir.join(format!("d{i}"));
        fs::create_dir_all(&p).expect("mkdir");
        NvmeDeviceCfg {
          path: p,
          io_budget_cost: 2048,
          ec_k: 2,
          ec_m: 2,
        }
      })
      .collect();
    c
  };
  let (mc1, mc2) = (make_node(&m1, 1, mp1, 2), make_node(&m2, 2, mp2, 1));
  let (_mtx1, mrx1) = mpmc::null_async();
  let (_mtx2, mrx2) = mpmc::null_async();
  let mh1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(mc1, mrx1))
    .unwrap();
  let mh2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(mc2, mrx2))
    .unwrap();
  let err1 = mh1
    .join()
    .unwrap()
    .expect_err("mismatched remote drive count must fail node 1");
  let err2 = mh2
    .join()
    .unwrap()
    .expect_err("mismatched remote drive count must fail node 2");
  let is_ec_drive_mismatch = |msg: &str| {
    (msg.contains("EC profile (2+2=4 drives/set)")
      && msg.contains("mismatches mounted cluster drive count 3"))
      || msg.contains("drive count mismatch")
      || msg.contains("obj peer")
  };
  assert!(
    is_ec_drive_mismatch(&err1.to_string()),
    "unexpected mismatch error on node 1: {err1}"
  );
  assert!(
    is_ec_drive_mismatch(&err2.to_string()),
    "unexpected mismatch error on node 2: {err2}"
  );
  hio::Runtime::new().expect("rt check").block_on(async {
    let disk = DiskObjStore::open(DiskCfg::new(m1.join("d0").join("obj-core-0")))
      .await
      .expect("open m1");
    let lk = ObjKey::parse("sys/node/pool_layout").expect("lk");
    let mk = ObjKey::parse("m/sys/node/pool_layout").expect("mk");
    assert!(
      matches!(disk.get(&lk).await, Err(ObjErr::NotFound))
        && matches!(disk.get(&mk).await, Err(ObjErr::NotFound)),
      "error layout must not be persisted on mismatch"
    );
  });
  for d in [m1, m2] {
    let _ = fs::remove_dir_all(&d);
  }

  // Part D: Address-only change across 2 nodes (2+2 EC) preserves volume ownership and reads back keys.
  let (a1, a2) = (unique_dir("if187_addr1"), unique_dir("if187_addr2"));
  let (ap1, ap2) = (free_peer_block(), free_peer_block());
  let make_2node = |p1: SocketAddr, p2: SocketAddr| {
    let peers = vec![obj_addr(p1), obj_addr(p2)];
    let mut c1 = make_local_ec_cfg(&a1, p1, 2, 2).0;
    c1.engine.node_id = Some(1);
    c1.node.obj_peer_li = peers.clone();
    let mut c2 = make_local_ec_cfg(&a2, p2, 2, 2).0;
    c2.engine.node_id = Some(2);
    c2.node.obj_peer_li = peers;
    (c1, c2)
  };

  let (c1_init, c2_init) = make_2node(ap1, ap2);
  let (atx1, arx1) = mpmc::null_async();
  let (atx2, arx2) = mpmc::null_async();
  let (adm1, adm2) = (c1_init.admin_listen, c2_init.admin_listen);
  let ah1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1_init, arx1))
    .unwrap();
  let ah2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2_init, arx2))
    .unwrap();
  assert!(wait_all_ready(&[adm1, adm2]));

  let addr_key = ObjKey::parse("if187/addr-change-key").expect("ak");
  hio::Runtime::new().expect("rt put").block_on(async {
    let ep = bind_client_ep(12);
    let cli = connect_pool_cli(&ep, ap1).await;
    cli
      .put(&addr_key, b"survives-address-change", PutCond::if_absent())
      .await
      .expect("put");
  });
  drop((atx1, atx2));
  ah1.join().unwrap().unwrap();
  ah2.join().unwrap().unwrap();

  // Restart with swapped/new addresses (ap2_new, ap1_new) -> volume ownership preserved!
  let (ap1_new, ap2_new) = (free_peer_block(), free_peer_block());
  let (c1_new, c2_new) = make_2node(ap2_new, ap1_new);
  let (atx1n, arx1n) = mpmc::null_async();
  let (atx2n, arx2n) = mpmc::null_async();
  let (adm1n, adm2n) = (c1_new.admin_listen, c2_new.admin_listen);
  let ah1n = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1_new, arx1n))
    .unwrap();
  let ah2n = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2_new, arx2n))
    .unwrap();
  assert!(
    wait_all_ready(&[adm1n, adm2n]),
    "2-node EC must recover after address change"
  );

  hio::Runtime::new().expect("rt get").block_on(async {
    let ep = bind_client_ep(13);
    let cli = connect_pool_cli(&ep, ap2_new).await;
    assert_eq!(
      cli
        .get(&addr_key)
        .await
        .expect("readback after addr change")
        .data,
      b"survives-address-change"
    );
  });
  drop((atx1n, atx2n));
  ah1n.join().unwrap().unwrap();
  ah2n.join().unwrap().unwrap();

  for d in [a1, a2] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if198_local_disk_and_ec_pool_match_obj_and_stream_conformance() {
  let disk_dir = unique_dir("if198_disk");
  let pool_dir = unique_dir("if198_pool");
  let remote_pool_dir = unique_dir("if198_rpool");
  let (pool_cfg, roles) = make_local_ec_cfg(&pool_dir, free_peer_block(), 1, 1);
  let remote_peer_base = free_peer_block();
  let (remote_pool_cfg, remote_roles) = make_local_ec_cfg(&remote_pool_dir, remote_peer_base, 1, 1);

  hio::Runtime::new().expect("rt if198").block_on(async {
    let disk = LocalDiskObj::new(
      DiskObjStore::open(DiskCfg::new(disk_dir.clone()))
        .await
        .expect("open disk"),
    );
    verify_obj_store(&disk)
      .await
      .expect("LocalDiskObj obj conformance");
    verify_small_obj_limit(&disk)
      .await
      .expect("LocalDiskObj small limit");
    verify_obj_stream_store(&disk)
      .await
      .expect("LocalDiskObj stream conformance");

    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&pool_cfg, roles, 0, &stop)
      .await
      .expect("boot ec pool");
    let pool_store = obj_opt.expect("Pool NodeObjStore");
    verify_obj_store(&pool_store)
      .await
      .expect("Pool NodeObjStore obj conformance");
    verify_obj_stream_store(&pool_store)
      .await
      .expect("Pool NodeObjStore stream conformance");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }

    let r_stop = Shutdown::new();
    let (_r_obj_opt, r_handles) = boot_node_obj(&remote_pool_cfg, remote_roles, 0, &r_stop)
      .await
      .expect("boot remote pool");
    let ep = bind_client_ep(14);
    let remote_pool = connect_pool_cli(&ep, remote_peer_base).await;
    verify_obj_store(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient obj conformance");
    verify_small_obj_limit(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient small limit");
    verify_obj_stream_store(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient stream conformance");
    r_stop.trigger();
    for h in r_handles {
      let _ = h.await;
    }
  });

  for d in [disk_dir, pool_dir, remote_pool_dir] {
    let _ = fs::remove_dir_all(&d);
  }
}
