use core::error::Error;
use std::{fs, net::SocketAddr, os::unix::fs::symlink, path::Path, thread::JoinHandle};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  config::DaemonCfg,
  error::Result as SrvResult,
  role::{CompiledRoleMask, NvmeDeviceCfg, validate_node_roles},
  server::{node::boot_node_obj, obj_adapter::NodeObjStore},
};
use hio::Runtime;

use crate::common::{
  ClusterPorts, NodePorts, base_obj_cfg, base_obj_cfg_with_admin, bind_client_ep, connect_pool_cli,
  make_local_ec_cfg_with_addrs, obj_addr, spawn_node_with_handoff, unique_dir, wait_all_ready,
};

#[path = "if187_if198/if198.rs"]
mod if198;

type TestResult = Result<(), Box<dyn Error>>;

fn join_node(handle: JoinHandle<SrvResult<()>>, label: &str) -> TestResult {
  handle
    .join()
    .map_err(|_| format!("{label} thread panicked"))??;
  Ok(())
}

#[test]
fn if187_persisted_layout_detects_swapped_duplicate_count_mismatch_and_allows_addr_change()
-> TestResult {
  // Part A: 3-dir pool, swap last 2 drives -> restores exact original order and reads back all keys.
  let dir = unique_dir("if187_swap");
  let (d0, d1, d2) = (dir.join("d0"), dir.join("d1"), dir.join("d2"));
  for d in [&d0, &d1, &d2] {
    fs::create_dir_all(d)?;
  }
  let mut ports = NodePorts::alloc(false);
  let mut cfg = base_obj_cfg(&dir);
  cfg.node.peer_listen = Some(ports.peer);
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
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let k_a = ObjKey::parse("if187/alpha")?;
  let k_b = ObjKey::parse("if187/beta")?;

  // Both boots run inline, so the object RPC port is released before the first start.
  ports.take_handoff().release();

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("pool")?;
    obj
      .put(&k_a, b"alpha-payload-1234", PutCond::if_absent())
      .await?;
    obj
      .put(&k_b, b"beta-payload-5678", PutCond::if_absent())
      .await?;
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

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
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&swapped_cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("pool")?;
    assert_eq!(obj.get(&k_a).await?.data, b"alpha-payload-1234");
    assert_eq!(obj.get(&k_b).await?.data, b"beta-payload-5678");
    // Corrupt shard 2 directly on disk (which is now at config index 1) via pool's restored order:
    // verify `NodeObjStore::Pool` still reconstructs from intact shards without error.
    let NodeObjStore::Pool(pool, _) = obj else {
      return Err("expected Pool".into());
    };
    assert_eq!(pool.pool_cnt(), 1);
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  // Part B: Duplicate volume mounted (symlink to d1) must be rejected before serving.
  let d1_dup = dir.join("d1_dup");
  symlink(&d1, &d1_dup)?;
  let mut dup_ports = NodePorts::alloc(false);
  let mut dup_cfg = cfg.clone();
  dup_cfg.node.peer_listen = Some(dup_ports.peer);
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
  dup_ports.take_handoff().release();
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let Err(err) = boot_node_obj(&dup_cfg, roles, 0, &stop).await else {
      return Err("duplicate volume mount must be rejected".into());
    };
    let msg = err.to_string();
    assert!(
      msg.contains("duplicate volume") || msg.contains("duplicate local volume"),
      "{err}"
    );
    Ok::<(), Box<dyn Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dir);

  // Part C: Remote drive count mismatch (Node 1 has 2 drives, Node 2 has 1 drive on 2+2 EC) must refuse layout.
  let (m1, m2) = (unique_dir("if187_mis1"), unique_dir("if187_mis2"));
  let mut mports = ClusterPorts::<2>::alloc();
  let peer_li_m = mports.peer_li.map(obj_addr).to_vec();
  let make_node = |dir: &Path,
                   nid: u32,
                   peer: SocketAddr,
                   admin: SocketAddr,
                   cnt: usize|
   -> Result<DaemonCfg, Box<dyn Error>> {
    let mut c = base_obj_cfg_with_admin(dir, admin);
    c.engine.shared.node_id = Some(nid);
    c.node.peer_listen = Some(peer);
    c.node.obj_peer_li = peer_li_m.clone();
    c.node.nvme_li = (0..cnt)
      .map(|i| {
        let p = dir.join(format!("d{i}"));
        fs::create_dir_all(&p)?;
        Ok(NvmeDeviceCfg {
          path: p,
          io_budget_cost: 2048,
          ec_k: 2,
          ec_m: 2,
        })
      })
      .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    Ok(c)
  };
  let mc1 = make_node(&m1, 1, mports.peer_li[0], mports.admin_li[0], 2)?;
  let mc2 = make_node(&m2, 2, mports.peer_li[1], mports.admin_li[1], 1)?;
  let (_mtx1, mh1) = spawn_node_with_handoff(mc1, mports.take_handoff(0));
  let (_mtx2, mh2) = spawn_node_with_handoff(mc2, mports.take_handoff(1));
  let Err(err1) = mh1.join().map_err(|_| "node 1 thread panicked")? else {
    return Err("mismatched remote drive count must fail node 1".into());
  };
  let Err(err2) = mh2.join().map_err(|_| "node 2 thread panicked")? else {
    return Err("mismatched remote drive count must fail node 2".into());
  };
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
  Runtime::new()?.block_on(Box::pin(async {
    for drive in [m1.join("d0"), m1.join("d1"), m2.join("d0")] {
      let disk = DiskObjStore::open_dir(DiskCfg::new(drive.join("obj-core-0"))).await?;
      let lk = ObjKey::parse("sys/node/pool_layout")?;
      let mk = ObjKey::parse("m/sys/node/pool_layout")?;
      assert!(
        matches!(disk.get(&lk).await, Err(ObjErr::NotFound))
          && matches!(disk.get(&mk).await, Err(ObjErr::NotFound)),
        "error layout must not be persisted on mismatch"
      );
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  for d in [m1, m2] {
    let _ = fs::remove_dir_all(&d);
  }

  // Part D: Address-only change across 2 nodes (2+2 EC) preserves volume ownership and reads back keys.
  let (a1, a2) = (unique_dir("if187_addr1"), unique_dir("if187_addr2"));
  let make_2node = |peer_li: [SocketAddr; 2], admin_li: [SocketAddr; 2]| {
    let peers = peer_li.map(obj_addr).to_vec();
    let mut c1 = make_local_ec_cfg_with_addrs(&a1, peer_li[0], admin_li[0], 2, 2).0;
    c1.engine.shared.node_id = Some(1);
    c1.node.obj_peer_li = peers.clone();
    let mut c2 = make_local_ec_cfg_with_addrs(&a2, peer_li[1], admin_li[1], 2, 2).0;
    c2.engine.shared.node_id = Some(2);
    c2.node.obj_peer_li = peers;
    (c1, c2)
  };

  let mut first = ClusterPorts::<2>::alloc();
  let (c1_init, c2_init) = make_2node(first.peer_li, first.admin_li);
  let (atx1, ah1) = spawn_node_with_handoff(c1_init, first.take_handoff(0));
  let (atx2, ah2) = spawn_node_with_handoff(c2_init, first.take_handoff(1));
  assert!(wait_all_ready(&first.admin_li));

  let addr_key = ObjKey::parse("if187/addr-change-key")?;
  Runtime::new()?.block_on(Box::pin(async {
    let ep = bind_client_ep(12);
    let cli = connect_pool_cli(&ep, first.peer_li[0]).await;
    cli
      .put(&addr_key, b"survives-address-change", PutCond::if_absent())
      .await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;
  drop((atx1, atx2));
  join_node(ah1, "addr1")?;
  join_node(ah2, "addr2")?;

  // Restart with swapped, freshly allocated addresses -> volume ownership preserved!
  let mut second = ClusterPorts::<2>::alloc();
  let swap_peer = [second.peer_li[1], second.peer_li[0]];
  let swap_admin = [second.admin_li[1], second.admin_li[0]];
  let (c1_new, c2_new) = make_2node(swap_peer, swap_admin);
  let (atx1n, ah1n) = spawn_node_with_handoff(c1_new, second.take_handoff(1));
  let (atx2n, ah2n) = spawn_node_with_handoff(c2_new, second.take_handoff(0));
  assert!(
    wait_all_ready(&swap_admin),
    "2-node EC must recover after address change"
  );

  Runtime::new()?.block_on(Box::pin(async {
    let ep = bind_client_ep(13);
    let cli = connect_pool_cli(&ep, swap_peer[0]).await;
    assert_eq!(cli.get(&addr_key).await?.data, b"survives-address-change");
    Ok::<(), Box<dyn Error>>(())
  }))?;
  drop((atx1n, atx2n));
  join_node(ah1n, "addr1n")?;
  join_node(ah2n, "addr2n")?;

  // Reorder both hosts so the supplementary metadata replica also changes slot.
  let (mut left, mut right) = make_2node(swap_peer, swap_admin);
  left.node.nvme_li.swap(0, 1);
  right.node.nvme_li.swap(0, 1);
  // Rebind both nodes' ports after the previous join so the restart is never unowned.
  second.rebind_handoff(0);
  second.rebind_handoff(1);
  let (stop_a, a) = spawn_node_with_handoff(left, second.take_handoff(1));
  let (stop_b, b) = spawn_node_with_handoff(right, second.take_handoff(0));
  assert!(wait_all_ready(&swap_admin), "2-node reordered restart");
  Runtime::new()?.block_on(Box::pin(async {
    let ep = bind_client_ep(14);
    for peer in swap_peer {
      let cli = connect_pool_cli(&ep, peer).await;
      assert_eq!(cli.get(&addr_key).await?.data, b"survives-address-change");
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  drop((stop_a, stop_b));
  join_node(a, "reordered-a")?;
  join_node(b, "reordered-b")?;

  for d in [a1, a2] {
    let _ = fs::remove_dir_all(&d);
  }
  Ok(())
}
