use core::{iter::once, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  net::SocketAddr,
  thread,
};

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::{POOL_DRIVE_ID, PeerObjClient};
use anydb_obj_wal_rep::{ReplicaProbe, WriteVer, probe_replica};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore};
use anydb_srv::server::node_obj::decode_ec_pool_layout;
use hio::{PlatDriver, Runtime};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcClient;

use crate::{
  common::{
    ClusterPorts, bind_client_ep, bulk_peer, connect_pool_cli, is_healthz_ready,
    make_3node_ec_cfgs, obj_addr, spawn_node_with_handoff, unique_dir, wait_all_ready,
  },
  if195::{assert_all_match, write_batch},
};

type Uuid = [u8; 16];

#[derive(Debug, PartialEq, Eq)]
struct LayoutSnapshot {
  // Index by original directory, undoing the configured swap on each host.
  mount: [[Uuid; 2]; 3],
  replica: [Uuid; 3],
  ver: WriteVer,
  data: Vec<u8>,
  slot_bytes: BTreeSet<Vec<u8>>,
}

async fn snapshot(
  ep: &PlainEndpoint<PlatDriver>,
  peer_li: [SocketAddr; 3],
  mask: u8,
  ec_k: u8,
  ec_m: u8,
) -> LayoutSnapshot {
  let key = ObjKey::parse("sys/node/pool_layout").expect("layout key");
  let mkey = ObjKey::parse("m/sys/node/pool_layout").expect("layout slot key");
  let mut mount = [[[0; 16]; 2]; 3];
  let mut replica = [[0; 16]; 3];
  let mut vote = BTreeMap::new();
  let mut slot_bytes = BTreeSet::new();
  let timeout = Duration::from_secs(3);
  for (host, addr) in peer_li.into_iter().enumerate() {
    let rpc = RpcClient::new(ep.connect(obj_addr(addr)).await.expect("connect host"));
    let pool: PeerObjClient<PlatDriver> = bulk_peer(rpc.clone(), POOL_DRIVE_ID, timeout);
    let desc = pool.describe_drives().await.expect("mounted drives");
    assert!(desc.pool_ready);
    assert_eq!(desc.drive_li.len(), 2);
    let swap = usize::from((mask >> host) & 1);
    for d in &desc.drive_li {
      assert!(d.drive_id < 2, "unexpected slot on host {host}: {d:?}");
      assert_ne!(d.vol_uuid, [0; 16]);
      mount[host][usize::from(d.drive_id) ^ swap] = d.vol_uuid;
    }
    replica[host] = mount[host][0].min(mount[host][1]);
    assert_ne!(replica[host], [0; 16], "duplicate drive ID on host {host}");
    for d in desc.drive_li {
      let selected = d.vol_uuid == replica[host];
      let drive: PeerObjClient<PlatDriver> = bulk_peer(rpc.clone(), d.drive_id, timeout);
      assert!(matches!(drive.get(&key).await, Err(ObjErr::NotFound)));
      let probe = probe_replica(&drive, &key).await.expect("physical layout");
      if !selected {
        assert_eq!(probe, ReplicaProbe::Empty, "unexpected replica on {d:?}");
      } else if let ReplicaProbe::Committed { ver, data } = probe {
        *vote.entry((ver, data)).or_insert(0_usize) += 1;
        let slot_obj = drive.get(&mkey).await.expect("inline layout slot");
        slot_bytes.insert(slot_obj.data);
      }

      // Small PECL layout is inlined into m/sys/node/pool_layout; no d/ layout blob should exist.
      let page = drive
        .list_page(&ListPageReq::prefix("d/", 512))
        .await
        .expect("list blobs");
      assert!(!page.truncated, "incomplete layout history");
      for item in page.item_li {
        assert!(
          !item.key.as_str().ends_with("/sys/node/pool_layout"),
          "unexpected external layout blob on {d:?}: {}",
          item.key
        );
      }
    }
  }
  assert_eq!(slot_bytes.len(), 1);
  let ((ver, data), _) = vote
    .into_iter()
    .find(|(_, n)| *n >= 2)
    .expect("matching layout quorum");
  let mut layout = decode_ec_pool_layout(&data).expect("decode layout");
  assert_eq!((layout.ec_k, layout.ec_m), (ec_k, ec_m));
  let volume: BTreeSet<_> = mount.into_iter().flatten().collect();
  assert_eq!(volume.len(), 6, "six distinct volumes");
  layout.slots.sort_unstable();
  assert!(
    layout.slots.into_iter().eq(volume),
    "unexpected layout volumes"
  );
  LayoutSnapshot {
    mount,
    replica,
    ver,
    data,
    slot_bytes,
  }
}

fn assert_reorder_preserves_existing_objects(ec_k: u8, ec_m: u8) -> (usize, usize) {
  let dir_li = ["if220_a", "if220_b", "if220_c"].map(unique_dir);
  let mut ports = ClusterPorts::<3>::alloc();
  let cfg_li = make_3node_ec_cfgs(
    dir_li.each_ref().map(|d| d.as_path()),
    ports.peer_li,
    ports.admin_li,
    ec_k,
    ec_m,
  );
  let mut baseline = None;
  let mut batch = Vec::new();
  let mut verified_rounds = 0_usize;

  // Write exactly once. Test all swaps, ending with the original mount order.
  for (round, phase) in once(None).chain((0..8_u8).rev().map(Some)).enumerate() {
    let mask = phase.unwrap_or_default();
    // Rebind the stopped nodes' ports before every restart so no gap leaves them unowned.
    if round > 0 {
      for host in 0..3 {
        ports.rebind_handoff(host);
      }
    }
    let mut stop_li = Vec::with_capacity(3);
    let mut handle_li = Vec::with_capacity(3);
    for (host, mut cfg) in cfg_li.iter().cloned().enumerate() {
      if mask & (1 << host) != 0 {
        cfg.node.nvme_li.swap(0, 1);
      }
      let (tx, handle) = spawn_node_with_handoff(cfg, ports.take_handoff(host));
      stop_li.push(tx);
      handle_li.push(handle);
    }
    assert!(
      wait_all_ready(&ports.admin_li),
      "{ec_k}+{ec_m} mask={mask:03b} startup"
    );
    Runtime::new()
      .expect("client runtime")
      .block_on(Box::pin(async {
        let ep = bind_client_ep(15);
        if phase.is_none() {
          let cli = connect_pool_cli(&ep, ports.peer_li[0]).await;
          batch = write_batch(&cli, "if220").await;
          assert_eq!(batch.len(), 20);
        }
        let state = snapshot(&ep, ports.peer_li, mask, ec_k, ec_m).await;
        if let Some(original) = &baseline {
          assert_eq!(&state, original, "{ec_k}+{ec_m} mask={mask:03b}");
        } else {
          baseline = Some(state);
        }
        for (host, addr) in ports.peer_li.into_iter().enumerate() {
          let cli = connect_pool_cli(&ep, addr).await;
          let label = format!("{ec_k}+{ec_m} mask={mask:03b} host={host}");
          assert_all_match(&cli, &label, &batch).await;
        }
      }));
    verified_rounds += 1;
    drop(stop_li);
    for handle in handle_li {
      handle.join().expect("node thread").expect("node shutdown");
    }
  }
  // Simulate loss of the metadata slots only, leaving the volume UUIDs and
  // versioned layout blobs intact. A fresh start here would hide old data.
  let slot = ObjKey::parse("m/sys/node/pool_layout").expect("layout slot");
  let check_slots = |erase: bool| {
    Runtime::new()
      .expect("slot audit")
      .block_on(Box::pin(async {
        let mut erased = 0;
        for dir in &dir_li {
          for name in ["d0", "d1"] {
            let disk = DiskObjStore::open_dir(DiskCfg::new(dir.join(name).join("obj-core-0")))
              .await
              .expect("open test directory");
            if erase
              && disk
                .delete(&slot, DeleteCond::any())
                .await
                .expect("remove slot")
            {
              erased += 1;
            }
            assert!(matches!(disk.get(&slot).await, Err(ObjErr::NotFound)));
          }
        }
        if erase {
          assert!(erased >= 2);
        }
      }));
  };
  check_slots(true);
  // Rebind every node's ports again before the final startup-failure round.
  for host in 0..3 {
    ports.rebind_handoff(host);
  }
  let mut stops = Vec::with_capacity(3);
  let mut handles = Vec::with_capacity(3);
  for (host, cfg) in cfg_li.into_iter().enumerate() {
    let (tx, handle) = spawn_node_with_handoff(cfg, ports.take_handoff(host));
    stops.push(tx);
    handles.push(handle);
  }
  for _ in 0..1_400 {
    if handles.iter().all(|h| h.is_finished()) {
      break;
    }
    assert!(
      !ports.admin_li.iter().copied().any(is_healthz_ready),
      "missing layout appeared ready"
    );
    thread::sleep(Duration::from_millis(25));
  }
  let exited = handles.iter().all(|h| h.is_finished());
  drop(stops);
  assert!(exited, "missing layout must fail startup");
  for handle in handles {
    handle
      .join()
      .expect("startup thread")
      .expect_err("existing volumes require layout evidence");
  }
  check_slots(false);
  for dir in dir_li {
    fs::remove_dir_all(dir).expect("cleanup");
  }
  (verified_rounds, batch.len())
}

#[test]
fn if220_reorder_preserves_existing_objects() {
  assert_eq!(assert_reorder_preserves_existing_objects(3, 3), (9, 20));
}

#[test]
fn if220_reorder_4_2_preserves_existing_objects() {
  assert_eq!(assert_reorder_preserves_existing_objects(4, 2), (9, 20));
}
