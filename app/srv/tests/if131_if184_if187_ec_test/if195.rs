use core::time::Duration;
use std::fs;

use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use hio::{PlatDriver, Runtime};
use hio_rpc::RpcClient;

use crate::common::{
  ClusterPorts, bind_client_ep, bulk_peer, connect_pool_cli, make_3node_ec_cfgs, obj_addr,
  spawn_node_with_handoff, unique_dir, wait_all_ready,
};

pub(super) type ObjVerItem = (ObjKey, Vec<u8>, u64);

pub(super) async fn write_batch(cli: &PeerObjClient<PlatDriver>, prefix: &str) -> Vec<ObjVerItem> {
  let mut batch = Vec::with_capacity(20);
  for idx in 0..20_u8 {
    let key = ObjKey::parse(&format!("{prefix}/obj-{idx:02}")).expect("k");
    let payload = vec![idx.wrapping_mul(17).wrapping_add(3); 2048 + usize::from(idx) * 193];
    let meta = cli
      .put(&key, &payload, PutCond::if_absent())
      .await
      .expect("put on node A");
    batch.push((key, payload, meta.version));
  }
  batch
}

pub(super) async fn assert_all_match(
  cli: &PeerObjClient<PlatDriver>,
  label: &str,
  items: &[ObjVerItem],
) {
  for (key, expected, ver) in items {
    let got = cli
      .get(key)
      .await
      .map_err(|err| format!("{label} readback for {key:?}: {err}"))
      .expect("readback");
    assert_eq!(&got.data, expected, "{label} content mismatch for {key:?}");
    assert_eq!(
      got.meta.version, *ver,
      "{label} version mismatch for {key:?}"
    );
  }
}

fn verify_if195_3node_ec_cluster(tag: &str, ec_k: u8, ec_m: u8) -> (usize, usize) {
  let d1 = unique_dir(&format!("if195_{tag}_1"));
  let d2 = unique_dir(&format!("if195_{tag}_2"));
  let d3 = unique_dir(&format!("if195_{tag}_3"));
  let mut ports = ClusterPorts::<3>::alloc();
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], ports.peer_li, ports.admin_li, ec_k, ec_m);

  let (tx1, h1) = spawn_node_with_handoff(cfgs[0].clone(), ports.take_handoff(0));
  let (tx2, h2) = spawn_node_with_handoff(cfgs[1].clone(), ports.take_handoff(1));
  let (tx3, h3) = spawn_node_with_handoff(cfgs[2].clone(), ports.take_handoff(2));
  assert!(
    wait_all_ready(&ports.admin_li),
    "3 nodes ({ec_k}+{ec_m} EC) must become ready"
  );

  let rt = Runtime::new().expect("rt if195");
  let records: Vec<ObjVerItem> = rt.block_on(Box::pin(async {
    let ep = bind_client_ep(15);
    let (cli_a, cli_b, cli_c) = (
      connect_pool_cli(&ep, ports.peer_li[0]).await,
      connect_pool_cli(&ep, ports.peer_li[1]).await,
      connect_pool_cli(&ep, ports.peer_li[2]).await,
    );
    let items = write_batch(&cli_a, &format!("if195/{tag}")).await;
    assert_all_match(&cli_b, "node B", &items).await;
    assert_all_match(&cli_c, "node C", &items).await;
    items
  }));

  // Stop node A, taking its metadata replica and both EC drives offline.
  drop(tx1);
  h1.join().unwrap().unwrap();

  let degraded_writes = rt.block_on(Box::pin(async {
    let ep = bind_client_ep(16);
    let (cli_b, cli_c) = (
      connect_pool_cli(&ep, ports.peer_li[1]).await,
      connect_pool_cli(&ep, ports.peer_li[2]).await,
    );
    assert_all_match(&cli_b, "degraded node B", &records).await;
    assert_all_match(&cli_c, "degraded node C", &records).await;

    let mut written = 0_usize;
    for idx in 0..4_u8 {
      let kb = ObjKey::parse(&format!("if195/{tag}/degraded-b-{idx}")).expect("kb");
      let vb = vec![0xB0_u8.wrapping_add(idx); 3072 + usize::from(idx) * 257];
      let mb = cli_b
        .put(&kb, &vb, PutCond::if_absent())
        .await
        .expect("degraded write on B");
      let rc = cli_c.get(&kb).await.expect("cross-read on C");
      assert_eq!((rc.data, rc.meta.version), (vb, mb.version));

      let kc = ObjKey::parse(&format!("if195/{tag}/degraded-c-{idx}")).expect("kc");
      let vc = vec![0xC0_u8.wrapping_add(idx); 4096 + usize::from(idx) * 131];
      let mc = cli_c
        .put(&kc, &vc, PutCond::if_absent())
        .await
        .expect("degraded write on C");
      let rb = cli_b.get(&kc).await.expect("cross-read on B");
      assert_eq!((rb.data, rb.meta.version), (vc, mc.version));
      written += 2;
    }
    written
  }));

  drop((tx2, tx3));
  h2.join().unwrap().unwrap();
  h3.join().unwrap().unwrap();
  for d in [d1, d2, d3] {
    let _ = fs::remove_dir_all(&d);
  }
  (records.len(), degraded_writes)
}

#[test]
fn if195_three_node_shared_metadata_quorum_3plus3_and_4plus2() {
  assert_eq!(verify_if195_3node_ec_cluster("ec33", 3, 3), (20, 8));
  assert_eq!(verify_if195_3node_ec_cluster("ec42", 4, 2), (20, 8));
}

#[test]
fn if195_metadata_drive_wipe_then_primary_node_shutdown_keeps_3plus3_and_4plus2_100pct_alive() {
  for (tag, ec_k, ec_m) in [("wipe_ec33", 3_u8, 3_u8), ("wipe_ec42", 4_u8, 2_u8)] {
    let d1 = unique_dir(&format!("if195_{tag}_1"));
    let d2 = unique_dir(&format!("if195_{tag}_2"));
    let d3 = unique_dir(&format!("if195_{tag}_3"));
    let mut ports = ClusterPorts::<3>::alloc();
    let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], ports.peer_li, ports.admin_li, ec_k, ec_m);

    let (tx1, h1) = spawn_node_with_handoff(cfgs[0].clone(), ports.take_handoff(0));
    let (tx2, h2) = spawn_node_with_handoff(cfgs[1].clone(), ports.take_handoff(1));
    let (tx3, h3) = spawn_node_with_handoff(cfgs[2].clone(), ports.take_handoff(2));
    assert!(
      wait_all_ready(&ports.admin_li),
      "3 nodes ({ec_k}+{ec_m} EC) must become ready"
    );

    let rt = Runtime::new().expect("rt if195 wipe");
    let mut records: Vec<ObjVerItem> = rt.block_on(Box::pin(async {
      let ep = bind_client_ep(17);
      let (cli_a, cli_b, cli_c) = (
        connect_pool_cli(&ep, ports.peer_li[0]).await,
        connect_pool_cli(&ep, ports.peer_li[1]).await,
        connect_pool_cli(&ep, ports.peer_li[2]).await,
      );
      let mut items = Vec::with_capacity(12);
      for idx in 0..12_u8 {
        let key = ObjKey::parse(&format!("if195/{tag}/pre-{idx:02}")).expect("k");
        let payload =
          vec![idx.wrapping_mul(29).wrapping_add(7); 20 * 1024 + usize::from(idx) * 313];
        let meta = cli_a
          .put(&key, &payload, PutCond::if_absent())
          .await
          .expect("put A");
        items.push((key, payload, meta.version));
      }
      assert_all_match(&cli_b, "pre-wipe B", &items).await;
      assert_all_match(&cli_c, "pre-wipe C", &items).await;

      // A fresh pool places metadata on the lowest UUID, independent of mount order.
      let mount = cli_a.describe_drives().await.expect("node A drive table");
      assert!(mount.pool_ready);
      assert_eq!(mount.drive_li.len(), 2);
      assert_ne!(mount.drive_li[0].vol_uuid, mount.drive_li[1].vol_uuid);
      let replica = mount
        .drive_li
        .iter()
        .min_by_key(|d| d.vol_uuid)
        .expect("node A replica");
      assert_ne!(replica.vol_uuid, [0; 16]);
      let conn_a = ep
        .connect(obj_addr(ports.peer_li[0]))
        .await
        .expect("connect node A");
      let drive: PeerObjClient<PlatDriver> = bulk_peer(
        RpcClient::new(conn_a),
        replica.drive_id,
        Duration::from_secs(3),
      );
      for pfx in ["m/", "p"] {
        let page = drive
          .list_page(&ListPageReq::prefix(pfx, 512))
          .await
          .expect("list replica drive");
        assert!(!page.truncated, "incomplete list before wipe");
        assert!(
          !page.item_li.is_empty(),
          "node A replica must hold {pfx} keys before wipe"
        );
        for m in page.item_li {
          assert!(
            drive
              .delete(&m.key, DeleteCond::any())
              .await
              .expect("delete replica drive key")
          );
        }
      }

      // All three nodes must stay readable and writable with one replica and shard wiped.
      assert_all_match(&cli_a, "post-wipe A", &items).await;
      assert_all_match(&cli_b, "post-wipe B", &items).await;
      assert_all_match(&cli_c, "post-wipe C", &items).await;

      for idx in 0..4_u8 {
        let k = ObjKey::parse(&format!("if195/{tag}/wiped-{idx}")).expect("k");
        let v = vec![0xD0_u8.wrapping_add(idx); 20 * 1024 + usize::from(idx) * 197];
        let m = cli_b
          .put(&k, &v, PutCond::if_absent())
          .await
          .expect("put on B after wipe");
        assert_eq!(cli_a.get(&k).await.expect("read on A after wipe").data, v);
        assert_eq!(cli_c.get(&k).await.expect("read on C after wipe").data, v);
        items.push((k, v, m.version));
      }
      items
    }));

    // Phase 2: Shut down primary node A completely and verify B & C sustain 100% R/W + overwrite + delete.
    drop(tx1);
    h1.join().unwrap().unwrap();

    rt.block_on(Box::pin(async {
      let ep = bind_client_ep(18);
      let (cli_b, cli_c) = (
        connect_pool_cli(&ep, ports.peer_li[1]).await,
        connect_pool_cli(&ep, ports.peer_li[2]).await,
      );
      assert_all_match(&cli_b, "node-down B", &records).await;
      assert_all_match(&cli_c, "node-down C", &records).await;

      // Overwrite existing key via B, read via C.
      let (ref upd_key, _, upd_ver) = records[0];
      let upd_val = vec![0xE5_u8; 21 * 1024];
      let m_upd = cli_b
        .put(upd_key, &upd_val, PutCond::if_version(upd_ver))
        .await
        .expect("CAS overwrite on B");
      assert_eq!(
        cli_c
          .get(upd_key)
          .await
          .expect("read overwritten on C")
          .data,
        upd_val
      );
      records[0].1 = upd_val;
      records[0].2 = m_upd.version;

      // Delete one key via C, confirm gone on B.
      let del_key = records.pop().expect("pop").0;
      assert!(
        cli_c
          .delete(&del_key, DeleteCond::any())
          .await
          .expect("delete on C")
      );
      assert!(matches!(cli_b.get(&del_key).await, Err(ObjErr::NotFound)));

      // Fresh write on C, read + list on B.
      let k_new = ObjKey::parse(&format!("if195/{tag}/survive-final")).expect("kf");
      let v_new = vec![0x7A_u8; 24 * 1024];
      let _ = cli_c
        .put(&k_new, &v_new, PutCond::if_absent())
        .await
        .expect("write on C");
      assert_eq!(cli_b.get(&k_new).await.expect("read on B").data, v_new);
      let page = cli_b
        .list_page(&ListPageReq::prefix(&format!("if195/{tag}/"), 64))
        .await
        .expect("list B");
      assert_eq!(page.item_li.len(), records.len() + 1);
    }));

    drop((tx2, tx3));
    h2.join().unwrap().unwrap();
    h3.join().unwrap().unwrap();
    for d in [d1, d2, d3] {
      let _ = fs::remove_dir_all(&d);
    }
  }
}
