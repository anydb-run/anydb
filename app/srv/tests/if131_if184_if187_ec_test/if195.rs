use core::time::Duration;
use std::{fs, thread::Builder as ThreadBuilder};

use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::server::run_generic_topology_until_unpinned;
use hio::PlatDriver;
use hio_chan::mpmc;
use hio_rpc::RpcClient;

use crate::common::{
  bind_client_ep, connect_pool_cli, free_peer_block, free_tcp_addr, make_3node_ec_cfgs, obj_addr,
  unique_dir, wait_all_ready,
};

type ObjVerItem = (ObjKey, Vec<u8>, u64);

async fn assert_all_match(cli: &PeerObjClient<PlatDriver>, label: &str, items: &[ObjVerItem]) {
  for (key, expected, ver) in items {
    let got = cli.get(key).await.expect("readback");
    assert_eq!(&got.data, expected, "{label} content mismatch for {key:?}");
    assert_eq!(
      got.meta.version, *ver,
      "{label} version mismatch for {key:?}"
    );
  }
}

fn verify_if195_3node_ec_cluster(tag: &str, ec_k: u8, ec_m: u8) {
  let d1 = unique_dir(&format!("if195_{tag}_1"));
  let d2 = unique_dir(&format!("if195_{tag}_2"));
  let d3 = unique_dir(&format!("if195_{tag}_3"));
  let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
  let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, ec_k, ec_m);

  let (tx1, rx1) = mpmc::null_async();
  let (tx2, rx2) = mpmc::null_async();
  let (tx3, rx3) = mpmc::null_async();
  let (c1, c2, c3) = (cfgs[0].clone(), cfgs[1].clone(), cfgs[2].clone());
  let h1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1, rx1))
    .unwrap();
  let h2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2, rx2))
    .unwrap();
  let h3 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c3, rx3))
    .unwrap();
  assert!(
    wait_all_ready(&admins),
    "3 nodes ({ec_k}+{ec_m} EC) must become ready"
  );

  let rt = hio::Runtime::new().expect("rt if195");
  let records: Vec<ObjVerItem> = rt.block_on(async {
    let ep = bind_client_ep(15);
    let (cli_a, cli_b, cli_c) = (
      connect_pool_cli(&ep, peers[0]).await,
      connect_pool_cli(&ep, peers[1]).await,
      connect_pool_cli(&ep, peers[2]).await,
    );
    let mut items = Vec::with_capacity(20);
    for idx in 0..20_u8 {
      let key = ObjKey::parse(&format!("if195/{tag}/obj-{idx:02}")).expect("k");
      let payload = vec![idx.wrapping_mul(17).wrapping_add(3); 2048 + usize::from(idx) * 193];
      let meta = cli_a
        .put(&key, &payload, PutCond::if_absent())
        .await
        .expect("put on node A");
      items.push((key, payload, meta.version));
    }
    assert_all_match(&cli_b, "node B", &items).await;
    assert_all_match(&cli_c, "node C", &items).await;
    items
  });

  // Stop Node A completely (taking its d0 metadata replica and both EC drives offline).
  drop(tx1);
  h1.join().unwrap().unwrap();

  rt.block_on(async {
    let ep = bind_client_ep(16);
    let (cli_b, cli_c) = (
      connect_pool_cli(&ep, peers[1]).await,
      connect_pool_cli(&ep, peers[2]).await,
    );
    assert_all_match(&cli_b, "degraded node B", &records).await;
    assert_all_match(&cli_c, "degraded node C", &records).await;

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
    }
  });

  drop((tx2, tx3));
  h2.join().unwrap().unwrap();
  h3.join().unwrap().unwrap();
  for d in [d1, d2, d3] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if195_three_node_shared_metadata_quorum_3plus3_and_4plus2() {
  verify_if195_3node_ec_cluster("ec33", 3, 3);
  verify_if195_3node_ec_cluster("ec42", 4, 2);
}

#[test]
fn if195_primary_drive0_wipe_then_primary_node_shutdown_keeps_3plus3_and_4plus2_100pct_alive() {
  for (tag, ec_k, ec_m) in [("d0_ec33", 3_u8, 3_u8), ("d0_ec42", 4_u8, 2_u8)] {
    let d1 = unique_dir(&format!("if195_{tag}_1"));
    let d2 = unique_dir(&format!("if195_{tag}_2"));
    let d3 = unique_dir(&format!("if195_{tag}_3"));
    let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
    let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
    let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, ec_k, ec_m);

    let (tx1, rx1) = mpmc::null_async();
    let (tx2, rx2) = mpmc::null_async();
    let (tx3, rx3) = mpmc::null_async();
    let (c1, c2, c3) = (cfgs[0].clone(), cfgs[1].clone(), cfgs[2].clone());
    let h1 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(c1, rx1))
      .unwrap();
    let h2 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(c2, rx2))
      .unwrap();
    let h3 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(c3, rx3))
      .unwrap();
    assert!(
      wait_all_ready(&admins),
      "3 nodes ({ec_k}+{ec_m} EC) must become ready"
    );

    let rt = hio::Runtime::new().expect("rt if195 drive0");
    let mut records: Vec<ObjVerItem> = rt.block_on(async {
      let ep = bind_client_ep(17);
      let (cli_a, cli_b, cli_c) = (
        connect_pool_cli(&ep, peers[0]).await,
        connect_pool_cli(&ep, peers[1]).await,
        connect_pool_cli(&ep, peers[2]).await,
      );
      let mut items = Vec::with_capacity(12);
      for idx in 0..12_u8 {
        let key = ObjKey::parse(&format!("if195/{tag}/pre-{idx:02}")).expect("k");
        let payload = vec![idx.wrapping_mul(29).wrapping_add(7); 4096 + usize::from(idx) * 313];
        let meta = cli_a
          .put(&key, &payload, PutCond::if_absent())
          .await
          .expect("put A");
        items.push((key, payload, meta.version));
      }
      assert_all_match(&cli_b, "pre-wipe B", &items).await;
      assert_all_match(&cli_c, "pre-wipe C", &items).await;

      // Phase 1: Wipe primary node A's drive 0 (metadata replica + EC shard 0).
      let conn_a = ep
        .connect(obj_addr(peers[0]))
        .await
        .expect("connect node A");
      let drive0_a: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_drive(RpcClient::new(conn_a), 0, Duration::from_secs(3));
      for pfx in ["m/", "p"] {
        let page = drive0_a
          .list_page(&ListPageReq::prefix(pfx, 512))
          .await
          .expect("list d0");
        assert!(
          !page.item_li.is_empty(),
          "node A drive 0 must hold {pfx} keys before wipe"
        );
        for m in page.item_li {
          let _ = drive0_a
            .delete(&m.key, DeleteCond::any())
            .await
            .expect("delete d0 key");
        }
      }

      // All 3 nodes must remain 100% readable and writable while node A's drive 0 is wiped.
      assert_all_match(&cli_a, "post-d0-wipe A", &items).await;
      assert_all_match(&cli_b, "post-d0-wipe B", &items).await;
      assert_all_match(&cli_c, "post-d0-wipe C", &items).await;

      for idx in 0..4_u8 {
        let k = ObjKey::parse(&format!("if195/{tag}/d0gone-{idx}")).expect("k");
        let v = vec![0xD0_u8.wrapping_add(idx); 3584 + usize::from(idx) * 197];
        let m = cli_b
          .put(&k, &v, PutCond::if_absent())
          .await
          .expect("put on B after d0 wipe");
        assert_eq!(
          cli_a.get(&k).await.expect("read on A after d0 wipe").data,
          v
        );
        assert_eq!(
          cli_c.get(&k).await.expect("read on C after d0 wipe").data,
          v
        );
        items.push((k, v, m.version));
      }
      items
    });

    // Phase 2: Shut down primary node A completely and verify B & C sustain 100% R/W + overwrite + delete.
    drop(tx1);
    h1.join().unwrap().unwrap();

    rt.block_on(async {
      let ep = bind_client_ep(18);
      let (cli_b, cli_c) = (
        connect_pool_cli(&ep, peers[1]).await,
        connect_pool_cli(&ep, peers[2]).await,
      );
      assert_all_match(&cli_b, "node-down B", &records).await;
      assert_all_match(&cli_c, "node-down C", &records).await;

      // Overwrite existing key via B, read via C.
      let (ref upd_key, _, upd_ver) = records[0];
      let upd_val = vec![0xE5_u8; 5120];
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
      let v_new = vec![0x7A_u8; 8192];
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
    });

    drop((tx2, tx3));
    h2.join().unwrap().unwrap();
    h3.join().unwrap().unwrap();
    for d in [d1, d2, d3] {
      let _ = fs::remove_dir_all(&d);
    }
  }
}
