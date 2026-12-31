use core::time::Duration;
use std::{fs, rc::Rc};

use anydb_obj_server::{ObjPeerConn, POOL_DRIVE_ID, PeerObjClient};
use anydb_spi_obj::{
  ChecksumAlg, DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq,
  StreamPutInit,
};
use anydb_srv::{role::NvmeDeviceCfg, server::obj_adapter::NodeObjDrive};
use hio::{PlatDriver, Runtime};
use hio_rpc::RpcClient;

use crate::common::{
  NodePorts, assert_tcp_released, base_obj_cfg_with_admin, bind_client_ep, bulk_peer, obj_addr,
  spawn_node_with_handoff, unique_dir, wait_all_ready,
};

#[test]
fn if221_reconnect_preserves_physical_volume() {
  let dir = unique_dir("if221");
  let mut ports = NodePorts::alloc(true);
  let peer = ports.peer;
  let addr = obj_addr(peer);
  let mut cfg = base_obj_cfg_with_admin(&dir, ports.admin);
  let admin = cfg.admin_listen;
  cfg.node.peer_listen = Some(peer);
  for name in ["d0", "d1", "d2"] {
    let path = dir.join(name);
    fs::create_dir_all(&path).expect("drive directory");
    cfg.node.nvme_li.push(NvmeDeviceCfg {
      path,
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    });
  }
  let (stop, handle) = spawn_node_with_handoff(cfg.clone(), ports.take_handoff());
  assert!(
    wait_all_ready(&[admin]),
    "object server did not become ready"
  );
  let rt = Runtime::new().expect("client runtime");
  let old_key = ObjKey::parse("if221/before").expect("old key");
  let new_key = ObjKey::parse("if221/after").expect("new key");
  let timeout = Duration::from_secs(2);
  let (client, uuid) = rt.block_on(Box::pin(async {
    let ep = Rc::new(bind_client_ep(15));
    let rpc = RpcClient::new(ep.connect(addr).await.expect("connect"));
    let conn = Rc::new(ObjPeerConn::new(ep, addr, rpc));
    let desc = conn.mounted_drives(timeout).await.expect("original mounts");
    let slot = &desc.drive_li[1];
    assert_eq!(slot.drive_id, 1);
    let client = Rc::new(PeerObjClient::remote_reconnect(
      conn,
      slot.vol_uuid,
      timeout,
    ));
    NodeObjDrive::Remote(Rc::clone(&client))
      .put(&old_key, b"original", PutCond::if_absent())
      .await
      .expect("write original drive");
    (client, slot.vol_uuid)
  }));
  drop(stop);
  handle.join().expect("first thread").expect("first stop");

  // Keep the metadata drive fixed. Only the server restarts.
  cfg.node.nvme_li.swap(1, 2);
  // Rebind the node ports after the join so the restart window stays fully owned.
  ports.rebind_handoff();
  let (stop, handle) = spawn_node_with_handoff(cfg, ports.take_handoff());
  assert!(
    wait_all_ready(&[admin]),
    "restarted object server did not become ready"
  );
  rt.block_on(Box::pin(async {
    // Check the very first write after restart, without refreshing the old client.
    NodeObjDrive::Remote(Rc::clone(&client))
      .put(&new_key, b"after", PutCond::if_absent())
      .await
      .expect("write through pre-restart drive handle");
    let ep = bind_client_ep(16);
    let rpc = RpcClient::new(ep.connect(addr).await.expect("independent connection"));
    let probe: PeerObjClient<PlatDriver> = bulk_peer(rpc.clone(), POOL_DRIVE_ID, timeout);
    let desc = probe.describe_drives().await.expect("mounts after restart");
    let rebound = desc
      .drive_li
      .iter()
      .find(|d| d.vol_uuid == uuid)
      .expect("same volume");
    assert_eq!(rebound.drive_id, 2);
    assert_ne!(desc.drive_li[1].vol_uuid, uuid);
    let expected: PeerObjClient<PlatDriver> = bulk_peer(rpc.clone(), rebound.drive_id, timeout);
    let wrong: PeerObjClient<PlatDriver> = bulk_peer(rpc, 1, timeout);
    assert_eq!(
      expected.get(&old_key).await.expect("control").data,
      b"original"
    );
    assert!(matches!(wrong.get(&old_key).await, Err(ObjErr::NotFound)));
    assert_eq!(client.drive_id(), Some(rebound.drive_id));
    assert_eq!(
      expected.get(&new_key).await.expect("new value").data,
      b"after"
    );
    assert!(matches!(wrong.get(&new_key).await, Err(ObjErr::NotFound)));

    for round in 0..100_u8 {
      let key = ObjKey::parse(&format!("if221/item/{round}")).expect("item key");
      let data = vec![round; 1024];
      if round % 2 == 0 {
        client
          .put(&key, &data, PutCond::if_absent())
          .await
          .expect("put");
        assert_eq!(client.get(&key).await.expect("get").data, data);
      } else {
        let mut chunk = Some(data.clone());
        client
          .put_stream(
            StreamPutInit {
              key: key.clone(),
              cond: PutCond::if_absent(),
              chunk_byte: 1024,
              max_inflight: 2,
              checksum_alg: ChecksumAlg::Crc32c,
            },
            || {
              let next = chunk.take();
              async move { Ok(next) }
            },
          )
          .await
          .expect("stream put");
        let mut got = Vec::new();
        client
          .get_stream(
            StreamGetReq {
              key: key.clone(),
              range: None,
              chunk_byte: 1024,
              max_inflight: 2,
            },
            |chunk| {
              got.extend_from_slice(&chunk);
              async { Ok(()) }
            },
          )
          .await
          .expect("stream get");
        assert_eq!(got, data);
      }
      assert_eq!(expected.get(&key).await.expect("physical check").data, data);
      assert!(matches!(wrong.get(&key).await, Err(ObjErr::NotFound)));
      // A sentinel at the old slot also detects a misdirected delete.
      wrong
        .put(&key, b"guard", PutCond::if_absent())
        .await
        .expect("guard");
      assert!(
        client
          .delete(&key, DeleteCond::any())
          .await
          .expect("delete")
      );
      assert!(matches!(expected.get(&key).await, Err(ObjErr::NotFound)));
      assert_eq!(
        wrong.get(&key).await.expect("guard survived").data,
        b"guard"
      );
    }
  }));
  drop(stop);
  handle.join().expect("second thread").expect("second stop");
  assert_tcp_released(admin);
  fs::remove_dir_all(dir).expect("cleanup");
}
