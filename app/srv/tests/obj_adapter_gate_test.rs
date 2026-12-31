#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use core::time::Duration;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};
#[cfg(feature = "role-obj")]
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_mock_obj::MemObjStore;
#[cfg(feature = "role-obj")]
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
#[cfg(feature = "role-obj")]
use anydb_spi_obj::DeleteCond;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_spi_obj::{
  ChecksumAlg, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
#[cfg(feature = "role-obj")]
use anydb_spi_type::Epoch;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_srv::server::obj_adapter::NodeObjStore;
#[cfg(feature = "role-obj")]
use anydb_srv::server::obj_adapter::{LocalDiskObj, NodeObjDrive};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio::{current_net_core, spawn_local};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio_exec::sleep;
#[cfg(feature = "role-obj")]
use hio_exec::timeout;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio_rpc::RpcClient;

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[cfg(feature = "role-obj")]
struct CleanTempDir(PathBuf);

#[cfg(feature = "role-obj")]
impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(feature = "role-obj")]
fn disk_temp_dir(tag: &str) -> CleanTempDir {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  let dir = env::temp_dir().join(format!("anydb-obj-adapter-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp disk dir");
  CleanTempDir(dir)
}

#[cfg(feature = "role-obj")]
#[test]
fn local_disk_obj_serializes_concurrent_writes_and_survives_cancellation() {
  let dir = disk_temp_dir("shielded-mut");
  hio::Runtime::new()
    .expect("create runtime")
    .block_on(Box::pin(async {
      let cfg = DiskCfg {
        root: dir.0.clone(),
        block_byte: 4096,
        sync_policy: SyncPolicy::Buffered,
        checksum_alg: ChecksumAlg::Crc32c,
      };
      let disk = DiskObjStore::open(cfg.clone())
        .await
        .expect("open disk store");
      let store = LocalDiskObj::new(disk);

      // Issue concurrent puts, deletes, epoch fences, and a cancelled put_stream/put burst.
      let mut tasks = Vec::new();
      for i in 0_u32..16 {
        let s = store.clone();
        tasks.push(spawn_local(async move {
          let key = ObjKey::parse(&format!("obj/k-{i}")).expect("valid key");
          let payload = vec![u8::try_from(i).unwrap_or(0); 8192];
          s.put(&key, &payload, PutCond::if_absent()).await
        }));
      }
      // Drop a queued put future immediately after polling once via timeout(0),
      // and cancel a multi-chunk put_stream mid-flight.
      {
        let s = store.clone();
        let cancelled_key = ObjKey::parse("obj/cancelled").expect("cancelled key");
        let _ = timeout(
          Duration::ZERO,
          s.put(&cancelled_key, &vec![0x5Au8; 16384], PutCond::default()),
        )
        .await;
      }
      {
        let s = store.clone();
        let stream_key = ObjKey::parse("obj/streamed").expect("stream key");
        let step = RefCell::new(0_u8);
        let stream_res = s
          .put_stream(
            StreamPutInit {
              key: stream_key.clone(),
              cond: PutCond::if_absent(),
              chunk_byte: 1024,
              max_inflight: 2,
              checksum_alg: ChecksumAlg::Crc32c,
            },
            || {
              let mut n = step.borrow_mut();
              *n = n.saturating_add(1);
              let cur = *n;
              async move {
                if cur <= 2 {
                  Ok(Some(vec![cur; 1024]))
                } else {
                  Ok(None)
                }
              }
            },
          )
          .await
          .expect("stream put must acquire mutex cleanly after cancellation");
        assert_eq!(stream_res.size_byte, 2048);
      }

      for (i, task) in tasks.into_iter().enumerate() {
        let meta = task.await.expect("join put").expect("concurrent put");
        assert_eq!(meta.size_byte, 8192, "key {i} size");
      }

      let fence = store
        .fence_epoch("scope/a", Epoch::new(7))
        .await
        .expect("fence epoch");
      assert_eq!(fence.get(), 7);

      let del_key = ObjKey::parse("obj/k-0").expect("k0");
      assert!(
        store
          .delete(&del_key, DeleteCond::any())
          .await
          .expect("delete k0")
      );

      // Re-open the DiskObjStore from disk to confirm WAL and segment offsets stayed uncorrupted.
      drop(store);
      let reopened = DiskObjStore::open(cfg).await.expect("reopen disk store");
      for i in 1_u32..16 {
        let key = ObjKey::parse(&format!("obj/k-{i}")).expect("key");
        let got = reopened
          .get(&key)
          .await
          .expect("read back concurrent object");
        assert_eq!(got.data, vec![u8::try_from(i).unwrap_or(0); 8192]);
      }
      let streamed = reopened
        .get(&ObjKey::parse("obj/streamed").expect("stream key"))
        .await
        .expect("read streamed");
      assert_eq!(&streamed.data[..1024], &[1_u8; 1024]);
      assert_eq!(&streamed.data[1024..], &[2_u8; 1024]);
    }));
}

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
#[test]
fn remote_peer_obj_client_and_node_store_reconnect_after_idle_timeout_and_close() {
  hio::Runtime::new()
    .expect("create runtime")
    .block_on(Box::pin(async {
      let backing = MemObjStore::new();
      let idle_cfg = PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_idle_timeout(Duration::from_millis(80));
      let srv_ep =
        PlainEndpoint::bind(current_net_core(), loopback(), idle_cfg).expect("bind server ep");
      let addr = srv_ep.local_addr().expect("server addr");
      let srv = ObjRpcServer::new(srv_ep, backing.clone());
      let srv_task = spawn_local(async move {
        let _ = srv.serve().await;
      });

      let cli_cfg = PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_idle_timeout(Duration::from_millis(80));
      let cli_ep = Rc::new(
        PlainEndpoint::bind(current_net_core(), loopback(), cli_cfg).expect("bind client ep"),
      );
      let conn = cli_ep.connect(addr).await.expect("initial connect");
      let peer_conn = Rc::new(ObjPeerConn::new(
        Rc::clone(&cli_ep),
        addr,
        RpcClient::new(conn),
      ));

      let store = NodeObjStore::Remote(Rc::new(PeerObjClient::remote_pool_reconnect(
        Rc::clone(&peer_conn),
        Duration::from_secs(2),
      )));

      let k1 = ObjKey::parse("reconnect/k1").expect("k1");
      let k2 = ObjKey::parse("reconnect/k2").expect("k2");
      let k3 = ObjKey::parse("reconnect/k3").expect("k3");

      store
        .put(&k1, b"before-idle-timeout", PutCond::if_absent())
        .await
        .expect("initial put");
      assert_eq!(
        store.get(&k1).await.expect("initial get").data,
        b"before-idle-timeout"
      );

      // Wait past the 80ms QUIC idle timeout so the cached RpcClient becomes closed.
      sleep(Duration::from_millis(220)).await;
      assert!(
        peer_conn.needs_reconnect(),
        "idle connection must report closed/needs_reconnect"
      );

      // Subsequent unary and streaming calls must automatically reconnect and succeed.
      store
        .put(&k2, b"after-idle-timeout", PutCond::if_absent())
        .await
        .expect("put after idle timeout must reconnect");
      assert_eq!(
        store.get(&k1).await.expect("get k1 after reconnect").data,
        b"before-idle-timeout"
      );
      assert_eq!(
        store.get(&k2).await.expect("get k2 after reconnect").data,
        b"after-idle-timeout"
      );

      // Let the connection idle-expire a second time and verify streaming reconnects too.
      sleep(Duration::from_millis(220)).await;
      assert!(peer_conn.needs_reconnect());
      let sk = ObjKey::parse("reconnect/stream").expect("sk");
      let sent = RefCell::new(false);
      store
        .put_stream(
          StreamPutInit {
            key: sk.clone(),
            cond: PutCond::if_absent(),
            chunk_byte: 1024,
            max_inflight: 2,
            checksum_alg: ChecksumAlg::Crc32c,
          },
          || {
            let done = *sent.borrow();
            *sent.borrow_mut() = true;
            async move {
              if done {
                Ok(None)
              } else {
                Ok(Some(vec![0xAB_u8; 512]))
              }
            }
          },
        )
        .await
        .expect("put_stream after idle timeout must reconnect");

      let got_stream = Rc::new(RefCell::new(Vec::new()));
      let got_ref = Rc::clone(&got_stream);
      let n = store
        .get_stream(
          StreamGetReq {
            key: sk,
            range: None,
            chunk_byte: 1024,
            max_inflight: 2,
          },
          move |chunk| {
            got_ref.borrow_mut().extend_from_slice(&chunk);
            async { Ok(()) }
          },
        )
        .await
        .expect("get_stream after reconnect");
      assert_eq!(n, 512);
      assert_eq!(*got_stream.borrow(), vec![0xAB_u8; 512]);

      // Abort the server (simulating peer restart) and bind a new server on the same addr.
      srv_task.abort();
      let restart_cfg = PlainCfg::new(DcidRoute::new(0, 2))
        .with_mode(PlainMode::Crc32c)
        .with_idle_timeout(Duration::from_millis(80));
      let srv_ep2 = {
        let mut bound = None;
        for _ in 0..30 {
          if let Ok(ep) = PlainEndpoint::bind(current_net_core(), addr, restart_cfg) {
            bound = Some(ep);
            break;
          }
          sleep(Duration::from_millis(20)).await;
        }
        bound.expect("rebind server on same addr")
      };
      let pool = anydb_obj_server::PoolSlotHandle::new();
      pool.set_pool(backing.clone());
      let srv2 =
        ObjRpcServer::new_multi_with_pool_handle(srv_ep2, vec![(backing.clone(), [7; 16])], pool)
          .expect("identified volume");
      let srv_task2 = spawn_local(async move {
        let _ = srv2.serve().await;
      });

      store
        .put(&k3, b"after-server-restart", PutCond::if_absent())
        .await
        .expect("put after server restart must reconnect");
      assert_eq!(
        store.get(&k3).await.expect("get after server restart").data,
        b"after-server-restart"
      );

      #[cfg(feature = "role-obj")]
      {
        // Verify NodeObjDrive::Remote also reconnects transparently after a closed link.
        let cli2 = Rc::new(PeerObjClient::remote_reconnect(
          Rc::clone(&peer_conn),
          [7; 16],
          Duration::from_secs(2),
        ));
        let drive = NodeObjDrive::Remote(cli2);
        let kd = ObjKey::parse("reconnect/drive").expect("kd");
        drive
          .put(&kd, b"drive-before", PutCond::if_absent())
          .await
          .expect("drive put");

        srv_task2.abort();
        let restart_cfg2 = PlainCfg::new(DcidRoute::new(0, 3))
          .with_mode(PlainMode::Crc32c)
          .with_idle_timeout(Duration::from_millis(80));
        let srv_ep3 = {
          let mut bound = None;
          for _ in 0..30 {
            if let Ok(ep) = PlainEndpoint::bind(current_net_core(), addr, restart_cfg2) {
              bound = Some(ep);
              break;
            }
            sleep(Duration::from_millis(20)).await;
          }
          bound.expect("rebind server for drive test")
        };
        let pool = anydb_obj_server::PoolSlotHandle::new();
        pool.set_pool(backing.clone());
        let srv3 =
          ObjRpcServer::new_multi_with_pool_handle(srv_ep3, vec![(backing.clone(), [7; 16])], pool)
            .expect("identified volume");
        let srv_task3 = spawn_local(async move {
          let _ = srv3.serve().await;
        });

        assert_eq!(
          drive.get(&kd).await.expect("drive get after restart").data,
          b"drive-before"
        );
        srv_task3.abort();
      }
      #[cfg(not(feature = "role-obj"))]
      {
        srv_task2.abort();
      }
    }));
}
