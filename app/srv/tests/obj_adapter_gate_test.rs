#[cfg(feature = "role-obj")]
use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use core::time::Duration;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_mock_obj::MemObjStore;
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_spi_obj::{
  ChecksumAlg, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_srv::server::obj_adapter::NodeObjStore;
#[cfg(feature = "role-obj")]
use anydb_srv::server::obj_adapter::{MutGate, NodeObjDrive};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio::{current_net_core, spawn_local};
#[cfg(feature = "role-obj")]
use hio::yield_now;
#[cfg(feature = "role-obj")]
use hio_chan::mpmc;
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
#[test]
fn mut_gate_fifo_and_cancelled_front_waiter_wakes_next() {
  hio::Runtime::new()
    .expect("create runtime")
    .block_on(async {
      let gate = MutGate::new();
      let g0 = gate.acquire().await;
      assert!(gate.is_locked());

      // Register `fut1` as the front waiter using a noop waker so we can drop it
      // after `g0` unlocks without racing the executor.
      let mut fut1 = Box::pin(gate.acquire());
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut1.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(gate.waiter_cnt(), 1);

      let order = Rc::new(RefCell::new(Vec::new()));
      let (done_tx, done_rx) = mpmc::one_async::<()>();

      let gate2 = gate.clone();
      let order2 = Rc::clone(&order);
      let h2 = spawn_local(async move {
        let _g2 = gate2.acquire().await;
        order2.borrow_mut().push(2_u8);
      });
      for _ in 0..8 {
        if gate.waiter_cnt() == 2 {
          break;
        }
        yield_now().await;
      }
      assert_eq!(gate.waiter_cnt(), 2);

      let gate3 = gate.clone();
      let order3 = Rc::clone(&order);
      let h3 = spawn_local(async move {
        let _g3 = gate3.acquire().await;
        order3.borrow_mut().push(3_u8);
      });
      for _ in 0..8 {
        if gate.waiter_cnt() == 3 {
          break;
        }
        yield_now().await;
      }
      assert_eq!(gate.waiter_cnt(), 3);

      let gate4 = gate.clone();
      let order4 = Rc::clone(&order);
      let h4 = spawn_local(async move {
        let _g4 = gate4.acquire().await;
        order4.borrow_mut().push(4_u8);
        let _ = done_tx.try_send(());
      });
      for _ in 0..8 {
        if gate.waiter_cnt() == 4 {
          break;
        }
        yield_now().await;
      }
      assert_eq!(gate.waiter_cnt(), 4);

      // Dropping `g0` unlocks the gate and wakes `fut1` (the front waiter).
      drop(g0);
      assert!(!gate.is_locked());

      // A new caller polling before `fut1` runs must NOT barge ahead of queued waiters.
      let mut fut_barge = pin!(gate.acquire());
      assert!(matches!(fut_barge.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(gate.waiter_cnt(), 5);

      // Cancel the front waiter `fut1`: `Drop` must pop it and wake task 2!
      drop(fut1);

      // Even after `fut1` is cancelled, `fut_barge` still must not barge ahead of task 2.
      assert!(matches!(fut_barge.as_mut().poll(&mut cx), Poll::Pending));

      // Tasks 2, 3, 4 must all complete in strict FIFO order without hanging.
      timeout(Duration::from_secs(1), done_rx.recv())
        .await
        .expect("remaining waiters must not deadlock after front waiter cancellation")
        .expect("done signal");
      let _ = h2.await;
      let _ = h3.await;
      let _ = h4.await;

      assert_eq!(*order.borrow(), vec![2, 3, 4]);

      // Now `fut_barge` is at the front of the unlocked queue and acquires cleanly.
      let gb = match fut_barge.as_mut().poll(&mut cx) {
        Poll::Ready(guard) => guard,
        Poll::Pending => panic!("barge future should now be at queue front"),
      };
      assert!(gate.is_locked());
      drop(gb);
      assert!(!gate.is_locked());
      assert_eq!(gate.waiter_cnt(), 0);

      // Also verify middle-waiter cancellation and timed-out waiter recovery.
      let g_hold = gate.acquire().await;
      let mut mid_a = Box::pin(gate.acquire());
      let mut mid_b = Box::pin(gate.acquire());
      let mut mid_c = Box::pin(gate.acquire());
      assert!(matches!(mid_a.as_mut().poll(&mut cx), Poll::Pending));
      assert!(matches!(mid_b.as_mut().poll(&mut cx), Poll::Pending));
      assert!(matches!(mid_c.as_mut().poll(&mut cx), Poll::Pending));
      assert_eq!(gate.waiter_cnt(), 3);
      drop(mid_b);
      assert_eq!(gate.waiter_cnt(), 2);

      let gate_tail = gate.clone();
      let tail_task = spawn_local(async move {
        let _g = gate_tail.acquire().await;
      });
      for _ in 0..8 {
        if gate.waiter_cnt() == 3 {
          break;
        }
        yield_now().await;
      }
      assert_eq!(gate.waiter_cnt(), 3);

      drop(g_hold);
      // Cancel both `mid_a` and `mid_c` before polling; `tail_task` must wake and finish.
      drop(mid_a);
      drop(mid_c);
      timeout(Duration::from_secs(1), tail_task)
        .await
        .expect("tail task must wake when earlier waiters cancel")
        .expect("tail join");
      assert!(!gate.is_locked());
      assert_eq!(gate.waiter_cnt(), 0);

      // Verify `timeout` cancelling a live queued `acquire()` leaves subsequent callers healthy.
      let g_live = gate.acquire().await;
      let gate_to = gate.clone();
      let to_task = spawn_local(async move {
        let res = timeout(Duration::from_millis(10), gate_to.acquire()).await;
        assert!(res.is_err(), "queued acquire must time out");
      });
      let gate_ok = gate.clone();
      let ok_task = spawn_local(async move {
        let _g = gate_ok.acquire().await;
      });
      sleep(Duration::from_millis(30)).await;
      to_task.await.expect("timeout task join");
      drop(g_live);
      timeout(Duration::from_secs(1), ok_task)
        .await
        .expect("next waiter must acquire after timed-out waiter")
        .expect("ok join");
      assert!(!gate.is_locked());
      assert_eq!(gate.waiter_cnt(), 0);
    });
}

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
#[test]
fn remote_peer_obj_client_and_node_store_reconnect_after_idle_timeout_and_close() {
  hio::Runtime::new()
    .expect("create runtime")
    .block_on(async {
      let backing = MemObjStore::new();
      let idle_cfg = PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_idle_timeout(Duration::from_millis(80));
      let srv_ep = PlainEndpoint::bind(current_net_core(), loopback(), idle_cfg)
        .expect("bind server ep");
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
      let srv2 = ObjRpcServer::new(srv_ep2, backing.clone());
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
          0,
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
        let srv3 = ObjRpcServer::new(srv_ep3, backing);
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
    });
}
