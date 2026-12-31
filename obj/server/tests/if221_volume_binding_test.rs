//! Exercise physical volume binding through loopback RPC and independent memory stores.

use core::{
  cell::Cell,
  future::poll_fn,
  pin::pin,
  task::{Poll, Waker},
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  M_DESCRIBE_DRIVES, M_PUT, ObjPeerConn, ObjRpcHandler, PeerObjClient, PoolSlotHandle, SVC_OBJ,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_exec::{Either, join_all, select, timeout};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{CallCtx, RpcFrame, RpcHandler, RpcResult, RpcServer};

const A: [u8; 16] = [1; 16];
const B: [u8; 16] = [2; 16];
const LIMIT: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Signal {
  ready: Cell<bool>,
  waiter: Cell<Option<Waker>>,
}

impl Signal {
  fn fire(&self) {
    self.ready.set(true);
    if let Some(waker) = self.waiter.take() {
      waker.wake();
    }
  }

  async fn wait(&self) {
    poll_fn(|cx| {
      if self.ready.replace(false) {
        Poll::Ready(())
      } else {
        self.waiter.set(Some(cx.waker().clone()));
        Poll::Pending
      }
    })
    .await;
  }
}

struct OnExit<'a>(&'a Signal);

impl Drop for OnExit<'_> {
  fn drop(&mut self) {
    self.0.fire();
  }
}

#[derive(Default)]
struct Probe {
  describe_cnt: Cell<usize>,
  put_cnt: Cell<usize>,
  entered: Signal,
  release: Signal,
  finished: Signal,
}

#[derive(Clone)]
struct Handler {
  first: ObjRpcHandler<MemObjStore>,
  current: ObjRpcHandler<MemObjStore>,
  probe: Rc<Probe>,
}

impl RpcHandler<PlatDriver> for Handler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let p = &self.probe;
    match (first.service_id, first.method_id) {
      (SVC_OBJ, M_DESCRIBE_DRIVES) => {
        p.describe_cnt.set(p.describe_cnt.get() + 1);
        if p.describe_cnt.get() == 1 {
          // The old stream can be reset before its handler gets to reply.
          let _finish = OnExit(&p.finished);
          p.entered.fire();
          p.release.wait().await;
          return self.first.handle(ctx, first, stream).await;
        }
      }
      (SVC_OBJ, M_PUT) => p.put_cnt.set(p.put_cnt.get() + 1),
      _ => {}
    }
    self.current.handle(ctx, first, stream).await
  }
}

fn endpoint(id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::from(([127, 0, 0, 1], 0)),
    PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
  )
  .unwrap()
}

struct Peer {
  store_li: [MemObjStore; 2],
  probe: Rc<Probe>,
  conn: Rc<ObjPeerConn<PlatDriver>>,
  task: JoinHandle<()>,
}

impl Peer {
  fn new(uuid_li: [[u8; 16]; 2], swap_after_first: bool) -> Self {
    let store_li = [MemObjStore::new(), MemObjStore::new()];
    let drive_li = || store_li.iter().cloned().zip(uuid_li);
    let current =
      ObjRpcHandler::new_multi_with_pool_handle(drive_li().collect(), PoolSlotHandle::new())
        .unwrap();
    let first = if swap_after_first {
      ObjRpcHandler::new_multi_with_pool_handle(drive_li().rev().collect(), PoolSlotHandle::new())
        .unwrap()
    } else {
      current.clone()
    };
    let probe = Rc::new(Probe::default());
    let handler = Handler {
      first,
      current,
      probe: Rc::clone(&probe),
    };
    let ep = endpoint(0);
    let addr = ep.local_addr().unwrap();
    let srv = RpcServer::new(ep);
    let task = spawn_local(async move {
      let _ = srv.serve(handler).await;
    });
    Self {
      store_li,
      probe,
      conn: Rc::new(ObjPeerConn::disconnected(Rc::new(endpoint(1)), addr)),
      task,
    }
  }

  fn client(&self, uuid: [u8; 16]) -> PeerObjClient<PlatDriver> {
    PeerObjClient::remote_reconnect(Rc::clone(&self.conn), uuid, LIMIT)
  }
}

impl Drop for Peer {
  fn drop(&mut self) {
    self.task.cancel();
  }
}

#[hio::test]
async fn concurrent_volume_binding_shares_one_description() {
  const COUNT: usize = 16;
  let peer = Peer::new([B, A], false);
  let client_li = [peer.client(B), peer.client(A)];
  let p = &peer.probe;
  let mut batch = pin!(join_all((0..COUNT).map(|i| {
    let slot = i % 2;
    let client = &client_li[slot];
    async move {
      let key = ObjKey::parse(&format!("if221/{i}")).unwrap();
      client.put(&key, b"ok", PutCond::if_absent()).await.unwrap();
      (slot, key)
    }
  })));
  assert!(matches!(
    select(p.entered.wait(), &mut batch).await,
    Either::Left(())
  ));
  assert_eq!(p.describe_cnt.get(), 1);
  assert_eq!(p.put_cnt.get(), 0);
  p.release.fire();
  let result = timeout(LIMIT, batch).await.unwrap();
  assert_eq!(result.len(), COUNT);
  assert_eq!(p.put_cnt.get(), COUNT);
  assert_eq!(p.describe_cnt.get(), 1);
  for (slot, client) in client_li.iter().enumerate() {
    let desc = client.describe_drives().await.unwrap();
    assert_eq!(desc.drive_li[slot].vol_uuid, [B, A][slot]);
  }
  for (slot, key) in result {
    assert_eq!(client_li[slot].get(&key).await.unwrap().data, b"ok");
    assert_eq!(peer.store_li[slot].get(&key).await.unwrap().data, b"ok");
    assert!(matches!(
      peer.store_li[1 - slot].head(&key).await,
      Err(ObjErr::NotFound)
    ));
  }
  assert_eq!(p.describe_cnt.get(), 1);
}

#[hio::test]
async fn missing_or_duplicate_volume_rejects_before_put() {
  let key = ObjKey::parse("if221/reject").unwrap();
  for uuid_li in [[B, [3; 16]], [A, A]] {
    let peer = Peer::new(uuid_li, false);
    peer.probe.release.fire();
    let client = peer.client(A);
    let err = client
      .put(&key, b"reject", PutCond::if_absent())
      .await
      .unwrap_err();
    if uuid_li == [A, A] {
      assert!(matches!(err, ObjErr::Protocol(_)), "{err:?}");
    } else {
      assert!(matches!(err, ObjErr::Backend(_)), "{err:?}");
      assert_eq!(peer.client(B).drive_id(), Some(0));
    }
    assert_eq!(client.drive_id(), None);
    assert_eq!(client.remote_rpc_cnt(), 0);
    assert_eq!(peer.probe.describe_cnt.get(), 1);
    assert_eq!(peer.probe.put_cnt.get(), 0);
    for store in &peer.store_li {
      assert!(matches!(store.head(&key).await, Err(ObjErr::NotFound)));
    }
  }
}

#[hio::test]
async fn cancelled_description_wakes_waiter_and_cannot_restore_old_slot() {
  let peer = Peer::new([B, A], true);
  let p = &peer.probe;
  let client = peer.client(A);
  let key = ObjKey::parse("if221/rebound").unwrap();
  let mut waiter = pin!(join_all([client.put(&key, b"new", PutCond::if_absent())]));
  {
    let mut leader = pin!(client.put(&key, b"old", PutCond::if_absent()));
    assert!(matches!(
      select(p.entered.wait(), &mut leader).await,
      Either::Left(())
    ));
    // Register a separate readiness slot before dropping the flight leader.
    poll_fn(|cx| {
      assert!(waiter.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert_eq!(p.put_cnt.get(), 0);
  }
  timeout(LIMIT, waiter)
    .await
    .unwrap()
    .pop()
    .unwrap()
    .unwrap();
  assert_eq!(p.describe_cnt.get(), 2);
  assert_eq!(client.drive_id(), Some(1));
  p.release.fire();
  timeout(LIMIT, p.finished.wait()).await.unwrap();
  let after = ObjKey::parse("if221/after").unwrap();
  client
    .put(&after, b"new", PutCond::if_absent())
    .await
    .unwrap();
  for target in [&key, &after] {
    assert_eq!(peer.store_li[1].get(target).await.unwrap().data, b"new");
    assert!(matches!(
      peer.store_li[0].head(target).await,
      Err(ObjErr::NotFound)
    ));
  }
  assert_eq!(p.put_cnt.get(), 2);
  assert_eq!(p.describe_cnt.get(), 2);
}
