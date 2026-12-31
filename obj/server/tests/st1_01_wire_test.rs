//! Version boundaries for catalog reads and fencing across loopback RPC generations.

mod support;

use core::{cell::Cell, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  DescribeDrivesResp, DriveInfoMsg, M_DESCRIBE_DRIVES, M_FENCE_EPOCH, ObjPeerConn, ObjRpcHandler,
  POOL_DRIVE_ID, PeerObjClient, PoolSlotHandle, SVC_OBJ,
};
use anydb_spi_obj::{ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, MsgKind, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, encode_msg,
  send_err, write_frame,
};
use support::bulk_peer;

const V5_SERVICE: u32 = 0x10;
const VOLUME: [u8; 16] = [1; 16];
const LIMIT: Duration = Duration::from_secs(2);

fn endpoint(id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::from(([127, 0, 0, 1], 0)),
    PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
  )
  .unwrap()
}

#[derive(icode::Encode)]
struct V5Fence {
  drive_id: u16,
  scope: String,
  epoch: u64,
}

#[hio::test]
async fn legacy_fence_cannot_mutate_a_current_pool() {
  let pool = MemObjStore::new();
  let handler = ObjRpcHandler::new(pool.clone());
  let ep = endpoint(0);
  let addr = ep.local_addr().unwrap();
  let task = spawn_local(async move {
    let _ = RpcServer::new(ep).serve(handler).await;
  });
  let cli = endpoint(1);
  let conn = cli.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn.clone());
  let req = V5Fence {
    drive_id: POOL_DRIVE_ID,
    scope: "shard:47".into(),
    epoch: 2,
  };
  let result = rpc
    .unary::<_, u64>(V5_SERVICE, M_FENCE_EPOCH, &req, Some(LIMIT))
    .await;
  assert!(matches!(result, Err(RpcErr::Status { code: 404, .. })));
  let current: PeerObjClient<PlatDriver> = bulk_peer(conn, POOL_DRIVE_ID, LIMIT);
  assert_eq!(
    current.fence_epoch(&req.scope, Epoch(1)).await.unwrap(),
    Epoch(1)
  );
  assert!(matches!(
    pool.fence_epoch(&req.scope, Epoch(1)).await,
    Err(ObjErr::StaleEpoch { .. })
  ));
  task.cancel();
}

#[derive(Clone, Copy)]
enum Mode {
  Current,
  Legacy,
  StaleDescription,
}

#[derive(Clone)]
struct Peer {
  current: ObjRpcHandler<MemObjStore>,
  mode: Rc<Cell<Mode>>,
  legacy_calls: Rc<Cell<usize>>,
}

impl RpcHandler<PlatDriver> for Peer {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    match self.mode.get() {
      Mode::Legacy => {
        // Reproduce the v5 service gate, including a method shared by both versions.
        if first.service_id != V5_SERVICE {
          return send_err(
            &mut stream,
            first.service_id,
            first.method_id,
            404,
            "unknown service",
          )
          .await;
        }
        self.legacy_calls.set(self.legacy_calls.get() + 1);
        return send_err(
          &mut stream,
          first.service_id,
          first.method_id,
          400,
          "legacy dispatch",
        )
        .await;
      }
      Mode::StaleDescription if first.method_id == M_DESCRIBE_DRIVES => {
        let desc = DescribeDrivesResp {
          wire_ver: 5,
          pool_ready: true,
          drive_li: vec![DriveInfoMsg {
            drive_id: 0,
            vol_uuid: VOLUME,
          }],
        };
        return write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_OBJ,
            first.method_id,
            encode_msg(&desc)?,
          ),
          true,
        )
        .await;
      }
      _ => {}
    }
    self.current.handle(ctx, first, stream).await
  }
}

#[hio::test]
async fn initial_and_reconnected_clients_reject_a_legacy_peer() {
  let ep = endpoint(2);
  let addr = ep.local_addr().unwrap();
  let pool = PoolSlotHandle::new();
  pool.set_pool(MemObjStore::new());
  let drive = MemObjStore::new();
  let mode = Rc::new(Cell::new(Mode::Current));
  let legacy_calls = Rc::new(Cell::new(0));
  let peer = Peer {
    current: ObjRpcHandler::new_multi_with_pool_handle(vec![(drive.clone(), VOLUME)], pool)
      .unwrap(),
    mode: Rc::clone(&mode),
    legacy_calls: Rc::clone(&legacy_calls),
  };
  let task = spawn_local(async move {
    let _ = RpcServer::new(ep).serve(peer).await;
  });
  let cli = Rc::new(endpoint(3));
  let scan = ListPageReq::prefix("shard/47/", 1);
  let key = ObjKey::parse("shard/47/reject").unwrap();
  for reconnect in [false, true] {
    mode.set(Mode::Current);
    let conn = cli.connect(addr).await.unwrap();
    let shared = Rc::new(ObjPeerConn::new(
      Rc::clone(&cli),
      addr,
      RpcClient::new(conn.clone()),
    ));
    let pool: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_pool_reconnect(Rc::clone(&shared), LIMIT);
    let physical: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_reconnect(Rc::clone(&shared), VOLUME, LIMIT);
    if reconnect {
      assert!(pool.list_page(&scan).await.unwrap().item_li.is_empty());
      assert_eq!(
        physical.describe_drives().await.unwrap().drive_li[0].vol_uuid,
        VOLUME
      );
      conn.close().await;
      assert!(shared.needs_reconnect());
    }
    mode.set(Mode::Legacy);
    assert!(matches!(
      pool.list_page(&scan).await,
      Err(ObjErr::Protocol(_))
    ));
    assert_eq!(legacy_calls.get(), 0);
    mode.set(Mode::StaleDescription);
    assert!(matches!(
      physical.put(&key, b"reject", PutCond::if_absent()).await,
      Err(ObjErr::Protocol(_))
    ));
    assert_eq!(physical.remote_rpc_cnt(), 0);
    assert!(matches!(drive.head(&key).await, Err(ObjErr::NotFound)));
  }
  task.cancel();
}
