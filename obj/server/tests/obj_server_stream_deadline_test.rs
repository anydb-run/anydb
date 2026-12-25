use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjRpcServer, PeerObjClient, SVC_OBJ};
use anydb_spi_obj::{
  ChecksumAlg, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn put_stream_server_exits_on_stalled_client_deadline() {
  use std::rc::Rc;

  use anydb_obj_server::{M_PUT_STREAM, PutStreamInitMsg};
  use hio::time::sleep;
  use hio_rpc::{MsgKind, RpcFrame, encode_msg, read_frame, write_frame};

  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing.clone()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn);
  let mut stream = rpc.open_stream().unwrap();

  let key = ObjKey::parse("stall/server-drop").unwrap();
  let init_msg =
    PutStreamInitMsg::from_drive_args(0, &key, &PutCond::if_absent(), 4096, 4, ChecksumAlg::Crc32c);
  let payload = encode_msg(&init_msg).unwrap();
  write_frame(
    &mut stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, M_PUT_STREAM, payload).with_timeout_ms(Some(80)),
    false,
  )
  .await
  .unwrap();

  // Receive initial credit grant so server enters `handle_put_stream` read loop.
  let credit = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(credit.kind, MsgKind::StreamItem);
  assert_eq!(srv.metrics().inflight_streams, 1);

  // Stall client writes past deadline (80ms) without sending any chunks orFIN.
  sleep(Duration::from_millis(220)).await;
  assert_eq!(
    srv.metrics().inflight_streams,
    0,
    "server stream handler must release inflight slot on stalled client deadline"
  );
  match read_frame(&mut stream).await {
    Ok(Some(err_frame)) => assert_eq!(err_frame.kind, MsgKind::RespErr),
    Err(RpcErr::Canceled) => {}
    other => panic!("expected RespErr or Canceled stream reset on deadline, got {other:?}"),
  }
  assert!(matches!(backing.head(&key).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn get_stream_server_exits_on_stalled_client_deadline() {
  use std::rc::Rc;

  use anydb_obj_server::M_GET_STREAM;
  use hio::time::sleep;
  use hio_rpc::{MsgKind, RpcFrame, encode_msg, read_frame, write_frame};

  #[derive(icode::Encode)]
  struct WireGetInit {
    drive_id: u16,
    key: String,
    has_range: bool,
    off: u64,
    len: u32,
    chunk_byte: u32,
    max_inflight: u8,
  }

  let backing = MemObjStore::new();
  let key = ObjKey::parse("stall/get-server-drop").unwrap();
  backing
    .put(&key, &[0x5A_u8; 256], PutCond::if_absent())
    .await
    .unwrap();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 40)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 41)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn);
  let mut stream = rpc.open_stream().unwrap();

  let init = WireGetInit {
    drive_id: 0,
    key: key.as_str().to_owned(),
    has_range: false,
    off: 0,
    len: 0,
    chunk_byte: 64,
    max_inflight: 1,
  };
  write_frame(
    &mut stream,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_OBJ,
      M_GET_STREAM,
      encode_msg(&init).unwrap(),
    )
    .with_timeout_ms(Some(80)),
    false,
  )
  .await
  .unwrap();

  // Receive first chunk (exhausting window=1) so server parks awaiting credit.
  let chunk0 = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(chunk0.kind, MsgKind::StreamItem);
  assert_eq!(srv.metrics().inflight_streams, 1);

  // Stall client credit past server deadline (80ms).
  sleep(Duration::from_millis(220)).await;
  assert_eq!(
    srv.metrics().inflight_streams,
    0,
    "get_stream server handler must release inflight slot on stalled client credit"
  );
  match read_frame(&mut stream).await {
    Ok(Some(err_frame)) => assert_eq!(err_frame.kind, MsgKind::RespErr),
    Err(RpcErr::Canceled) => {}
    other => panic!("expected RespErr or Canceled stream reset on deadline, got {other:?}"),
  }
}

#[hio::test]
async fn streaming_client_times_out_on_stalled_server_and_invalidates_conn() {
  use std::{future::Future, rc::Rc, time::Instant};

  use anydb_obj_server::{M_PUT_STREAM, ObjPeerConn};
  use anydb_spi_obj::{ListPage, ObjData, ObjMeta, ObjResult};
  use hio::time::sleep;
  use hio_quic_plain::PlainStream;
  use hio_rpc::{
    CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, encode_msg, read_frame,
    write_frame,
  };

  #[derive(icode::Encode)]
  struct WireCredit {
    grant: u32,
  }

  #[derive(Clone)]
  struct StallPutHandler {
    grant_first_credit: bool,
  }

  impl RpcHandler<PlatDriver> for StallPutHandler {
    async fn handle(
      &self,
      _ctx: CallCtx,
      _first: RpcFrame,
      mut stream: PlainStream<PlatDriver>,
    ) -> RpcResult<()> {
      if self.grant_first_credit {
        let credit = encode_msg(&WireCredit { grant: 1 }).unwrap();
        let _ = write_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, M_PUT_STREAM, credit),
          false,
        )
        .await;
        // Read first PutChunkMsg so client reaches `while credit == 0` waiting for next credit.
        let _ = read_frame(&mut stream).await;
      }
      sleep(Duration::from_secs(5)).await;
      Ok(())
    }
  }

  #[derive(Clone)]
  struct StallAfterStreamStore {
    inner: MemObjStore,
    saw_stream_end: Rc<Cell<bool>>,
    stall_put_commit: bool,
    stall_get_mid: bool,
  }

  impl ObjStore for StallAfterStreamStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
      self.inner.delete(key).await
    }

    async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
      self.inner.delete_if_version(key, expected_version).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }
  }

  impl ObjStreamStore for StallAfterStreamStore {
    async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
    where
      F: FnMut() -> Fut,
      Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
    {
      if !self.stall_put_commit {
        return self.inner.put_stream(init, next_chunk).await;
      }
      while next_chunk().await?.is_some() {}
      self.saw_stream_end.set(true);
      sleep(Duration::from_secs(5)).await;
      Err(ObjErr::Backend("stalled".into()))
    }

    async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
    where
      F: FnMut(Vec<u8>) -> Fut,
      Fut: Future<Output = ObjResult<()>>,
    {
      if !self.stall_get_mid {
        return self.inner.get_stream(req, on_chunk).await;
      }
      on_chunk(vec![0x7E_u8; 64]).await?;
      sleep(Duration::from_secs(5)).await;
      Ok(64)
    }
  }

  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 50)).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
  );

  // 1) Stall awaiting initial credit + 2) stall awaiting mid-stream credit.
  for (route_id, grant_first_credit, chunk_cnt) in [(51_u8, false, 1_u8), (52_u8, true, 2_u8)] {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, route_id)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = RpcServer::new(ep);
    let _srv_task = spawn_local(async move {
      let _ = srv.serve(StallPutHandler { grant_first_credit }).await;
    });

    let peer_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr));
    let client: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), 0, Duration::from_millis(80));

    let sent = Cell::new(0_u8);
    let t0 = Instant::now();
    let err = client
      .put_stream(
        StreamPutInit {
          key: ObjKey::parse("stall/credit").unwrap(),
          cond: PutCond::if_absent(),
          chunk_byte: 64,
          max_inflight: 1,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let idx = sent.get();
          let out = if idx < chunk_cnt {
            sent.set(idx + 1);
            Some(vec![0xAB_u8; 64])
          } else {
            None
          };
          async move { Ok(out) }
        },
      )
      .await
      .unwrap_err();
    let elapsed = t0.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "put_stream stall (grant_first={grant_first_credit}) took {elapsed:?}"
    );
    assert!(
      matches!(err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
      "expected rpc timeout, got {err:?}"
    );
    assert!(peer_conn.needs_reconnect());
  }

  // 3) Stall awaiting final commit ack after StreamEnd.
  let saw_end = Rc::new(Cell::new(false));
  let commit_store = StallAfterStreamStore {
    inner: MemObjStore::new(),
    saw_stream_end: Rc::clone(&saw_end),
    stall_put_commit: true,
    stall_get_mid: false,
  };
  let ep_commit = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 53)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_commit = ep_commit.local_addr().unwrap();
  let srv_commit = ObjRpcServer::new(ep_commit, commit_store);
  let _commit_task = spawn_local(async move {
    let _ = srv_commit.serve().await;
  });

  let commit_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr_commit));
  let commit_cli: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&commit_conn), 0, Duration::from_millis(80));
  let sent_commit = Cell::new(0_u8);
  let t1 = Instant::now();
  let commit_err = commit_cli
    .put_stream(
      StreamPutInit {
        key: ObjKey::parse("stall/commit-ack").unwrap(),
        cond: PutCond::if_absent(),
        chunk_byte: 64,
        max_inflight: 2,
        checksum_alg: ChecksumAlg::Crc32c,
      },
      || {
        let idx = sent_commit.get();
        let out = if idx < 2 {
          sent_commit.set(idx + 1);
          Some(vec![0xCD_u8; 64])
        } else {
          None
        };
        async move { Ok(out) }
      },
    )
    .await
    .unwrap_err();
  let elapsed_commit = t1.elapsed();
  assert!(
    saw_end.get(),
    "client must have sent StreamEnd before stalling"
  );
  assert!(
    elapsed_commit < Duration::from_millis(500),
    "commit ack stall took {elapsed_commit:?}"
  );
  assert!(
    matches!(commit_err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
    "expected rpc timeout on commit ack stall, got {commit_err:?}"
  );
  assert!(commit_conn.needs_reconnect());

  // 4) Stall mid-transfer on M_GET_STREAM after chunk 0.
  let get_store = StallAfterStreamStore {
    inner: MemObjStore::new(),
    saw_stream_end: Rc::new(Cell::new(false)),
    stall_put_commit: false,
    stall_get_mid: true,
  };
  let ep_get = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 54)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_get = ep_get.local_addr().unwrap();
  let srv_get = ObjRpcServer::new(ep_get, get_store);
  let _get_task = spawn_local(async move {
    let _ = srv_get.serve().await;
  });

  let get_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr_get));
  let get_cli: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&get_conn), 0, Duration::from_millis(80));
  let got_chunks = Cell::new(0_u32);
  let t2 = Instant::now();
  let get_err = get_cli
    .get_stream(
      StreamGetReq {
        key: ObjKey::parse("stall/get-mid").unwrap(),
        range: None,
        chunk_byte: 64,
        max_inflight: 2,
      },
      |chunk| {
        assert_eq!(chunk, vec![0x7E_u8; 64]);
        got_chunks.set(got_chunks.get() + 1);
        async { Ok(()) }
      },
    )
    .await
    .unwrap_err();
  let elapsed_get = t2.elapsed();
  assert_eq!(got_chunks.get(), 1);
  assert!(
    elapsed_get < Duration::from_millis(500),
    "get_stream stall took {elapsed_get:?}"
  );
  assert!(
    matches!(get_err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
    "expected rpc timeout on get_stream stall, got {get_err:?}"
  );
  assert!(get_conn.needs_reconnect());
}
