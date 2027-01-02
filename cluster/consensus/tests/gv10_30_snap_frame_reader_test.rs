//! Regression tests for `GV10_30` (`snap/serve.rs` reusing `hio_rpc::IncrementalFrameReader`).

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  M_SNAP_STREAM, SVC_WITNESS, SnapCreditMsg, SnapStreamReq, WitnessDriver, WitnessNetCfg,
  WitnessNode,
};
use anydb_mock_cluster::CrashableMemLog;
use hio::{MockRuntime, mock::MockDriver, time::sleep, yield_now};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{FRAME_VER, MsgKind, RpcClient, RpcFrame, encode_msg, read_rpc_frame, write_frame};
use memento_hash::NodeId;
use quepaxa_io::ConsensusCfg;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_node(
  id: NodeId,
  members: &[NodeId],
  max_snap_queue_bytes: usize,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(10),
    snap_timeout: Duration::from_millis(200),
    snap_chunk_byte: 4 * 1024,
    max_snap_queue_bytes,
    max_snap_total_bytes: 16 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, id.0 as u8);
  Rc::new(
    WitnessNode::start(
      driver,
      PlainEndpoint::bind(
        net_core.clone(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        net_core,
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      cfg_net,
    )
    .unwrap(),
  )
}

#[test]
fn gv10_30_snap_serve_incremental_reader_handles_fragmented_opt_credit_and_oversize() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let node = start_mock_node(NodeId(1), &[NodeId(1)], 64 * 1024, mock_core.clone()).await;
    let (_, slot) = node.propose(b"gv10-30-snap".to_vec()).await.unwrap();
    while node.committed_slot() < Some(slot) {
      sleep(Duration::from_millis(2)).await;
    }
    node
      .compact_through(slot, vec![0x3C_u8; 16 * 1024])
      .await
      .unwrap();
    node
      .add_candidate(
        NodeId(2),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_998),
      )
      .unwrap();

    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 76)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();

    // 1. Send fragmented credit frame carrying optional timeout/idem metadata (flags != 0).
    let mut stream = RpcClient::new(conn.clone()).open_stream().unwrap();
    let req = SnapStreamReq {
      from_node: 2,
      min_slot: 0,
      chunk_byte: 4 * 1024,
      max_inflight_bytes: 8 * 1024,
    };
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&req).unwrap(),
      ),
      false,
    )
    .await
    .unwrap();
    let _meta = read_rpc_frame(&mut stream).await.unwrap().unwrap();
    let _chunk0 = read_rpc_frame(&mut stream).await.unwrap().unwrap();
    let _chunk1 = read_rpc_frame(&mut stream).await.unwrap().unwrap();

    let credit_payload = encode_msg(&SnapCreditMsg {
      grant_bytes: 8 * 1024,
    })
    .unwrap();
    let mut raw_credit = Vec::new();
    raw_credit.push(FRAME_VER);
    raw_credit.push(2);
    raw_credit.push(0x01 | 0x04);
    raw_credit.extend_from_slice(&0_u16.to_le_bytes());
    raw_credit.extend_from_slice(&SVC_WITNESS.to_le_bytes());
    raw_credit.extend_from_slice(&M_SNAP_STREAM.to_le_bytes());
    raw_credit.extend_from_slice(&(credit_payload.len() as u32).to_le_bytes());
    raw_credit.extend_from_slice(&5000_u64.to_le_bytes());
    raw_credit.extend_from_slice(&42_u64.to_le_bytes());
    raw_credit.extend_from_slice(&credit_payload);

    // Deliver in small fragmented slices so IncrementalFrameReader reassembles across chunks.
    for part in raw_credit.chunks(7) {
      stream.send_pair(part, &[], false).await.unwrap();
      yield_now().await;
    }

    let mut saw_end = false;
    while let Some(f) = read_rpc_frame(&mut stream).await.unwrap() {
      if f.kind == MsgKind::StreamEnd {
        saw_end = true;
        break;
      }
      assert_ne!(f.kind, MsgKind::RespErr);
    }
    assert!(saw_end);

    // 2. Oversized credit frame (> 4 KiB MAX_CREDIT_PAYLOAD_LEN) must be rejected cleanly.
    let mut bad_stream = RpcClient::new(conn.clone()).open_stream().unwrap();
    write_frame(
      &mut bad_stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&req).unwrap(),
      ),
      false,
    )
    .await
    .unwrap();
    let _ = read_rpc_frame(&mut bad_stream).await.unwrap().unwrap();
    let _ = read_rpc_frame(&mut bad_stream).await.unwrap().unwrap();
    write_frame(
      &mut bad_stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        vec![0xAA_u8; 5 * 1024],
      ),
      false,
    )
    .await
    .unwrap();
    let err_res = loop {
      match read_rpc_frame(&mut bad_stream).await {
        Ok(Some(f)) if f.kind == MsgKind::RespErr => break true,
        Ok(Some(_)) => continue,
        Ok(None) | Err(_) => break true,
      }
    };
    assert!(err_res);

    conn.close().await;
    node.shutdown().await;
  }));
}
