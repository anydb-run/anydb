//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{
  cell::Cell,
  error,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  cdcpb::{
    ChangeDataEvent, ChangeDataRequest, Header, KvApi, Register, ResolvedTs,
    change_data_request::Request,
  },
  path,
};
use hio::{
  IoError, MockRuntime,
  buf::{AsyncReadRent, BufResult, IoBufMut},
  chan::oneshot,
  time::timeout_at,
};
use hio_trait::ErrorKind;
use prost::Message;

use super::{
  mock_io::{MockIo, mock_pair},
  support::*,
};

/// Read half that reports one interrupted syscall before delegating.
struct FlakyIo {
  io: MockIo,
  interrupted: Rc<Cell<bool>>,
}

impl AsyncReadRent for FlakyIo {
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let interrupted = Rc::clone(&self.interrupted);
    let io = &mut self.io;
    async move {
      if interrupted.replace(false) {
        return (Err(IoError::new(ErrorKind::Interrupted)), buf);
      }
      io.read(buf).await
    }
  }
}

fn register(region_id: u64, request_id: u64, start_key: Vec<u8>) -> ChangeDataRequest {
  ChangeDataRequest {
    header: Some(Header {
      cluster_id: 1,
      ticdc_version: "9.0.0".to_string(),
    }),
    region_id,
    request_id,
    kv_api: KvApi::TxnKv as i32,
    start_key,
    request: Some(Request::Register(Register {})),
    ..ChangeDataRequest::default()
  }
}

#[test]
fn event_feed_v2_sends_multiplexing_feature_and_ticdc_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      assert_eq!(header(&field_li, "features"), Some("stream-multiplexing"));
      let req: ChangeDataRequest = s.read_msg().await?;
      assert_eq!(
        req.header.as_ref().map(|h| h.ticdc_version.as_str()),
        Some("9.0.0")
      );
      assert_eq!(req.kv_api, KvApi::TxnKv as i32);
      s.send_head(id, &[(":status", "200")], false).await?;
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![7],
          ts: 99,
          request_id: req.request_id,
        }),
      };
      s.send_data(id, &grpc_payload(&event), false).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let req = register(7, 11, Vec::new());
    sender.send_msg(&req).await?;
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    let Some(resolved) = event.resolved_ts else {
      return Err("missing resolved timestamp".into());
    };
    assert_eq!(resolved.region_li, vec![7]);
    assert_eq!(resolved.ts, 99);
    assert_eq!(resolved.request_id, 11);
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

const PEER_FRAME: usize = 16_384;

#[test]
fn data_payload_splits_at_peer_frame_size() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let req = register(3, 5, vec![7u8; 40 * 1024]);
    let expected = req.encoded_len() + 5;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let mut msg = Vec::new();
      let mut frame_cnt = 0;
      while msg.len() < expected {
        let (_, payload) = s.next_data().await?;
        assert!(payload.len() <= PEER_FRAME);
        frame_cnt += 1;
        msg.extend_from_slice(&payload);
      }
      assert!(frame_cnt > 2);
      let req = ChangeDataRequest::decode(&msg[5..expected])
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.start_key.len(), 40 * 1024);
      let _ = s.send_window(id, 1024).await;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (sender, _receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn outbound_flow_control_waits_for_window_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let req = register(3, 5, vec![9u8; 80 * 1024]);
    let expected = req.encoded_len() + 5;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let mut msg = Vec::new();
      while msg.len() < 65_535 {
        let (_, payload) = s.next_data().await?;
        msg.extend_from_slice(&payload);
      }
      assert_eq!(msg.len(), 65_535);
      s.send_window(0, 65_535).await?;
      s.send_window(id, 65_535).await?;
      while msg.len() < expected {
        let (_, payload) = s.next_data().await?;
        msg.extend_from_slice(&payload);
      }
      let req = ChangeDataRequest::decode(&msg[5..expected])
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.start_key.len(), 80 * 1024);
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (sender, _receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropping_parked_receiver_sends_reset_and_wakes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (_, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      let _ = release_rx.await;
      let mut reset_cnt = 0;
      let deadline = Instant::now() + Duration::from_millis(10);
      while let Ok(Ok(frame)) = timeout_at(deadline, s.read_frame()).await {
        if frame.kind == FRAME_RST_STREAM {
          reset_cnt += 1;
        }
      }
      assert_eq!(reset_cnt, 1);
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (_sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let task = hio::try_spawn_local(async move {
      let _ = receiver.recv_msg::<ChangeDataEvent>().await;
    })?;
    hio::yield_now().await;
    task.abort();
    hio::yield_now().await;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn half_closed_sender_keeps_receiver_alive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      let req: ChangeDataRequest = s.read_msg().await?;
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![req.region_id],
          ts: 77,
          request_id: req.request_id,
        }),
      };
      s.send_head(id, &[(":status", "103")], false).await?;
      s.send_head(id, &[(":status", "200")], false).await?;
      s.send_data(id, &grpc_payload(&event), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let req = register(4, 8, Vec::new());
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    drop(sender);
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    assert_eq!(event.resolved_ts.as_ref().map(|r| r.ts), Some(77));
    assert!(matches!(
      receiver.recv_msg::<ChangeDataEvent>().await,
      Err(GrpcError::Closed)
    ));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn interrupted_transport_read_is_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let req: ChangeDataRequest = s.read_msg().await?;
      s.send_head(id, &[(":status", "200")], false).await?;
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![req.region_id],
          ts: 42,
          request_id: req.request_id,
        }),
      };
      s.send_data(id, &grpc_payload(&event), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    // The first transport read reports `EINTR`; the frame reader must retry it
    // instead of tearing the connection down.
    let rx = FlakyIo {
      io: client.clone(),
      interrupted: Rc::new(Cell::new(true)),
    };
    let channel = GrpcChannel::from_split("test", rx, client, H2Cfg::default())?;
    let (sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    let req = ChangeDataRequest {
      region_id: 3,
      request_id: 5,
      kv_api: KvApi::TxnKv as i32,
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    assert_eq!(event.resolved_ts.as_ref().map(|r| r.ts), Some(42));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn malformed_response_or_trailer_closes_connection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let status = (":status", "200");
    let ok = ("grpc-status", "0");
    for (trailing, field_li) in [
      (false, [(":status", "101"), ok]),
      (false, [(":status", "2x0"), status]),
      (false, [status, ("te", "trailers")]),
      (false, [status, ("grpc-message", " leading")]),
      (true, [("content-length", "0"), ok]),
      (true, [status, ok]),
    ] {
      let (client, server_io) = mock_pair(&rt)?;
      let (release_tx, release_rx) = oneshot::channel();
      let srv = hio::try_spawn_local(async move {
        let mut s = Server::new(server_io);
        s.handshake().await?;
        let (id, _) = s.next_head().await?;
        if trailing {
          s.send_head(id, &[status, ("content-length", "0")], false)
            .await?;
        }
        if field_li[0].1 == "101" {
          s.send_head(id, &field_li, false).await?;
          s.send_head(id, &[status, ok], true).await?;
        } else {
          s.send_head(id, &field_li, true).await?;
        }
        let _ = release_rx.await;
        Ok::<(), hio::IoError>(())
      })?;
      let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
      let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
      let result = receiver.recv_msg::<ChangeDataEvent>().await;
      assert!(
        matches!(result, Err(GrpcError::Closed)),
        "{field_li:?}: {result:?}"
      );
      assert!(!channel.is_usable(), "{field_li:?}");
      let _ = release_tx.send(());
      srv.await??;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn end_without_valid_grpc_status_is_protocol_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // A valid informational and final head still require a gRPC status.
      let (id, _) = s.next_head().await?;
      s.send_head(id, &[(":status", "103")], false).await?;
      s.send_head(id, &[(":status", "200"), ("content-length", "0")], true)
        .await?;
      // Trailers-only response whose `grpc-status` is not an integer.
      let (id, _) = s.next_head().await?;
      s.send_head(id, &[(":status", "200"), ("grpc-status", "abc")], true)
        .await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    match receiver.recv_msg::<ChangeDataEvent>().await {
      Err(GrpcError::Protocol(msg)) => assert_eq!(msg, "missing grpc-status"),
      other => return Err(format!("unexpected result: {other:?}").into()),
    }
    let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    match receiver.recv_msg::<ChangeDataEvent>().await {
      Err(GrpcError::Protocol(msg)) => assert_eq!(msg, "invalid grpc-status"),
      other => return Err(format!("unexpected result: {other:?}").into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
