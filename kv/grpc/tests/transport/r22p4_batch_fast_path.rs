//! Targeted tests for `BatchCmdMux` single-pass encoding, idle inline submit,
//! and generation-tagged waiter slot reuse.

use core::{future::poll_fn, task::Poll};
use std::{
  cell::Cell,
  error,
  future::Future,
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcCompression, GrpcCompressionCfg, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd,
    batch_resp,
  },
};
use hio::{IoError, MockRuntime, chan::oneshot, yield_now};
use hio_trait::ErrorKind;
use prost::Message;

use super::{gzip::gzip_decode, mock_io::mock_pair, support::*};

/// Wraps a `BatchCommandsRequest` in the exact expected uncompressed gRPC frame.
fn expected_identity_frame(req: &BatchCommandsRequest) -> Vec<u8> {
  grpc_frame(0, &req.encode_to_vec())
}

/// Generates deterministic incompressible bytes using an LCG/xorshift stream.
fn pseudo_random_bytes(len: usize) -> Vec<u8> {
  let mut state = 0x9e37_79b9_7f4a_7c15u64;
  let mut out_li = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out_li.push((state & 0xff) as u8);
  }
  out_li
}

#[test]
fn single_pass_encode_matches_prost_bytes_identity_and_coalesced() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let id = s.accept_batch().await?;

      // First frame: coalesced pair submitted before flush_loop parks.
      let (_, raw_coalesced) = s.next_data().await?;
      let decoded = decode_batch_request(&raw_coalesced)?;
      assert_eq!(decoded.request_li.len(), 2);
      assert_eq!(raw_coalesced, expected_identity_frame(&decoded));
      let response_li = decoded
        .request_li
        .iter()
        .map(|item| match item.cmd.as_ref() {
          Some(BatchCmd::Empty(empty)) => empty_resp(empty.test_id),
          _ => empty_resp(0),
        })
        .collect();
      let resp = BatchCommandsResponse {
        response_li,
        request_id_li: decoded.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;

      // Next frames: warm idle inline submits covering <128B and >128B payloads.
      for _ in 0..2 {
        let (_, raw_inline) = s.next_data().await?;
        let decoded = decode_batch_request(&raw_inline)?;
        assert_eq!(decoded.request_li.len(), 1);
        assert_eq!(raw_inline, expected_identity_frame(&decoded));
        let response_li = decoded
          .request_li
          .iter()
          .map(|item| match item.cmd.as_ref() {
            Some(BatchCmd::Empty(empty)) => empty_resp(empty.test_id),
            Some(BatchCmd::Get(_)) => BatchResp {
              cmd: Some(batch_resp::Cmd::Get(GetResponse::default())),
            },
            _ => empty_resp(0),
          })
          .collect();
        let resp = BatchCommandsResponse {
          response_li,
          request_id_li: decoded.request_id_li,
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);

    // Coalesced path (fresh mux, flush_loop not yet parked, polled in one tick).
    let mut f1 = pin!(mux.submit(empty_req(101), TimeoutBudget::empty(), Instant::now()));
    let mut f2 = pin!(mux.submit(empty_req(202), TimeoutBudget::empty(), Instant::now()));
    let mut r1_out = None;
    let mut r2_out = None;
    poll_fn(|cx| {
      if r1_out.is_none()
        && let Poll::Ready(res) = f1.as_mut().poll(cx)
      {
        r1_out = Some(res);
      }
      if r2_out.is_none()
        && let Poll::Ready(res) = f2.as_mut().poll(cx)
      {
        r2_out = Some(res);
      }
      if r1_out.is_some() && r2_out.is_some() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;
    let r1 = r1_out.ok_or("missing reply 1")??;
    let r2 = r2_out.ok_or("missing reply 2")??;
    assert!(matches!(r1.cmd, Some(batch_resp::Cmd::Empty(e)) if e.test_id == 101));
    assert!(matches!(r2.cmd, Some(batch_resp::Cmd::Empty(e)) if e.test_id == 202));

    // Let flush_loop park so the next submits take the inline fast path.
    for _ in 0..4 {
      yield_now().await;
    }

    let tiny = mux
      .submit(empty_req(303), TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(matches!(tiny.cmd, Some(batch_resp::Cmd::Empty(e)) if e.test_id == 303));

    let medium = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![0xab; 512],
        ..Default::default()
      })),
    };
    let med_resp = mux
      .submit(medium, TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(matches!(med_resp.cmd, Some(batch_resp::Cmd::Get(_))));

    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn single_pass_encode_gzip_compressed_and_incompressible_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      s.send_head(id, &[(":status", "200"), ("grpc-encoding", "gzip")], false)
        .await?;

      // 1: below min_byte_cnt -> identity flag 0
      // 2: compressible above min_byte_cnt -> compressed flag 1
      // 3: incompressible above min_byte_cnt -> identity fallback flag 0
      for expected_flag in [0u8, 1u8, 0u8] {
        let (_, raw) = s.next_data().await?;
        assert!(raw.len() >= 5);
        assert_eq!(raw[0], expected_flag);
        let declared_len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        assert_eq!(declared_len + 5, raw.len());
        let body = if expected_flag == 0 {
          raw[5..].to_vec()
        } else {
          gzip_decode(&raw[5..])?
        };
        let req = BatchCommandsRequest::decode(body.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        assert_eq!(body, req.encode_to_vec());
        let resp = BatchCommandsResponse {
          response_li: vec![empty_resp(expected_flag as u64)],
          request_id_li: req.request_id_li,
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 128),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
    let mux = BatchCmdMux::open(&channel)?;

    // Below threshold.
    let _ = mux
      .submit(empty_req(1), TimeoutBudget::empty(), Instant::now())
      .await?;

    for _ in 0..4 {
      yield_now().await;
    }

    // Compressible (inline path with gzip).
    let compressible = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![b'z'; 2048],
        ..Default::default()
      })),
    };
    let _ = mux
      .submit(compressible, TimeoutBudget::empty(), Instant::now())
      .await?;

    // Incompressible (inline path falls back to identity).
    let incompressible = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: pseudo_random_bytes(2048),
        ..Default::default()
      })),
    };
    let _ = mux
      .submit(incompressible, TimeoutBudget::empty(), Instant::now())
      .await?;

    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn idle_inline_oversized_falls_back_preserving_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let id = s.accept_batch().await?;

      // Warm-up command.
      let (stream_id, warm) = s.read_grpc_message().await?;
      assert_eq!(stream_id, id);
      let req = BatchCommandsRequest::decode(warm.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      s.reply_empty(id, req.request_id_li).await?;

      // Large command (> default peer_max_frame 16 KiB) followed by small command.
      let mut order_li = Vec::new();
      while order_li.len() < 2 {
        let (_, body) = s.read_grpc_message().await?;
        let req = BatchCommandsRequest::decode(body.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        for (rid, item) in req.request_id_li.into_iter().zip(req.request_li) {
          let tag = match item.cmd {
            Some(BatchCmd::Get(get)) => {
              assert_eq!(get.key.len(), 64 * 1024);
              1u64
            }
            Some(BatchCmd::Empty(empty)) => empty.test_id,
            _ => 0,
          };
          order_li.push(tag);
          let resp = BatchCommandsResponse {
            response_li: vec![empty_resp(tag)],
            request_id_li: vec![rid],
            transport_layer_load: 0,
            health_feedback: None,
          };
          s.send_data(id, &grpc_payload(&resp), false).await?;
        }
      }
      assert_eq!(order_li, vec![1, 2], "fallback must preserve FIFO order");
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);

    // Warm up so flush_loop is idle.
    let _ = mux
      .submit(empty_req(0), TimeoutBudget::empty(), Instant::now())
      .await?;
    for _ in 0..4 {
      yield_now().await;
    }

    // Oversized single command (> 16 KiB peer_max_frame, < 4 MiB) falls back
    // to QueuedPayload::Encoded without re-encoding; subsequent command stays ordered behind it.
    let big = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![0x33; 64 * 1024],
        ..Default::default()
      })),
    };
    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();
    {
      let mux = Rc::clone(&mux);
      hio::try_spawn_local(async move {
        let _ = tx1.send(mux.submit(big, TimeoutBudget::empty(), Instant::now()).await);
      })?;
    }
    {
      let mux = Rc::clone(&mux);
      hio::try_spawn_local(async move {
        let _ = tx2.send(
          mux
            .submit(empty_req(2), TimeoutBudget::empty(), Instant::now())
            .await,
        );
      })?;
    }
    let r1 = rx1.await.map_err(|_| "missing big reply")??;
    let r2 = rx2.await.map_err(|_| "missing small reply")??;
    assert!(matches!(r1.cmd, Some(batch_resp::Cmd::Empty(e)) if e.test_id == 1));
    assert!(matches!(r2.cmd, Some(batch_resp::Cmd::Empty(e)) if e.test_id == 2));

    // Above QUEUE_MAX_BYTE_CNT must still be rejected cleanly without affecting the stream.
    let huge = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![0x55; 17 * 1024 * 1024],
        ..Default::default()
      })),
    };
    let err = mux
      .submit(huge, TimeoutBudget::empty(), Instant::now())
      .await;
    assert!(matches!(err, Err(GrpcError::Protocol(_))));
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);

    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn inline_burst_out_of_order_correlation_and_protocol_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let total = 128usize;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let id = s.accept_batch().await?;

      // Collect all requests then reply in reverse order.
      let mut pending_li = Vec::with_capacity(total);
      while pending_li.len() < total {
        let (stream_id, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        s.send_window(stream_id, raw.len() as u32).await?;
        s.send_window(0, raw.len() as u32).await?;
        for (rid, item) in req.request_id_li.into_iter().zip(req.request_li) {
          let test_id = match item.cmd {
            Some(BatchCmd::Empty(empty)) => empty.test_id,
            _ => 0,
          };
          pending_li.push((rid, test_id));
        }
      }
      pending_li.reverse();
      for (rid, test_id) in pending_li {
        let resp = BatchCommandsResponse {
          response_li: vec![empty_resp(test_id)],
          request_id_li: vec![rid],
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }

      // Trigger a protocol error (mismatched response/request count).
      let (_, raw) = s.next_data().await?;
      let req = decode_batch_request(&raw)?;
      let bad = BatchCommandsResponse {
        response_li: Vec::new(),
        request_id_li: req.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&bad), false).await?;
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);

    // Warm up one command to park flush_loop.
    let ok_cnt = Rc::new(Cell::new(0usize));
    let mut handle_li = Vec::with_capacity(total);
    for idx in 0..total {
      let mux = Rc::clone(&mux);
      let ok_cnt = Rc::clone(&ok_cnt);
      let expected = (idx as u64) + 1000;
      handle_li.push(hio::try_spawn_local(async move {
        let resp = mux
          .submit(empty_req(expected), TimeoutBudget::empty(), Instant::now())
          .await?;
        match resp.cmd {
          Some(batch_resp::Cmd::Empty(empty)) if empty.test_id == expected => {
            ok_cnt.set(ok_cnt.get() + 1);
            Ok::<(), GrpcError>(())
          }
          _ => Err(GrpcError::Protocol("mismatched response")),
        }
      })?);
    }
    for handle in handle_li {
      handle.await??;
    }
    assert_eq!(ok_cnt.get(), total);
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);

    // Verify protocol error propagates faithfully through pooled waiter slot.
    let err = mux
      .submit(empty_req(9999), TimeoutBudget::empty(), Instant::now())
      .await;
    match err {
      Err(GrpcError::Protocol(msg)) => {
        assert_eq!(msg, "batch response count differs from request count");
      }
      other => return Err(format!("expected protocol error, got {other:?}").into()),
    }
    assert!(!mux.is_usable());
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);

    // Subsequent submit fails fast with Closed.
    let after = mux
      .submit(empty_req(10000), TimeoutBudget::empty(), Instant::now())
      .await;
    assert!(matches!(after, Err(GrpcError::Closed)));

    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pooled_waiter_rejects_stale_and_duplicate_replies_across_generations() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let id = s.accept_batch().await?;

      // Read 32 requests that the caller will time out and drop.
      let mut stale_id_li = Vec::with_capacity(32);
      for _ in 0..32 {
        let (_, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        stale_id_li.extend(req.request_id_li);
      }
      // Read the live request reusing a recycled waiter slot.
      let (_, raw_live) = s.next_data().await?;
      let live_req = decode_batch_request(&raw_live)?;
      let live_id_li = live_req.request_id_li;

      // Flood stale replies for every dropped generation first.
      for (idx, rid) in stale_id_li.into_iter().enumerate() {
        let stale = BatchCommandsResponse {
          response_li: vec![empty_resp(10_000 + idx as u64)],
          request_id_li: vec![rid],
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&stale), false).await?;
      }
      // Deliver the live response twice (duplicate reply must be ignored).
      let live_ok = BatchCommandsResponse {
        response_li: vec![empty_resp(42)],
        request_id_li: live_id_li.clone(),
        transport_layer_load: 0,
        health_feedback: None,
      };
      let live_dup = BatchCommandsResponse {
        response_li: vec![empty_resp(999)],
        request_id_li: live_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&live_ok), false).await?;
      s.send_data(id, &grpc_payload(&live_dup), false).await?;
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;

    // Cancel 32 consecutive inline submits to force slot reuse and generation bumps.
    for idx in 0..32u64 {
      let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(5)), None, None);
      let err = mux.submit(empty_req(idx), budget, Instant::now()).await;
      assert!(matches!(err, Err(GrpcError::Timeout(_))));
      assert_eq!(mux.pending_cmd_cnt(), 0);
      assert_eq!(mux.pending_byte_cnt(), 0);
    }

    // Live request must ignore all stale replies and the duplicate reply.
    let resp = mux
      .submit(empty_req(42), TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 42),
      other => return Err(format!("unexpected response: {other:?}").into()),
    }
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);

    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
