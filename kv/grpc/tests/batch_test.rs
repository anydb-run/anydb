//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use core::{future::poll_fn, task::Poll};
use std::{
  error,
  future::Future,
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path,
  tikvpb::{
    BatchCommandsEmptyRequest, BatchCommandsEmptyResponse, BatchCommandsRequest,
    BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{IoError, MockRuntime, chan::oneshot, time::timeout_at};
use hio_trait::ErrorKind;
use prost::Message;

pub mod support;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn batch_mux_dispatches_health_and_cleans_timed_out_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;
      for _ in 0..2 {
        let raw = match s.next_data().await {
          Ok((_, raw)) => raw,
          Err(_) => break,
        };
        if raw.len() < 5 {
          continue;
        }
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        let req = BatchCommandsRequest::decode(&raw[5..5 + len])
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let test_id = match req.request_li[0].cmd.as_ref() {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => 0,
        };
        if test_id == 99 {
          continue;
        }
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
              test_id,
            })),
          }],
          request_id_li: req.request_id_li.clone(),
          transport_layer_load: 280,
          health_feedback: Some(HealthFeedback {
            store_id: 5,
            feedback_seq_no: 1,
            slow_score: 77,
          }),
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let req = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    let resp = mux
      .submit(req, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 1),
      _ => return Err("unexpected batch response".into()),
    }
    assert_eq!(mux.health_feedback().map(|h| h.slow_score), Some(77));

    let dropped = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 99,
        delay_time: 0,
      })),
    };
    let deadline = Instant::now() + Duration::from_millis(20);
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let err = match mux.submit(dropped, budget, Instant::now()).await {
      Ok(_) => return Err("dropped reply must time out".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Timeout(_)));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_drop_sends_at_most_one_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Dropping without close sends exactly one RST_STREAM(CANCEL).
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (_, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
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
    let mux = BatchCmdMux::open(&channel)?;
    drop(mux);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_submit_times_out_with_zero_peer_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (ready_tx, ready_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // SETTINGS_INITIAL_WINDOW_SIZE = 0 leaves every stream without credit.
      let mut payload = Vec::new();
      payload.extend_from_slice(&4u16.to_be_bytes());
      payload.extend_from_slice(&0u32.to_be_bytes());
      let frame = Server::frame(FRAME_SETTINGS, 0, 0, &payload);
      s.write_raw(&frame).await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;
      // One ACK for the handshake settings, one for the zero window.
      s.wait_settings_ack().await?;
      s.wait_settings_ack().await?;
      let _ = ready_tx.send(());

      // The first submit must give up without emitting any DATA frame.
      let _ = done_rx.await;
      let probe = Instant::now() + Duration::from_millis(2);
      if let Ok(Ok(frame)) = timeout_at(probe, s.read_frame()).await {
        assert_ne!(frame.kind, FRAME_DATA, "client sent DATA without credit");
      }

      // Grant credit: the stream must still carry a well-framed message.
      s.send_window(0, 65_535).await?;
      s.send_window(id, 65_535).await?;
      // The cancelled command was already framed and parked on the zero
      // window, so the server sees it before the second command; answering it
      // is harmless because its waiter is gone.
      loop {
        let (_, raw) = s.next_data().await?;
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        let req = BatchCommandsRequest::decode(&raw[5..5 + len])
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let test_id = match req.request_li[0].cmd.as_ref() {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => 0,
        };
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
              test_id,
            })),
          }],
          request_id_li: req.request_id_li.clone(),
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
        if test_id == 2 {
          break;
        }
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let _ = ready_rx.await;
    let deadline = Instant::now() + Duration::from_millis(10);
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let first = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    let err = match mux.submit(first, budget, Instant::now()).await {
      Ok(_) => return Err("submit must time out with a zero window".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Timeout(TimeoutKind::Statement) => {}
      other => return Err(format!("unexpected error: {other}").into()),
    }
    let _ = done_tx.send(());

    let second = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 2,
        delay_time: 0,
      })),
    };
    let resp = mux
      .submit(second, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 2),
      _ => return Err("unexpected batch response".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_coalesces_concurrent_local_request() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;

      let (_flag, body) = s.read_grpc_frame().await?;
      let req = BatchCommandsRequest::decode(body.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(
        req.request_li.len(),
        2,
        "concurrent submits should coalesce into one frame"
      );
      let mut response_li = Vec::with_capacity(2);
      for item in req.request_li {
        let test_id = match item.cmd {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        response_li.push(BatchResp {
          cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id,
          })),
        });
      }
      let resp = BatchCommandsResponse {
        response_li,
        request_id_li: req.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);
    let mut f1 = pin!(mux.submit(
      BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id: 11,
          delay_time: 0,
        })),
      },
      TimeoutBudget::empty(),
      Instant::now(),
    ));
    let mut f2 = pin!(mux.submit(
      BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id: 22,
          delay_time: 0,
        })),
      },
      TimeoutBudget::empty(),
      Instant::now(),
    ));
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
    let r1 = r1_out.ok_or("missing waiter 1")??;
    let r2 = r2_out.ok_or("missing waiter 2")??;
    match r1.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 11),
      _ => return Err("unexpected response for waiter 1".into()),
    }
    match r2.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 22),
      _ => return Err("unexpected response for waiter 2".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_half_close_fails_pending_and_rejects_new_submits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;
      // Wait for the first command, then close the response direction with a
      // successful status while the request direction stays open.
      let _ = s.next_data().await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let req = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    match mux
      .submit(req, TimeoutBudget::empty(), Instant::now())
      .await
    {
      Err(GrpcError::Closed) => {}
      Ok(_) => return Err("submit must fail after the peer half-closes".into()),
      Err(err) => return Err(format!("unexpected error: {err}").into()),
    }
    assert!(!mux.is_usable(), "a half-closed stream is unusable");

    let again = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 2,
        delay_time: 0,
      })),
    };
    match mux
      .submit(again, TimeoutBudget::empty(), Instant::now())
      .await
    {
      Err(GrpcError::Closed) => {}
      Ok(_) => return Err("a closed mux must reject new commands".into()),
      Err(err) => return Err(format!("unexpected error: {err}").into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
