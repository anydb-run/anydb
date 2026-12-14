//! Stream-budget, cancellation and response-ordering cases for the batch mux.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::GetRequest,
  path,
  tikvpb::{
    BatchCommandsEmptyRequest, BatchCommandsEmptyResponse, BatchCommandsRequest,
    BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{IoError, MockRuntime, chan::oneshot, yield_now};
use hio_trait::{ErrorKind, IoResult};
use prost::Message;

pub mod support;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Decodes one gRPC-framed `BatchCommandsRequest` DATA payload.
fn decode_batch_request(raw: &[u8]) -> IoResult<BatchCommandsRequest> {
  if raw.len() < 5 {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
  if raw.len() < 5 + len {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  BatchCommandsRequest::decode(&raw[5..5 + len]).map_err(|_| IoError::new(ErrorKind::InvalidData))
}

/// Reads requests and withholds every response until `release_rx` fires.
///
/// After the release it answers the held requests, then keeps reading and
/// answering the rest so submitters blocked on the stream budget can finish.
async fn serve_withheld(
  mut srv: Server,
  total: usize,
  hold_target: usize,
  read_cnt: Rc<Cell<usize>>,
  release_rx: oneshot::OneshotRx<()>,
) -> IoResult<()> {
  srv.handshake().await?;
  let (id, field_li) = srv.next_head().await?;
  assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
  srv.send_head(id, &[(":status", "200")], false).await?;

  let mut held = Vec::new();
  let mut handled = 0usize;
  while handled < hold_target {
    let (stream_id, raw) = srv.next_data().await?;
    let req = decode_batch_request(&raw)?;
    handled += req.request_id_li.len();
    read_cnt.set(handled);
    srv.send_window(stream_id, raw.len() as u32).await?;
    srv.send_window(0, raw.len() as u32).await?;
    held.push((stream_id, req.request_id_li));
  }
  let _ = release_rx.await;
  for (stream_id, request_id_li) in held {
    srv.reply_empty(stream_id, request_id_li).await?;
  }
  while handled < total {
    let (stream_id, raw) = srv.next_data().await?;
    let req = decode_batch_request(&raw)?;
    handled += req.request_id_li.len();
    read_cnt.set(handled);
    srv.send_window(stream_id, raw.len() as u32).await?;
    srv.send_window(0, raw.len() as u32).await?;
    srv.reply_empty(stream_id, req.request_id_li).await?;
  }
  Ok(())
}

/// Submits `total` commands while the peer reads frames but holds responses.
///
/// Returns the peak number of admitted commands observed.
async fn run_bounded_case(rt: &MockRuntime, total: usize) -> Result<usize, Box<dyn error::Error>> {
  let (client, server_io) = pair(rt)?;
  let read_cnt = Rc::new(Cell::new(0));
  let (release_tx, release_rx) = oneshot::channel();
  let hold_target = total.min(1024);
  let srv = hio::try_spawn_local(serve_withheld(
    Server::new(server_io),
    total,
    hold_target,
    Rc::clone(&read_cnt),
    release_rx,
  ))?;
  let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
  let mux = Rc::new(BatchCmdMux::open(&channel)?);
  let started = Rc::new(Cell::new(0));
  let done = Rc::new(Cell::new(0));

  for idx in 0..total {
    let mux = Rc::clone(&mux);
    let started = Rc::clone(&started);
    let done = Rc::clone(&done);
    hio::try_spawn_local(async move {
      started.set(started.get() + 1);
      let req = BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id: idx as u64,
          delay_time: 0,
        })),
      };
      if mux
        .submit(req, TimeoutBudget::empty(), Instant::now())
        .await
        .is_ok()
      {
        done.set(done.get() + 1);
      }
    })?;
  }

  let deadline = Instant::now() + Duration::from_secs(30);
  while started.get() < total {
    if Instant::now() >= deadline {
      return Err(format!("only {} of {total} submitters started", started.get()).into());
    }
    yield_now().await;
  }
  let mut peak = mux.pending_cmd_cnt();
  while read_cnt.get() < hold_target {
    peak = peak.max(mux.pending_cmd_cnt());
    if Instant::now() >= deadline {
      break;
    }
    yield_now().await;
  }
  let peak_before_release = peak.max(mux.pending_cmd_cnt());
  let _ = release_tx.send(());
  while done.get() < total {
    peak = peak.max(mux.pending_cmd_cnt());
    if Instant::now() >= deadline {
      return Err(format!("only {} of {total} submitters finished", done.get()).into());
    }
    yield_now().await;
  }
  srv.await??;
  assert_eq!(mux.pending_cmd_cnt(), 0, "slots must drain after answers");
  assert_eq!(mux.pending_byte_cnt(), 0, "reserved bytes must drain");
  Ok(peak_before_release)
}

#[test]
fn batch_mux_bounds_pending_without_responses() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for total in [1usize, 1024, 1025, 10_000] {
      let peak = run_bounded_case(&rt, total).await?;
      assert!(
        peak <= 1024,
        "{total} submitters peaked at {peak} slots without a single response"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_rejects_oversized_command_without_a_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let req = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![7; 17 * 1024 * 1024],
        ..Default::default()
      })),
    };
    let err = match mux
      .submit(req, TimeoutBudget::empty(), Instant::now())
      .await
    {
      Ok(_) => return Err("an oversized command must be rejected outright".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Protocol(_)));
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);
    let _ = server_io;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_sends_an_oversized_first_command_alone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;
      let (stream_id, body) = s.read_grpc_message().await?;
      let req = BatchCommandsRequest::decode(body.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(
        req.request_li.len(),
        1,
        "a command above the batch byte cap must travel alone"
      );
      let resp = BatchCommandsResponse {
        response_li: vec![BatchResp {
          cmd: Some(batch_resp::Cmd::Get(Default::default())),
        }],
        request_id_li: req.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(stream_id, &grpc_payload(&resp), false).await?;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let req = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![9; 5 * 1024 * 1024],
        ..Default::default()
      })),
    };
    let resp = mux
      .submit(req, TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(matches!(resp.cmd, Some(batch_resp::Cmd::Get(_))));
    assert_eq!(mux.pending_cmd_cnt(), 0);
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_ignores_a_late_response_for_a_recycled_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;

      let (_, first) = s.read_grpc_frame().await?;
      let first = BatchCommandsRequest::decode(first.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      let (_, second) = s.read_grpc_frame().await?;
      let second = BatchCommandsRequest::decode(second.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;

      // The first waiter already timed out. Answer its old id first, then the
      // live second request; only the live one may reach a caller.
      let late = BatchCommandsResponse {
        response_li: vec![BatchResp {
          cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id: 1,
          })),
        }],
        request_id_li: first.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&late), false).await?;
      let live = BatchCommandsResponse {
        response_li: vec![BatchResp {
          cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id: 2,
          })),
        }],
        request_id_li: second.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&live), false).await?;
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    let first = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(20)), None, None);
    match mux.submit(first, budget, Instant::now()).await {
      Err(GrpcError::Timeout(_)) => {}
      other => return Err(format!("first request must time out, got {other:?}").into()),
    }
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
      _ => return Err("late response was delivered to the live waiter".into()),
    }
    assert_eq!(mux.pending_cmd_cnt(), 0);
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_skips_commands_cancelled_while_queued() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (ready_tx, ready_rx) = oneshot::channel();
    let (grant_tx, grant_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // SETTINGS_INITIAL_WINDOW_SIZE = 0 parks the flush task on its first frame.
      let mut payload = Vec::new();
      payload.extend_from_slice(&4u16.to_be_bytes());
      payload.extend_from_slice(&0u32.to_be_bytes());
      let frame = Server::frame(FRAME_SETTINGS, 0, 0, &payload);
      s.write_raw(&frame).await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;
      s.wait_settings_ack().await?;
      s.wait_settings_ack().await?;
      let _ = ready_tx.send(());
      let _ = grant_rx.await;
      s.send_window(0, 1 << 20).await?;
      s.send_window(id, 1 << 20).await?;

      let mut seen = Vec::new();
      while seen.len() < 2 {
        let (stream_id, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        for (rid, item) in req.request_id_li.into_iter().zip(req.request_li) {
          let test_id = match item.cmd {
            Some(BatchCmd::Empty(empty)) => empty.test_id,
            _ => 0,
          };
          seen.push(test_id);
          let resp = BatchCommandsResponse {
            response_li: vec![BatchResp {
              cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
                test_id,
              })),
            }],
            request_id_li: vec![rid],
            transport_layer_load: 0,
            health_feedback: None,
          };
          s.send_data(stream_id, &grpc_payload(&resp), false).await?;
        }
      }
      seen.sort_unstable();
      assert_eq!(
        seen,
        vec![1, 3],
        "cancelled queued commands must not be sent"
      );
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);
    let _ = ready_rx.await;

    let (first_tx, first_rx) = oneshot::channel();
    {
      let mux = Rc::clone(&mux);
      hio::try_spawn_local(async move {
        let req = BatchReq {
          cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
            test_id: 1,
            delay_time: 0,
          })),
        };
        let resp = mux
          .submit(req, TimeoutBudget::empty(), Instant::now())
          .await;
        let _ = first_tx.send(resp);
      })?;
    }
    let start_deadline = Instant::now() + Duration::from_secs(5);
    while mux.pending_cmd_cnt() < 1 {
      if Instant::now() >= start_deadline {
        return Err("the first command never reached the flush queue".into());
      }
      yield_now().await;
    }
    // Let the flush task move the first command into a frame and park on the
    // zero window, so the commands submitted below stay queued.
    for _ in 0..10 {
      yield_now().await;
    }

    let cancelled = Rc::new(Cell::new(0));
    for test_id in [90u64, 91, 92] {
      let mux = Rc::clone(&mux);
      let cancelled = Rc::clone(&cancelled);
      hio::try_spawn_local(async move {
        let req = BatchReq {
          cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
            test_id,
            delay_time: 0,
          })),
        };
        let budget =
          TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(10)), None, None);
        let err = mux.submit(req, budget, Instant::now()).await;
        assert!(matches!(err, Err(GrpcError::Timeout(_))));
        cancelled.set(cancelled.get() + 1);
      })?;
    }
    let cancel_deadline = Instant::now() + Duration::from_secs(5);
    while cancelled.get() < 3 {
      if Instant::now() >= cancel_deadline {
        return Err("queued commands did not time out".into());
      }
      yield_now().await;
    }
    assert_eq!(
      mux.pending_cmd_cnt(),
      1,
      "only the in-flight command may remain admitted"
    );

    let _ = grant_tx.send(());
    let final_req = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 3,
        delay_time: 0,
      })),
    };
    let final_resp = mux
      .submit(final_req, TimeoutBudget::empty(), Instant::now())
      .await?;
    match final_resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 3),
      _ => return Err("unexpected final response".into()),
    }
    let first_resp = first_rx.await.map_err(|_| "first waiter vanished")??;
    match first_resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 1),
      _ => return Err("unexpected first response".into()),
    }
    assert_eq!(mux.pending_cmd_cnt(), 0);
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_reopens_a_fresh_stream_after_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      for expected in [1u64, 2] {
        let (id, field_li) = s.next_head().await?;
        assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
        s.send_head(id, &[(":status", "200")], false).await?;
        let (_, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        let test_id = match req.request_li.first().and_then(|item| item.cmd.as_ref()) {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => 0,
        };
        assert_eq!(test_id, expected);
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
              test_id,
            })),
          }],
          request_id_li: req.request_id_li,
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    for test_id in [1u64, 2] {
      let mux = BatchCmdMux::open(&channel)?;
      let req = BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id,
          delay_time: 0,
        })),
      };
      let resp = mux
        .submit(req, TimeoutBudget::empty(), Instant::now())
        .await?;
      match resp.cmd {
        Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, test_id),
        _ => return Err("unexpected reconnect response".into()),
      }
      assert_eq!(mux.pending_cmd_cnt(), 0);
      drop(mux);
    }
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
