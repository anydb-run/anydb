//! 32-way concurrency, space-waiter cancellation safety and wake edge tests for `BatchCmdMux`.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::tikvpb::{BatchCommandsResponse, batch_req::Cmd as BatchCmd, batch_resp};
use hio::{IoError, MockRuntime, chan::oneshot, yield_now};
use hio_trait::IoResult;

use super::{mock_io::mock_pair, support::*};

/// Echoes every `Empty` command's `test_id` back to the caller until `total` are served.
async fn serve_echo(mut srv: Server, total: usize) -> IoResult<()> {
  srv.handshake().await?;
  srv.accept_batch().await?;
  let mut handled = 0_usize;
  while handled < total {
    let (stream_id, raw) = srv.next_data().await?;
    let req = decode_batch_request(&raw)?;
    handled += req.request_id_li.len();
    srv.send_window(stream_id, raw.len() as u32).await?;
    srv.send_window(0, raw.len() as u32).await?;
    let response_li = req
      .request_li
      .iter()
      .map(|item| match item.cmd.as_ref() {
        Some(BatchCmd::Empty(empty)) => empty_resp(empty.test_id),
        _ => empty_resp(0),
      })
      .collect();
    let resp = BatchCommandsResponse {
      response_li,
      request_id_li: req.request_id_li,
      transport_layer_load: 0,
      health_feedback: None,
    };
    srv.send_data(stream_id, &grpc_payload(&resp), false).await?;
  }
  Ok(())
}

/// Verifies 32 concurrent submitters across multiple rounds never deadlock, starve or lose wakes.
#[test]
fn mux_32_concurrent_submitters_no_lost_wakeup() -> TestResult {
  const CONCURRENCY: usize = 32;
  const ROUNDS: usize = 64;
  const TOTAL: usize = CONCURRENCY * ROUNDS;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let srv = hio::try_spawn_local(serve_echo(Server::new(server_io), TOTAL))?;
    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);

    let done = Rc::new(Cell::new(0_usize));
    let mut handle_li = Vec::with_capacity(CONCURRENCY);
    for worker in 0..CONCURRENCY {
      let mux = Rc::clone(&mux);
      let done = Rc::clone(&done);
      handle_li.push(hio::try_spawn_local(async move {
        for round in 0..ROUNDS {
          let expected = ((worker as u64) << 32) | (round as u64);
          let resp = mux
            .submit(empty_req(expected), TimeoutBudget::empty(), Instant::now())
            .await?;
          match resp.cmd {
            Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, expected),
            other => return Err(format!("unexpected response: {other:?}").into()),
          }
          done.set(done.get() + 1);
          // Periodically yield so idle inline and busy coalesced wake paths interleave.
          if round % 8 == 7 {
            yield_now().await;
          }
        }
        Ok::<(), Box<dyn error::Error>>(())
      })?);
    }

    for jh in handle_li {
      jh.await??;
    }
    srv.await??;
    assert_eq!(done.get(), TOTAL);
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Verifies cancelling waiters parked inside `reserve()` decrements the waiter count safely
/// and leaves surviving and subsequent submitters able to wake and finish.
#[test]
fn mux_reserve_cancel_safety_and_recovery() -> TestResult {
  const CAP: usize = 1024;
  const CANCEL_CNT: usize = 16;
  const SURVIVOR_CNT: usize = 16;
  const FOLLOW_UP_CNT: usize = 32;
  const TOTAL_SERVED: usize = CAP + SURVIVOR_CNT + FOLLOW_UP_CNT;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let read_cnt = Rc::new(Cell::new(0_usize));
    let read_cnt_srv = Rc::clone(&read_cnt);

    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      s.accept_batch().await?;
      let mut held = Vec::new();
      let mut handled = 0_usize;
      while handled < CAP {
        let (stream_id, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        handled += req.request_id_li.len();
        read_cnt_srv.set(handled);
        s.send_window(stream_id, raw.len() as u32).await?;
        s.send_window(0, raw.len() as u32).await?;
        let ids: Vec<(u64, u64)> = req
          .request_id_li
          .into_iter()
          .zip(req.request_li)
          .map(|(rid, item)| {
            let tid = match item.cmd {
              Some(BatchCmd::Empty(empty)) => empty.test_id,
              _ => 0,
            };
            (rid, tid)
          })
          .collect();
        held.push((stream_id, ids));
      }
      let _ = release_rx.await;
      for (stream_id, pairs) in held {
        let (request_id_li, response_li): (Vec<_>, Vec<_>) =
          pairs.into_iter().map(|(rid, tid)| (rid, empty_resp(tid))).unzip();
        let resp = BatchCommandsResponse {
          response_li,
          request_id_li,
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(stream_id, &grpc_payload(&resp), false).await?;
      }
      while handled < TOTAL_SERVED {
        let (stream_id, raw) = s.next_data().await?;
        let req = decode_batch_request(&raw)?;
        handled += req.request_id_li.len();
        s.send_window(stream_id, raw.len() as u32).await?;
        s.send_window(0, raw.len() as u32).await?;
        let response_li = req
          .request_li
          .iter()
          .map(|item| match item.cmd.as_ref() {
            Some(BatchCmd::Empty(empty)) => empty_resp(empty.test_id),
            _ => empty_resp(0),
          })
          .collect();
        let resp = BatchCommandsResponse {
          response_li,
          request_id_li: req.request_id_li,
          transport_layer_load: 0,
          health_feedback: None,
        };
        s.send_data(stream_id, &grpc_payload(&resp), false).await?;
      }
      Ok::<(), IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = Rc::new(BatchCmdMux::open(&channel)?);

    // Fill the stream to the command cap with withheld responses.
    let mut base_handles = Vec::with_capacity(CAP);
    for idx in 0..CAP {
      let mux = Rc::clone(&mux);
      base_handles.push(hio::try_spawn_local(async move {
        let tid = 10_000 + idx as u64;
        let resp = mux
          .submit(empty_req(tid), TimeoutBudget::empty(), Instant::now())
          .await?;
        match resp.cmd {
          Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, tid),
          other => return Err(format!("unexpected base response: {other:?}").into()),
        }
        Ok::<(), Box<dyn error::Error>>(())
      })?);
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    while read_cnt.get() < CAP {
      if Instant::now() >= deadline {
        return Err("server did not receive full cap".into());
      }
      yield_now().await;
    }
    assert_eq!(mux.pending_cmd_cnt(), CAP);

    // Park 16 waiters that will cancel on timeout and 16 waiters that must survive.
    let cancelled = Rc::new(Cell::new(0_usize));
    let mut cancel_handles = Vec::with_capacity(CANCEL_CNT);
    for idx in 0..CANCEL_CNT {
      let mux = Rc::clone(&mux);
      let cancelled = Rc::clone(&cancelled);
      cancel_handles.push(hio::try_spawn_local(async move {
        let budget =
          TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(15)), None, None);
        let res = mux.submit(empty_req(90_000 + idx as u64), budget, Instant::now()).await;
        assert!(matches!(res, Err(GrpcError::Timeout(_))));
        cancelled.set(cancelled.get() + 1);
      })?);
    }

    let mut survivor_handles = Vec::with_capacity(SURVIVOR_CNT);
    for idx in 0..SURVIVOR_CNT {
      let mux = Rc::clone(&mux);
      survivor_handles.push(hio::try_spawn_local(async move {
        let tid = 20_000 + idx as u64;
        let resp = mux
          .submit(empty_req(tid), TimeoutBudget::empty(), Instant::now())
          .await?;
        match resp.cmd {
          Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, tid),
          other => return Err(format!("unexpected survivor response: {other:?}").into()),
        }
        Ok::<(), Box<dyn error::Error>>(())
      })?);
    }

    for jh in cancel_handles {
      jh.await?;
    }
    assert_eq!(cancelled.get(), CANCEL_CNT);
    assert_eq!(mux.pending_cmd_cnt(), CAP);

    // Release withheld replies; all base and surviving waiters must wake and complete.
    let _ = release_tx.send(());
    for jh in base_handles {
      jh.await??;
    }
    for jh in survivor_handles {
      jh.await??;
    }
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);

    // A follow-up 32-way burst after full drain proves idle/active transitions stay healthy.
    let mut follow_handles = Vec::with_capacity(FOLLOW_UP_CNT);
    for idx in 0..FOLLOW_UP_CNT {
      let mux = Rc::clone(&mux);
      follow_handles.push(hio::try_spawn_local(async move {
        let tid = 30_000 + idx as u64;
        let resp = mux
          .submit(empty_req(tid), TimeoutBudget::empty(), Instant::now())
          .await?;
        match resp.cmd {
          Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, tid),
          other => return Err(format!("unexpected follow-up response: {other:?}").into()),
        }
        Ok::<(), Box<dyn error::Error>>(())
      })?);
    }
    for jh in follow_handles {
      jh.await??;
    }
    srv.await??;
    assert_eq!(mux.pending_cmd_cnt(), 0);
    assert_eq!(mux.pending_byte_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
