//! Deterministic PD TSO stream pipelining tests.

pub mod support;

use std::{
  cell::{Cell, RefCell},
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutKind;
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv::{KvError, PdClient, TsoBatcher, TsoCfg};
use anydb_kv_proto::pdpb;
use hio::{
  IoError, Runtime, chan::oneshot, sync::Notify, tcp::listen, time::timeout_at, try_spawn_local,
  yield_now,
};
use hio_trait::ErrorKind;
use prost::Message;
use support::{
  TestResult, send_unary,
  tso::{
    accept_pd, decode_tso, io_err, join_err, member_resp, serve_tso_stream, timed_tso, tso_resp,
  },
};

#[test]
fn pd_tso_stream_pipelines_before_first_response() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let seen_first = Rc::new(Cell::new(false));
    let first_notify = Rc::new(Notify::new());
    let server_seen = Rc::clone(&seen_first);
    let server_notify = Rc::clone(&first_notify);
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      server_seen.set(true);
      server_notify.notify_one();
      // The client must send the second batch before receiving any response.
      let (id2, raw2) = timeout_at(Instant::now() + Duration::from_secs(2), srv.next_grpc_msg())
        .await
        .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(id1, id2);
      assert_eq!(req2.count, 2);
      srv.send_head(id1, false).await?;
      srv.send_msg(id1, &tso_resp(1, 100, 10)).await?;
      srv.send_msg(id1, &tso_resp(2, 100, 20)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    let first_pd = Rc::clone(&pd);
    let first = try_spawn_local(async move { first_pd.tso_batch(1).await })
      .map_err(|_| KvError::RegionError("spawn first"))?;
    while !seen_first.get() {
      first_notify.notified().await;
    }
    let second_pd = Rc::clone(&pd);
    let second = try_spawn_local(async move { second_pd.tso_batch(2).await })
      .map_err(|_| KvError::RegionError("spawn second"))?;
    let first_alloc = first.await.map_err(|_| join_err())??;
    let second_alloc = second.await.map_err(|_| join_err())??;
    assert_eq!(
      (first_alloc.logical_end, second_alloc.logical_end),
      (10, 20)
    );
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_rejects_short_batch_and_recovers() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      srv.send_head(id1, false).await?;
      srv
        .send_msg(id1, &tso_resp(req1.count.saturating_add(1), 100, 10))
        .await?;
      // The client discards the misaligned stream and opens a fresh one.
      let (id2, raw2) = timeout_at(Instant::now() + Duration::from_secs(2), srv.next_grpc_msg())
        .await
        .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      srv.send_head(id2, false).await?;
      srv.send_msg(id2, &tso_resp(req2.count, 100, 7)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    let error = timed_tso(&pd, 1).await.expect_err("short batch must fail");
    assert!(
      matches!(error, KvError::RegionError("pd tso returned a short batch")),
      "got {error}"
    );
    let recovered = timed_tso(&pd, 1).await?;
    assert_eq!(recovered.logical_end, 7);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_leader_switch_retries_once() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let addr_text = addr.to_string();
    let server_addr = addr_text.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      srv.send_head(id1, false).await?;
      srv.send_trailer_status(id1, 14, "not leader").await?;
      // Leader rediscovery probes GET_MEMBERS on the current channel.
      let (member_id, raw_member) = srv.next_grpc_msg().await?;
      let _ = pdpb::GetMembersRequest::decode(raw_member.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      send_unary(&mut srv, member_id, &member_resp(&server_addr)).await?;
      // The retried stream lands on the reconnected leader.
      let mut leader = accept_pd(&listener).await?;
      let (id2, raw2) = timeout_at(
        Instant::now() + Duration::from_secs(2),
        leader.next_grpc_msg(),
      )
      .await
      .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 1);
      leader.send_head(id2, false).await?;
      leader.send_msg(id2, &tso_resp(1, 200, 42)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr_text));
    let alloc = timed_tso(&pd, 1).await?;
    assert_eq!(alloc.logical_end, 42);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_header_error_switches_leader() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let addr_text = addr.to_string();
    let server_addr = addr_text.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      srv.send_head(id1, false).await?;
      let rejected = pdpb::TsoResponse {
        header: Some(pdpb::ResponseHeader {
          cluster_id: 9,
          error: Some(pdpb::Error {
            r#type: pdpb::ErrorType::NotBootstrapped as i32,
            message: String::from("cluster is not bootstrapped"),
          }),
        }),
        count: 0,
        timestamp: None,
      };
      srv.send_msg(id1, &rejected).await?;
      let (member_id, raw_member) = srv.next_grpc_msg().await?;
      let _ = pdpb::GetMembersRequest::decode(raw_member.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      send_unary(&mut srv, member_id, &member_resp(&server_addr)).await?;
      let mut leader = accept_pd(&listener).await?;
      let (id2, raw2) = timeout_at(
        Instant::now() + Duration::from_secs(2),
        leader.next_grpc_msg(),
      )
      .await
      .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 1);
      leader.send_head(id2, false).await?;
      leader.send_msg(id2, &tso_resp(1, 200, 43)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr_text));
    let alloc = timed_tso(&pd, 1).await?;
    assert_eq!(alloc.logical_end, 43);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_does_not_retry_second_failure() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let addr_text = addr.to_string();
    let server_addr = addr_text.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      srv.send_head(id1, false).await?;
      srv.send_trailer_status(id1, 14, "not leader").await?;
      let (member_id, raw_member) = srv.next_grpc_msg().await?;
      let _ = pdpb::GetMembersRequest::decode(raw_member.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      send_unary(&mut srv, member_id, &member_resp(&server_addr)).await?;
      let mut leader = accept_pd(&listener).await?;
      let (id2, raw2) = timeout_at(
        Instant::now() + Duration::from_secs(2),
        leader.next_grpc_msg(),
      )
      .await
      .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 1);
      leader.send_head(id2, false).await?;
      leader
        .send_trailer_status(id2, 14, "still not leader")
        .await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr_text));
    let error = timed_tso(&pd, 1).await.expect_err("retry is bounded");
    assert!(
      matches!(error, KvError::Grpc(GrpcError::Unavailable)),
      "got {error}"
    );
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_timeout_discards_and_recovers() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      srv.send_head(id1, false).await?;
      // Never answer the first request; the timeout must discard that stream.
      let (id2, raw2) = timeout_at(Instant::now() + Duration::from_secs(2), srv.next_grpc_msg())
        .await
        .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 2);
      srv.send_head(id2, false).await?;
      srv.send_msg(id2, &tso_resp(2, 300, 9)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    pd.set_tso_cfg(TsoCfg::default().with_rpc_timeout(Duration::from_millis(50)));
    let error = timed_tso(&pd, 1)
      .await
      .expect_err("stalled stream must time out");
    assert!(
      matches!(error, KvError::Timeout(TimeoutKind::Statement)),
      "got {error}"
    );
    let recovered = timed_tso(&pd, 2).await?;
    assert_eq!(recovered.logical_end, 9);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_cancelled_caller_keeps_fifo_alignment() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let seen_first = Rc::new(Cell::new(false));
    let first_notify = Rc::new(Notify::new());
    let server_seen = Rc::clone(&seen_first);
    let server_notify = Rc::clone(&first_notify);
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      server_seen.set(true);
      server_notify.notify_one();
      let (id2, raw2) = timeout_at(Instant::now() + Duration::from_secs(2), srv.next_grpc_msg())
        .await
        .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 2);
      assert_eq!(id1, id2);
      srv.send_head(id1, false).await?;
      srv.send_msg(id1, &tso_resp(1, 400, 1)).await?;
      srv.send_msg(id1, &tso_resp(2, 400, 5)).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    let first_pd = Rc::clone(&pd);
    let first = try_spawn_local(async move { first_pd.tso_batch(1).await })
      .map_err(|_| KvError::RegionError("spawn first"))?;
    while !seen_first.get() {
      first_notify.notified().await;
    }
    first.cancel();
    let _ = first.await;
    let alloc = timed_tso(&pd, 2).await?;
    assert_eq!(alloc.logical_end, 5);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// A send failure on a pipelined stream must requeue the newer call behind the
/// older in-flight calls. Otherwise retries swap the two batches, the older
/// call receives a larger timestamp than the newer one, and the batcher rejects
/// the newer allocation as non-monotonic.
#[test]
fn pd_tso_stream_send_failure_keeps_retry_order() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let addr_text = addr.to_string();
    let server_addr = addr_text.clone();
    let (ready_tx, ready_rx) = oneshot::channel::<()>();
    let (got1_tx, got1_rx) = oneshot::channel::<()>();
    let (got2_tx, got2_rx) = oneshot::channel::<()>();
    let (order_tx, order_rx) = oneshot::channel::<Vec<u32>>();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let mut srv = accept_pd(&listener).await?;
      let (id1, raw1) = srv.next_grpc_msg().await?;
      let req1 = decode_tso(&raw1)?;
      assert_eq!(req1.count, 1);
      let _ = got1_tx.send(());
      let (id2, raw2) = srv.next_grpc_msg().await?;
      let req2 = decode_tso(&raw2)?;
      assert_eq!(req2.count, 2);
      assert_eq!(id1, id2);
      let _ = got2_tx.send(());
      let _ = ready_rx.await;
      // Answer the first request and half-close the stream while the second
      // request is still in flight.
      srv.send_response_close(id1, &tso_resp(1, 100, 1)).await?;
      // Leader refresh probes the still-open connection.
      let (member_id, raw_member) =
        timeout_at(Instant::now() + Duration::from_secs(2), srv.next_grpc_msg())
          .await
          .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let _ = pdpb::GetMembersRequest::decode(raw_member.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      send_unary(&mut srv, member_id, &member_resp(&server_addr)).await?;
      // Retried batches land on a fresh stream in arrival order.
      let mut leader = accept_pd(&listener).await?;
      let (id_a, raw_a) = timeout_at(
        Instant::now() + Duration::from_secs(2),
        leader.next_grpc_msg(),
      )
      .await
      .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req_a = decode_tso(&raw_a)?;
      let (id_b, raw_b) = timeout_at(
        Instant::now() + Duration::from_secs(2),
        leader.next_grpc_msg(),
      )
      .await
      .map_err(|_| IoError::new(ErrorKind::TimedOut))??;
      let req_b = decode_tso(&raw_b)?;
      assert_eq!(id_a, id_b);
      order_tx
        .send(vec![req_a.count, req_b.count])
        .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
      leader.send_head(id_a, false).await?;
      leader
        .send_msg(id_a, &tso_resp(req_a.count, 100, 10))
        .await?;
      leader
        .send_msg(id_a, &tso_resp(req_b.count, 100, 20))
        .await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(KvError::from)?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr_text));
    pd.set_tso_cfg(TsoCfg::default().with_inflight_depth(2));
    let first = try_spawn_local({
      let pd = Rc::clone(&pd);
      async move { pd.tso_batch(1).await }
    })
    .map_err(|_| KvError::RegionError("spawn first"))?;
    timeout_at(Instant::now() + Duration::from_secs(2), got1_rx)
      .await
      .map_err(|_| KvError::RegionError("first request did not reach PD"))?
      .map_err(|_| KvError::RegionError("first request channel closed"))?;
    let second = try_spawn_local({
      let pd = Rc::clone(&pd);
      async move { pd.tso_batch(2).await }
    })
    .map_err(|_| KvError::RegionError("spawn second"))?;
    timeout_at(Instant::now() + Duration::from_secs(2), got2_rx)
      .await
      .map_err(|_| KvError::RegionError("second request did not reach PD"))?
      .map_err(|_| KvError::RegionError("second request channel closed"))?;
    let third = try_spawn_local({
      let pd = Rc::clone(&pd);
      async move { pd.tso_batch(3).await }
    })
    .map_err(|_| KvError::RegionError("spawn third"))?;
    // The third call is queued behind the two in-flight batches.
    for _ in 0..64 {
      yield_now().await;
    }
    let _ = ready_tx.send(());
    let order = timeout_at(Instant::now() + Duration::from_secs(2), order_rx)
      .await
      .map_err(|_| KvError::RegionError("timed out waiting for retry order"))?
      .map_err(|_| KvError::RegionError("retry order channel closed"))?;
    assert_eq!(
      order,
      vec![2, 3],
      "retries must follow dispatch order instead of sending the newer batch first"
    );
    let first_alloc = timeout_at(Instant::now() + Duration::from_secs(2), first)
      .await
      .map_err(|_| KvError::RegionError("first timed out"))?
      .map_err(|_| join_err())??;
    let second_alloc = timeout_at(Instant::now() + Duration::from_secs(2), second)
      .await
      .map_err(|_| KvError::RegionError("second timed out"))?
      .map_err(|_| join_err())??;
    let third_alloc = timeout_at(Instant::now() + Duration::from_secs(2), third)
      .await
      .map_err(|_| KvError::RegionError("third timed out"))?
      .map_err(|_| join_err())??;
    assert!(first_alloc.logical_end < second_alloc.logical_end);
    assert!(second_alloc.logical_end < third_alloc.logical_end);
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Two independent batchers and streams share one PD allocator. Concurrent
/// callers must see no duplicate or rejected timestamps.
#[test]
fn multiple_batchers_share_pd_allocator_monotonically() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listen"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("local addr"))?;
    let addr_text = addr.to_string();
    let next_logical = Rc::new(Cell::new(0u64));
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let srv_a = accept_pd(&listener).await?;
      let srv_b = accept_pd(&listener).await?;
      let handle_a = try_spawn_local(serve_tso_stream(srv_a, Rc::clone(&next_logical)))
        .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
      let handle_b = try_spawn_local(serve_tso_stream(srv_b, Rc::clone(&next_logical)))
        .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
      let _ = stop_rx.await;
      handle_a.cancel();
      handle_b.cancel();
      let _ = handle_a.await;
      let _ = handle_b.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn server"))?;

    let mut batcher_li = Vec::new();
    for _ in 0..2 {
      let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
        .await
        .map_err(KvError::from)?;
      let pd = Rc::new(PdClient::with_channel(channel, 9, addr_text.clone()));
      batcher_li.push(TsoBatcher::new(pd));
    }
    let all_ts = Rc::new(RefCell::new(Vec::<u64>::new()));
    let failed = Rc::new(Cell::new(false));
    let mut task_handle_li = Vec::new();
    for batcher in &batcher_li {
      for _ in 0..8 {
        let batcher = batcher.clone();
        let all_ts = Rc::clone(&all_ts);
        let failed = Rc::clone(&failed);
        task_handle_li.push(
          try_spawn_local(async move {
            for idx in 0..25 {
              match batcher.tso().await {
                Ok(ts) => all_ts.borrow_mut().push(ts),
                Err(_) => failed.set(true),
              }
              if idx % 5 == 0 {
                yield_now().await;
              }
            }
          })
          .map_err(|_| KvError::RegionError("spawn caller"))?,
        );
      }
    }
    for handle in task_handle_li {
      handle.await.map_err(|_| join_err())?;
    }
    assert!(!failed.get(), "no batcher caller may fail");
    let mut seen = all_ts.borrow().clone();
    assert_eq!(seen.len(), 400);
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), 400, "every allocation must be unique");
    for batcher in &batcher_li {
      assert!(
        batcher.last_ts() > 0,
        "each batcher must hand out monotonic timestamps"
      );
    }
    let _ = stop_tx.send(());
    server.await.map_err(|_| join_err())?.map_err(io_err)?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
