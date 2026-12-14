//! Real `GrpcCdcSource` rescan after region loss and cancellation recovery.

pub mod support;

use std::{
  cell::RefCell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CdcPollReq, CdcSource, GrpcCdcSource, KeyspaceCodec, KvError, PdClient, TiKvClient, TiKvTransport,
};
use anydb_kv_proto::cdcpb;
use hio::{Either, IoError, Runtime, chan::oneshot, tcp::listen, time::timeout_at};
use support::{
  H2Server, ScanLi, TestResult, bootstrap_channel, kept_event, next_feed, region,
  region_not_found_event, resolved_event, scan_range, scan_resp, send_unary, store_resp,
};

#[test]
fn cdc_region_not_found_rescans_and_registers_the_merged_region() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();

    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let store_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("store listener failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store address unavailable"))?
      .to_string();

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();

    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let pd_scan = Rc::clone(&scan_li);
    let addr = store_addr.clone();
    let (pd_a, pd_z) = (a.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..3 {
        let (id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 => {
            pd_scan.borrow_mut().push(scan_range(&raw)?);
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)]),
            )
            .await?;
          }
          1 => send_unary(&mut srv, id, &store_resp(&addr)).await?,
          _ => {
            // The recovery scan must cover the retired region's full range.
            pd_scan.borrow_mut().push(scan_range(&raw)?);
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![region(30, pd_a.clone(), pd_z.clone(), 1)]),
            )
            .await?;
          }
        }
      }
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, first) = next_feed(&mut srv).await?;
      assert_eq!(first.region_id, 10);
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &region_not_found_event(10)).await?;
      let mut resolved = false;
      loop {
        let next = next_feed(&mut srv);
        match hio::select(
          &mut store_stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((id, req)))) => {
            if !resolved
              && req.region_id == 30
              && matches!(
                req.request,
                Some(cdcpb::change_data_request::Request::Register(_))
              )
            {
              resolved = true;
              srv.send_msg(id, &resolved_event(120, &[30])).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap), None);
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
      "anydb",
    );
    let client = TiKvClient::from_transport(transport.clone(), codec);
    let source = Rc::new(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client));
    let req = CdcPollReq {
      observed_start: a.clone(),
      observed_end: z.clone(),
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("merge recovery poll timed out"))??;
    assert!(!first.active_region_li.contains(&10));
    assert!(first.active_region_li.contains(&30));

    let scan_snapshot = scan_li.borrow().clone();
    assert_eq!(scan_snapshot.len(), 2);
    assert_eq!(scan_snapshot[1], (a, z));

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("merged watermark timed out"))??;
    assert_eq!(second.resolved_ts, 120);

    let _ = store_stop_tx.send(());
    let _ = pd_stop_tx.send(());
    let _ = boot_stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_recovery_keeps_decoded_row_and_watermark() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let store_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("store listener failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store address unavailable"))?
      .to_string();

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();
    let (scan_started_tx, scan_started_rx) = oneshot::channel::<()>();

    let addr = store_addr.clone();
    let (pd_a, pd_z) = (a.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut scan_tx = Some(scan_started_tx);
      for step in 0..4 {
        let (id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 | 3 => {
            let _ = scan_range(&raw)?;
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)]),
            )
            .await?;
          }
          1 => send_unary(&mut srv, id, &store_resp(&addr)).await?,
          _ => {
            // Hold the recovery scan open so the caller can cancel in flight.
            let _ = scan_range(&raw)?;
            if let Some(tx) = scan_tx.take() {
              let _ = tx.send(());
            }
          }
        }
      }
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, _first) = next_feed(&mut srv).await?;
      srv.send_head(id, false).await?;
      srv.send_msg(id, &kept_event(10, b"kept", b"v")).await?;
      let mut reregistered = false;
      loop {
        let next = next_feed(&mut srv);
        match hio::select(
          &mut store_stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((id, req)))) => {
            if !reregistered
              && matches!(
                req.request,
                Some(cdcpb::change_data_request::Request::Register(_))
              )
            {
              reregistered = true;
              srv.send_msg(id, &resolved_event(120, &[10])).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap), None);
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
      "anydb",
    );
    let client = TiKvClient::from_transport(transport.clone(), codec);
    let source = Rc::new(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client));
    let req = CdcPollReq {
      observed_start: a,
      observed_end: z,
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    let task = {
      let source = Rc::clone(&source);
      let req = req.clone();
      hio::spawn_local(async move { source.poll_commit(req).await })
    };
    let _ = scan_started_rx.await;
    task.cancel();
    let _ = task.await;

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert_eq!(second.row_li.len(), 1);
    assert_eq!(second.row_li[0].value, b"v");
    // A cancelled frame never publishes its partial watermark, so the retained
    // row comes back with the watermark of the next completed frame.
    assert_eq!(second.resolved_ts, 120);

    let _ = store_stop_tx.send(());
    let _ = pd_stop_tx.send(());
    let _ = boot_stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
