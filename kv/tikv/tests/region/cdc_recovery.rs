//! Real `GrpcCdcSource` rescan after region loss and cancellation recovery.

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv::{CdcSource, KvError};
use anydb_kv_proto::cdcpb;
use hio::{Either, IoError, Runtime, chan::oneshot, time::timeout_at};

use super::{
  cdc::{connect_pd, listen_pair, poll_req, shutdown, source},
  support::{
    H2Server, ScanLi, TestResult, bootstrap_channel, encode, kept_event, next_feed, region,
    region_not_found_event, resolved_event, scan_range, scan_resp, send_unary, store_resp,
  },
};

#[test]
fn cdc_region_not_found_rescans_and_registers_the_merged_region() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();

    let ((pd_listener, pd_addr), (store_listener, addr)) = listen_pair()?;

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();

    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let pd_scan = Rc::clone(&scan_li);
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
    let source = Rc::new(source(connect_pd(pd_addr).await?, bootstrap)?);
    let req = poll_req(a.clone(), z.clone());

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

    shutdown(
      (store_stop_tx, store_server),
      (pd_stop_tx, pd_server),
      (boot_stop_tx, boot),
    )
    .await?;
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
    let ((pd_listener, pd_addr), (store_listener, addr)) = listen_pair()?;

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();
    let (scan_started_tx, scan_started_rx) = oneshot::channel::<()>();

    let (pd_a, pd_z) = (a.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut scan_tx = Some(scan_started_tx);
      for step in 0..5 {
        let (id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 | 3 | 4 => {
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
    let source = Rc::new(source(connect_pd(pd_addr).await?, bootstrap)?);
    let req = poll_req(a, z);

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
    // The unconsumed error tail is replayed first, so the row still comes back
    // with the watermark of its own completed frame.
    assert_eq!(second.resolved_ts, 100);

    shutdown(
      (store_stop_tx, store_server),
      (pd_stop_tx, pd_server),
      (boot_stop_tx, boot),
    )
    .await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cdc_cancelled_error_then_entries_frame_keeps_sibling_region_event() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let m = encode(b"m");
    let ((pd_listener, pd_addr), (store_listener, addr)) = listen_pair()?;

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();
    let (scan_started_tx, scan_started_rx) = oneshot::channel::<()>();

    let (pd_a, pd_m, pd_z) = (a.clone(), m.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut scan_tx = Some(scan_started_tx);
      for step in 0..5 {
        let (id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 => {
            let _ = scan_range(&raw)?;
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![
                region(10, pd_a.clone(), pd_m.clone(), 1),
                region(20, pd_m.clone(), pd_z.clone(), 1),
              ]),
            )
            .await?;
          }
          1 => send_unary(&mut srv, id, &store_resp(&addr)).await?,
          2 => {
            let _ = scan_range(&raw)?;
            if let Some(tx) = scan_tx.take() {
              let _ = tx.send(());
            }
          }
          3 | 4 => {
            let _ = scan_range(&raw)?;
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![
                region(10, pd_a.clone(), pd_m.clone(), 1),
                region(20, pd_m.clone(), pd_z.clone(), 1),
              ]),
            )
            .await?;
          }
          _ => {}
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
      let (id, first) = next_feed(&mut srv).await?;
      assert_eq!(first.region_id, 10);
      srv.send_head(id, false).await?;
      let frame = cdcpb::ChangeDataEvent {
        event_li: vec![
          cdcpb::Event {
            region_id: 10,
            body: Some(cdcpb::event::Body::Error(Box::default())),
            ..Default::default()
          },
          cdcpb::Event {
            region_id: 20,
            body: Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
              entry_li: vec![cdcpb::EventRow {
                start_ts: 1,
                commit_ts: 100,
                r#type: cdcpb::EventType::Commit as i32,
                op_type: cdcpb::OpType::Put as i32,
                key: b"b".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
              }],
            })),
            ..Default::default()
          },
        ],
        resolved_ts: Some(cdcpb::ResolvedTs {
          region_li: vec![10, 20],
          ts: 200,
          request_id: 0,
        }),
      };
      srv.send_msg(id, &frame).await?;
      loop {
        let next = next_feed(&mut srv);
        match hio::select(
          &mut store_stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok(_))) => {}
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let source = Rc::new(source(connect_pd(pd_addr).await?, bootstrap)?);
    let req = poll_req(a, z);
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
    .map_err(|_| KvError::Cdc("retry poll timed out"))??;
    assert_eq!(second.row_li.len(), 1);
    assert_eq!(second.row_li[0].commit_ts, 100);
    assert_eq!(second.row_li[0].key, b"b");
    assert_eq!(second.resolved_ts, 200);

    shutdown(
      (store_stop_tx, store_server),
      (pd_stop_tx, pd_server),
      (boot_stop_tx, boot),
    )
    .await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
