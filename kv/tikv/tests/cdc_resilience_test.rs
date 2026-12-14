//! Real `GrpcCdcSource` split recovery and same-frame child events.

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
use hio::{
  Either, IoError, Runtime,
  chan::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};
use support::{
  H2Server, ScanLi, TestResult, bootstrap_channel, encode, error_event, next_feed, region,
  resolved_event, scan_range, scan_resp, send_unary, store_resp,
};

#[test]
fn split_recovery_scans_every_page_and_reopens_a_rejected_stream() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let m = encode(b"m");
    let n = encode(b"n");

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

    type RecordLi = Rc<RefCell<Vec<(u32, u64, bool)>>>;
    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let record_li: RecordLi = Rc::new(RefCell::new(Vec::new()));
    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();

    let pd_scan = Rc::clone(&scan_li);
    let (pd_a, pd_z, pd_m, pd_n) = (a.clone(), z.clone(), m.clone(), n.clone());
    let addr = store_addr.clone();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..5 {
        let (id, raw) = srv.next_grpc_msg().await?;
        let resp = match step {
          0 => Some(scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)])),
          1 => None,
          2 => Some(scan_resp(vec![region(20, pd_m.clone(), pd_n.clone(), 1)])),
          3 => Some(scan_resp(vec![region(21, pd_n.clone(), pd_z.clone(), 1)])),
          _ => Some(scan_resp(vec![
            region(20, pd_m.clone(), pd_n.clone(), 1),
            region(21, pd_n.clone(), pd_z.clone(), 1),
          ])),
        };
        match resp {
          Some(resp) => {
            pd_scan.borrow_mut().push(scan_range(&raw)?);
            send_unary(&mut srv, id, &resp).await?;
          }
          None => send_unary(&mut srv, id, &store_resp(&addr)).await?,
        }
      }
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let record_ref = Rc::clone(&record_li);
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (first_id, first) = next_feed(&mut srv).await?;
      record_ref
        .borrow_mut()
        .push((first_id, first.region_id, true));
      srv.send_head(first_id, false).await?;
      srv.send_msg(first_id, &error_event(10)).await?;
      srv.send_reset(first_id).await?;
      let mut second_id = None;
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
            let register = matches!(
              req.request,
              Some(cdcpb::change_data_request::Request::Register(_))
            );
            record_ref.borrow_mut().push((id, req.region_id, register));
            if id != first_id && second_id != Some(id) {
              second_id = Some(id);
              srv.send_head(id, false).await?;
              srv.send_msg(id, &resolved_event(120, &[20, 21])).await?;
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

    // The split error arrives before the reset, so the child registration on
    // the rejected stream fails and must evict it.
    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("first poll timed out"))?;
    assert!(matches!(first, Err(KvError::Grpc(_))));

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert!(!second.active_region_li.contains(&10));
    assert!(second.active_region_li.contains(&20));
    assert!(second.active_region_li.contains(&21));

    for _ in 0..200 {
      let ready = record_li
        .borrow()
        .iter()
        .filter(|(_, region_id, register)| *register && (*region_id == 20 || *region_id == 21))
        .count();
      if ready >= 2 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let scan_snapshot = scan_li.borrow().clone();
    assert_eq!(scan_snapshot[1], (a.clone(), z.clone()));
    assert_eq!(scan_snapshot[2], (n.clone(), z.clone()));
    let record_snapshot = record_li.borrow().clone();
    assert!(record_snapshot.iter().any(|(_, id, reg)| *id == 20 && *reg));
    assert!(record_snapshot.iter().any(|(_, id, reg)| *id == 21 && *reg));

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
fn cdc_split_child_event_in_the_same_frame_is_kept() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let m = encode(b"m");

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

    let addr = store_addr.clone();
    let (pd_a, pd_z, pd_m) = (a.clone(), z.clone(), m.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..3 {
        let (id, _raw) = srv.next_grpc_msg().await?;
        match step {
          0 => {
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)]),
            )
            .await?;
          }
          1 => send_unary(&mut srv, id, &store_resp(&addr)).await?,
          _ => {
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![
                region(20, pd_a.clone(), pd_m.clone(), 1),
                region(21, pd_m.clone(), pd_z.clone(), 1),
              ]),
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
      // The child row arrives after the split error of its parent in the same
      // frame and must survive the registry rewrite.
      srv
        .send_msg(
          stream_id,
          &cdcpb::ChangeDataEvent {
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
                    commit_ts: 10,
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
              region_li: vec![20, 21],
              ts: 100,
              request_id: 0,
            }),
          },
        )
        .await?;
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

    let resp = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("same-frame split poll timed out"))??;
    assert_eq!(resp.row_li.len(), 1);
    assert_eq!(resp.row_li[0].key, b"b");
    assert_eq!(resp.row_li[0].value, b"v");
    assert!(resp.active_region_li.contains(&20));
    assert!(resp.active_region_li.contains(&21));
    assert_eq!(resp.resolved_ts, 100);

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
