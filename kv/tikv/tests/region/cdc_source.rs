//! Real `GrpcCdcSource` behaviour: encoded region bounds, keyspace clipping,
//! split recovery and poll cancellation safety.

use std::{
  cell::RefCell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv::{CdcSource, KvError};
use anydb_kv_proto::cdcpb;
use hio::{
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent},
  chan::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};

use super::{
  cdc::{connect_pd, poll_req, source},
  support::{
    H2Server, ScanLi, TestResult, bootstrap_channel, encode, next_feed, region, resolved_event,
    scan_range, scan_resp, send_unary, store_resp,
  },
};

/// One feed request observed by the store server.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FeedRecord {
  region_id: u64,
  start: Vec<u8>,
  end: Vec<u8>,
  register: bool,
}

type RecordLi = Rc<RefCell<Vec<FeedRecord>>>;

fn split_with_watermark(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Error(Box::default())),
        ..Default::default()
      },
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::ResolvedTs(160)),
        ..Default::default()
      },
    ],
    resolved_ts: None,
  }
}

/// Reads messages until one feed request decoded, returning its stream id.
async fn next_feed_msg<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  srv: &mut H2Server<Rx, Tx>,
  record_li: &RecordLi,
) -> IoResult<u32> {
  let (id, req) = next_feed(srv).await?;
  record_li.borrow_mut().push(FeedRecord {
    region_id: req.region_id,
    start: req.start_key,
    end: req.end_key,
    register: matches!(
      req.request,
      Some(cdcpb::change_data_request::Request::Register(_))
    ),
  });
  Ok(id)
}

#[test]
fn cdc_source_keeps_encoded_bound_and_registers_split_child() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let observed_start = b"a".to_vec();
    let observed_end = b"z".to_vec();
    let mid = encode(b"m");
    let end = encode(b"p");
    let mid2 = encode(b"n");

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

    let record_li: RecordLi = Rc::new(RefCell::new(Vec::new()));
    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let (step1_tx, step1_rx) = oneshot::channel::<()>();
    let (step2_tx, step2_rx) = oneshot::channel::<()>();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    // Scripted PD: two discovery scans, one store lookup and one recovery scan.
    let pd_scan = Rc::clone(&scan_li);
    let (pd_mid, pd_end, pd_mid2) = (mid.clone(), end.clone(), mid2.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..4 {
        let (stream_id, raw) = srv.next_grpc_msg().await?;
        if step == 2 {
          send_unary(&mut srv, stream_id, &store_resp(&store_addr)).await?;
          continue;
        }
        pd_scan.borrow_mut().push(scan_range(&raw)?);
        let region_li = match step {
          0 => vec![region(10, pd_mid.clone(), pd_end.clone(), 1)],
          1 => vec![region(11, pd_end.clone(), Vec::new(), 1)],
          _ => vec![
            region(20, pd_mid.clone(), pd_mid2.clone(), 1),
            region(21, pd_mid2.clone(), pd_end.clone(), 1),
          ],
        };
        send_unary(&mut srv, stream_id, &scan_resp(region_li)).await?;
      }
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    // Scripted store: registers, one resolved frame, then a split error.
    let store_record = Rc::clone(&record_li);
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let stream_id = next_feed_msg(&mut srv, &store_record).await?;
      srv.send_head(stream_id, false).await?;
      let _ = next_feed_msg(&mut srv, &store_record).await?;

      let _ = step1_rx.await;
      srv
        .send_msg(stream_id, &resolved_event(100, &[10, 11]))
        .await?;
      let _ = step2_rx.await;
      srv.send_msg(stream_id, &split_with_watermark(10)).await?;
      for _ in 0..3 {
        let _ = next_feed_msg(&mut srv, &store_record).await?;
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    // The bootstrap channel stays unused but must be a live connection.
    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let source = Rc::new(source(connect_pd(pd_addr).await?, bootstrap)?);

    let req = poll_req(observed_start.clone(), observed_end.clone());

    // The first poll registers both regions, then waits for a frame. Cancel it
    // while it waits: the stream and every later frame must survive.
    let first_task = {
      let source = Rc::clone(&source);
      let req = req.clone();
      hio::spawn_local(async move { source.poll_commit(req).await })
    };
    let (ready_tx, ready_rx) = oneshot::channel::<()>();
    let watch_record = Rc::clone(&record_li);
    let watcher = hio::spawn_local(async move {
      for _ in 0..200 {
        if watch_record.borrow().len() >= 2 {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }
      let _ = ready_tx.send(());
    });
    let _ = ready_rx.await;
    let _ = watcher.await;
    first_task.cancel();
    let _ = first_task.await;

    let _ = step1_tx.send(());
    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("first poll timed out"))??;
    assert_eq!(first.resolved_ts, 100);
    assert_eq!(first.active_region_li.len(), 2);

    let _ = step2_tx.send(());
    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert!(!second.active_region_li.contains(&10));
    assert!(second.active_region_li.contains(&20));
    assert!(second.active_region_li.contains(&21));

    let (done_tx, done_rx) = oneshot::channel::<()>();
    let watch_record = Rc::clone(&record_li);
    let watcher = hio::spawn_local(async move {
      for _ in 0..200 {
        if watch_record.borrow().len() >= 5 {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }
      let _ = done_tx.send(());
    });
    let _ = done_rx.await;
    let _ = watcher.await;
    let record_snapshot = record_li.borrow().clone();
    assert_eq!(
      record_snapshot[0],
      FeedRecord {
        region_id: 10,
        start: mid.clone(),
        end: end.clone(),
        register: true,
      }
    );
    assert_eq!(
      record_snapshot[1],
      FeedRecord {
        region_id: 11,
        start: end.clone(),
        end: observed_end.clone(),
        register: true,
      }
    );
    assert_eq!(record_snapshot[2].region_id, 10);
    assert!(!record_snapshot[2].register);
    assert_eq!(
      record_snapshot[3],
      FeedRecord {
        region_id: 20,
        start: mid.clone(),
        end: mid2.clone(),
        register: true,
      }
    );
    assert_eq!(
      record_snapshot[4],
      FeedRecord {
        region_id: 21,
        start: mid2.clone(),
        end: end.clone(),
        register: true,
      }
    );

    // Discovery scanned the whole observed range, then the retired half.
    let scan_snapshot = scan_li.borrow().clone();
    assert_eq!(
      scan_snapshot[0],
      (observed_start.clone(), observed_end.clone())
    );
    assert_eq!(scan_snapshot[1], (end.clone(), observed_end));
    assert_eq!(scan_snapshot[2], (mid, end));

    let _ = boot_stop_tx.send(());
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    let _ = stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
