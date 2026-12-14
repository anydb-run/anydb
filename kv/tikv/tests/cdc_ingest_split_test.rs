//! Store-frame flow control: a split frame publishes its watermark last.

pub mod support;

use std::{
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
use hio::{IoError, Runtime, chan::oneshot, tcp::listen, time::timeout_at};
use support::{
  H2Server, bootstrap_channel, next_feed, region, scan_range, scan_resp, send_unary, store_resp,
};

/// One event above the row batch bound forces a second chunk.
const ROW_EVENT_CNT: usize = 1025;

#[test]
fn cdc_split_frame_defers_the_watermark_to_the_last_chunk() -> support::TestResult {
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
    let (store_stop_tx, store_stop_rx) = oneshot::channel::<()>();

    let (pd_a, pd_z, addr) = (a.clone(), z.clone(), store_addr);
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = scan_range(&raw)?;
      send_unary(&mut srv, id, &scan_resp(vec![region(10, pd_a, pd_z, 1)])).await?;
      let (id, _raw) = srv.next_grpc_msg().await?;
      send_unary(&mut srv, id, &store_resp(&addr)).await?;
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
      let event_li = (0..ROW_EVENT_CNT)
        .map(|idx| cdcpb::Event {
          region_id: 10,
          index: 0,
          request_id: 0,
          body: Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
            entry_li: vec![cdcpb::EventRow {
              start_ts: 1,
              commit_ts: 2,
              r#type: cdcpb::EventType::Commit as i32,
              op_type: cdcpb::OpType::Put as i32,
              key: format!("k{idx}").into_bytes(),
              value: b"v".to_vec(),
              ..Default::default()
            }],
          })),
        })
        .collect();
      srv
        .send_msg_split(
          stream_id,
          &cdcpb::ChangeDataEvent {
            event_li,
            resolved_ts: Some(cdcpb::ResolvedTs {
              region_li: vec![10],
              ts: 100,
              request_id: 0,
            }),
          },
        )
        .await?;
      let _ = store_stop_rx.await;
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
    let source = GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client);
    let req = CdcPollReq {
      observed_start: a,
      observed_end: z,
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("first poll timed out"))??;
    assert_eq!(
      first.row_li.len(),
      1024,
      "the first poll returns one full row batch"
    );
    assert_eq!(
      first.resolved_ts, 0,
      "the store watermark must wait for the last chunk"
    );
    assert!(
      first.region_resolved_li.is_empty(),
      "per-region resolutions must wait for the last chunk too"
    );

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("second poll timed out"))??;
    assert_eq!(second.row_li.len(), 1, "the tail chunk keeps its rows");
    assert_eq!(second.resolved_ts, 100);
    assert!(
      second
        .region_resolved_li
        .iter()
        .any(|(region_id, ts)| *region_id == 10 && *ts == 100),
      "the last chunk publishes the retained resolutions"
    );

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
    Ok(())
  })
}
