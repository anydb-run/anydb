//! Real PD wire format, duplicate points and cache eviction.

pub mod support;

use std::{net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_base::{Error as BaseError, KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  KeyspaceCodec, KvError, LocalRegionCache, PdClient, RetryCfg, TiKvClient, TiKvTransport, TxnCfg,
};
use anydb_kv_proto::pdpb::{
  BatchScanRegionsRequest, GetStoreRequest, GetStoreResponse, ResponseHeader,
};
use hio::{Either, IoError, Runtime, chan::oneshot, select, tcp::listen};
use prost::Message;
use support::{H2Server, bootstrap_channel, encode, region, scan_resp, send_unary};

#[test]
fn cold_point_batch_with_eviction_and_missing_coverage() -> support::TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(7).expect("keyspace"), "anydb");
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listen");
    let addr = listener.local_addr().expect("local address");
    let (stop, mut stopped) = oneshot::channel::<()>();
    let a = encode(&codec.pack_key(b"a\xff"));
    let b = encode(&codec.pack_key(b"b"));
    let c = encode(&codec.pack_key(b"c"));
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = BatchScanRegionsRequest::decode(raw.as_slice()).expect("PD request");
      assert!(req.contain_all_key_range && req.need_bucket);
      assert_eq!(req.range_li.len(), 3);
      for (range, expected) in req.range_li.iter().zip([&a, &b, &c]) {
        assert_eq!(&range.start_key, expected);
        assert_eq!(range.end_key.strip_suffix(&[0]), Some(expected.as_slice()));
      }
      let first = region(1, Vec::new(), b.clone(), 1);
      send_unary(
        &mut srv,
        id,
        &scan_resp(vec![
          first.clone(),
          region(2, b, c.clone(), 2),
          region(3, c, Vec::new(), 3),
        ]),
      )
      .await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = BatchScanRegionsRequest::decode(raw.as_slice()).expect("second request");
      assert_eq!(req.range_li.len(), 2, "the last region is still hot");
      send_unary(&mut srv, id, &scan_resp(vec![first.clone()])).await?;
      for _ in 0..2 {
        let (id, raw) = srv.next_grpc_msg().await?;
        let req = BatchScanRegionsRequest::decode(raw.as_slice()).expect("uncovered retry");
        assert_eq!(req.range_li.len(), 1, "only uncovered key b is retried");
        send_unary(&mut srv, id, &scan_resp(vec![first.clone()])).await?;
      }
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = BatchScanRegionsRequest::decode(raw.as_slice()).expect("wide request");
      assert_eq!(req.range_li.len(), 64);
      send_unary(
        &mut srv,
        id,
        &scan_resp(vec![region(4, Vec::new(), Vec::new(), 1)]),
      )
      .await?;
      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(
        &mut srv,
        id,
        &scan_resp(vec![
          region(5, Vec::new(), a.clone(), 1),
          region(6, a, Vec::new(), 2),
        ]),
      )
      .await?;
      let leaderless = region(7, Vec::new(), Vec::new(), 0);
      let mut leaderless_cnt = 0_u32;
      loop {
        let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) | Either::Right(_) => break,
        };
        if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
          && !scan.range_li.is_empty()
        {
          send_unary(&mut srv, id, &scan_resp(vec![leaderless.clone()])).await?;
          leaderless_cnt = leaderless_cnt.saturating_add(1);
          if leaderless_cnt >= 3 {
            let _ = stopped.await;
            break;
          }
        } else {
          let _ = GetStoreRequest::decode(raw.as_slice());
          send_unary(
            &mut srv,
            id,
            &GetStoreResponse {
              header: Some(ResponseHeader {
                cluster_id: 9,
                error: None,
              }),
              store: None,
            },
          )
          .await?;
        }
      }
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");
    let (bootstrap, boot_stop, boot) = bootstrap_channel().await?;
    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("PD connect");
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap), None);
    let client = TiKvClient::from_transport(transport, codec).with_retry_cfg(RetryCfg {
      base_delay: Duration::from_millis(1),
      max_delay: Duration::from_millis(2),
      max_attempt: 3,
      jitter_pct: 0,
    });
    *client.cache().borrow_mut() = LocalRegionCache::new(1);
    let key_li: &[&[u8]] = &[b"c", b"a\xff", b"b", b"a\xff"];
    assert_eq!(client.warm_region_cnt(key_li).await?, 3);
    assert_eq!(client.cache().borrow().len(), 1);
    assert!(matches!(
      client.warm_region_cnt(key_li).await,
      Err(KvError::RegionError(_))
    ));
    let wide: Vec<_> = (0..1024_u32).map(|n| n.to_be_bytes()).collect();
    let wide_ref: Vec<_> = wide.iter().map(<[u8; 4]>::as_slice).collect();
    *client.cache().borrow_mut() = LocalRegionCache::new(1);
    assert_eq!(client.warm_region_cnt(&wide_ref).await?, 1);
    *client.cache().borrow_mut() = LocalRegionCache::new(1);
    assert_eq!(client.warm_region_cnt(&[b"a"]).await?, 1);
    assert_eq!(client.region_cnt(&[b"a"]), Some(1));
    // A shared request is a supported protocol operation. With no store
    // connected it must fail on routing, never on an unsupported opcode.
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 100)
      .await?;
    txn.shared_lock_key(b"a")?;
    let lock_err = txn
      .lock_shared(&[b"a".to_vec()], false)
      .await
      .expect_err("shared lock without a connected store must fail");
    assert!(!matches!(
      lock_err,
      KvError::Base(BaseError::Unsupported(_))
    ));
    let commit_err = txn
      .commit_in_place()
      .await
      .expect_err("shared prewrite without a connected store must fail");
    assert!(!matches!(
      commit_err,
      KvError::Base(BaseError::Unsupported(_))
    ));
    *client.cache().borrow_mut() = LocalRegionCache::new(1);
    assert!(matches!(
      client.warm_region_cnt(&[b"a", b"b"]).await,
      Err(KvError::RegionError("region has no leader"))
    ));
    assert!(client.cache().borrow().is_empty());
    stop.send(()).expect("stop PD");
    boot_stop.send(()).expect("stop bootstrap");
    server.await.expect("PD join").expect("PD server");
    boot
      .await
      .expect("bootstrap join")
      .expect("bootstrap server");
    Ok(())
  })
}
