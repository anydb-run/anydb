//! `GrpcCdcSource` failure paths: empty discovery and failed re-registration.

use std::{
  net::Ipv4Addr,
  time::{Duration, Instant},
};

use anydb_kv::{CdcSource, KvError};
use anydb_kv_proto::{metapb, pdpb};
use hio::{IoError, Runtime, chan::oneshot, tcp::listen, time::timeout_at};
use hio_trait::ErrorKind;
use prost::Message;

use super::{
  cdc::{connect_pd, poll_req, source},
  support::{
    H2Server, TestResult, bootstrap_channel, encode, error_event, ok_header, region, scan_resp,
    send_unary,
  },
};

#[test]
fn register_all_rejects_an_empty_region_scan() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd bind failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd addr failed"))?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, raw) = srv.next_grpc_msg().await?;
      pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      send_unary(&mut srv, stream_id, &scan_resp(Vec::new())).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd spawn failed"))?;
    let pd = connect_pd(pd_addr).await?;
    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let source = source(pd, bootstrap)?;

    let poll = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req(b"a".to_vec(), b"z".to_vec())),
    )
    .await;
    let err = match poll {
      Ok(Err(err)) => err,
      Ok(Ok(_)) => return Err(KvError::Cdc("an empty scan must fail discovery")),
      Err(_) => return Err(KvError::Cdc("empty discovery poll timed out")),
    };
    assert!(matches!(&err, KvError::Cdc(message) if message.contains("no region")));

    let _ = boot_stop_tx.send(());
    let _ = stop_tx.send(());
    let _ = boot.await;
    let _ = pd_server.await;
    Ok(())
  })
}

#[test]
fn recover_region_reports_a_failed_reregistration() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd bind failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd addr failed"))?;
    let store_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("store bind failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store addr failed"))?
      .to_string();

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let start = encode(b"a");
    let end = encode(b"z");

    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..5 {
        let (stream_id, raw) = srv.next_grpc_msg().await?;
        srv.send_head(stream_id, false).await?;
        match step {
          1 | 3 => {
            pdpb::GetStoreRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            // The first store resolves; the recovery child's store does not.
            let store = (step == 1).then(|| metapb::Store {
              id: 1,
              address: store_addr.clone(),
              ..metapb::Store::default()
            });
            let resp = pdpb::GetStoreResponse {
              header: Some(ok_header()),
              store,
            };
            srv.send_msg(stream_id, &resp).await?;
          }
          _ => {
            pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let region_li = match step {
              0 => vec![region(10, start.clone(), end.clone(), 1)],
              2 => vec![region(20, start.clone(), end.clone(), 2)],
              _ => Vec::new(),
            };
            srv.send_msg(stream_id, &scan_resp(region_li)).await?;
          }
        }
        srv.send_head(stream_id, true).await?;
      }
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd spawn failed"))?;

    let (store_stop_tx, store_stop_rx) = oneshot::channel::<()>();
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &error_event(10)).await?;
      let _ = store_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store spawn failed"))?;

    let pd = connect_pd(pd_addr).await?;
    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let source = source(pd, bootstrap)?;

    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req(b"a".to_vec(), b"z".to_vec())),
    )
    .await;
    let first = match first {
      Ok(result) => result,
      Err(_) => return Err(KvError::Cdc("recovery poll timed out")),
    };
    assert!(first.is_err(), "a failed re-registration must surface");

    // The failed pass cleared `registry_ready`, so the next poll repeats full
    // discovery instead of trusting the partial registry.
    let second = match timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req(b"a".to_vec(), b"z".to_vec())),
    )
    .await
    {
      Ok(result) => result,
      Err(_) => return Err(KvError::Cdc("second poll timed out")),
    };
    assert!(matches!(&second, Err(KvError::Cdc(message)) if message.contains("no region")));

    let _ = boot_stop_tx.send(());
    let _ = store_stop_tx.send(());
    let _ = stop_tx.send(());
    let _ = boot.await;
    let _ = store_server.await;
    let _ = pd_server.await;
    Ok(())
  })
}
