//! A leaderless region must surface a retryable error instead of a scan hole.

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
use hio::{IoError, Runtime, chan::oneshot, tcp::listen, time::timeout_at};
use support::{H2Server, bootstrap_channel, region, scan_range, scan_resp, send_unary};

#[test]
fn leaderless_region_is_retried_instead_of_skipped() -> support::TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();

    // A region whose leader and peers are both unknown leaves a hole in the
    // key space; the source must not advance past it.
    let (pd_a, pd_z) = (a.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = scan_range(&raw)?;
      let mut ownerless = region(10, pd_a, pd_z, 1);
      ownerless.leader = None;
      if let Some(region) = ownerless.region.as_mut() {
        region.peer_li.clear();
      }
      send_unary(&mut srv, id, &scan_resp(vec![ownerless])).await?;
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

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

    let error = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("leaderless poll timed out"))?
    .expect_err("a leaderless region must not be skipped");
    assert!(
      matches!(error, KvError::RegionError(msg) if msg.contains("leader")),
      "the failure must stay a retryable region error"
    );

    let _ = pd_stop_tx.send(());
    let _ = boot_stop_tx.send(());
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
