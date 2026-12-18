//! Store connection single-flight cancellation: a cancelled leader must wake
//! its followers instead of leaving them pending forever.

#[path = "support/h2.rs"]
pub mod h2;

use std::{
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvClient, KvError, PdClient, RegionMeta, TiKvClient, TiKvTransport};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::metapb;
use h2::accept_handshake;
use hio::{
  IoError, Runtime,
  chan::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};

type TestResult<T = ()> = Result<T, KvError>;

/// Region covering the `x` keyspace prefix used by the mock codec.
fn region_covering_region() -> RegionMeta {
  let peer = metapb::Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  };
  RegionMeta {
    id: 101,
    start_key: b"x".to_vec(),
    end_key: b"y".to_vec(),
    epoch: metapb::RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(peer),
    peer_li: vec![peer],
    term: 1,
    store_id: 1,
    bucket: None,
  }
}

#[test]
fn store_flight_releases_follower_when_the_leader_is_cancelled() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let (blocked_tx, blocked_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    // The PD answers `GetStoreRequest` only after the leader was cancelled, so
    // the single-flight leader stays blocked for the whole exchange.
    let pd_srv = hio::try_spawn_local(async move {
      let mut srv = accept_handshake(&pd_listener).await?;
      srv.wait_data().await?;
      let _ = blocked_tx.send(());
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let boot_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bootstrap listener failed"))?;
    let boot_addr = boot_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("bootstrap address unavailable"))?;
    let boot = hio::try_spawn_local(async move {
      let _srv = accept_handshake(&boot_listener).await?;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("bootstrap server spawn failed"))?;

    let cfg = H2Cfg::default();
    let boot_channel = GrpcChannel::connect("127.0.0.1", boot_addr.port(), cfg)
      .await
      .map_err(|_| KvError::RegionError("bootstrap connect failed"))?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), cfg)
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(boot_channel), Some(boot_addr.to_string()));
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_region());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport, codec);

    let leader_client = client.clone();
    let leader = hio::spawn_local(async move {
      leader_client
        .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
        .await
    });
    let _ = blocked_rx.await;

    let follower_client = client.clone();
    let follower = hio::spawn_local(async move {
      follower_client
        .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
        .await
    });
    // Let the follower join the pending single flight before cancelling.
    sleep(Duration::from_millis(20)).await;
    leader.cancel();
    let _ = leader.await;

    let follower_out = timeout_at(Instant::now() + Duration::from_secs(2), follower).await;
    assert!(
      matches!(follower_out, Ok(Ok(Err(_)))),
      "a cancelled leader must release every follower with an error"
    );

    let _ = release_tx.send(());
    pd_srv
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    let _ = boot.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
