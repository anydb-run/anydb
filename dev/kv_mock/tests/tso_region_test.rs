//! TSO micro-batching, region cache refresh and single-flight coalescing.

#[path = "support/h2.rs"]
pub mod h2;

use std::{cell::Cell, collections::BTreeMap, error, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_base::TimeoutKind;
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv::{
  BucketMeta, KvError, LocalRegionCache, PdClient, RegionRecovery, TsoAlloc, TsoBatcher, TsoCfg,
  TsoSource, recover_region_error,
};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::{errorpb, metapb, pdpb};
use h2::H2Server;
use hio::{IoError, MockRuntime, Runtime, chan::oneshot, tcp::listen, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;
#[test]
fn concurrent_tso_coalesce_and_stay_monotonic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let batcher = TsoBatcher::new(cluster.clone());
    let mut handle_li = Vec::new();
    for _ in 0..50 {
      let batcher = batcher.clone();
      handle_li.push(hio::spawn_local(async move { batcher.tso().await }));
    }
    let mut ts_li = Vec::new();
    for handle in handle_li {
      match handle.await {
        Ok(Ok(ts)) => ts_li.push(ts),
        _ => return Err(KvError::RegionError("tso task failed")),
      }
    }
    assert_eq!(cluster.tso_batch_cnt(), 1, "expected one PD TSO RPC");
    ts_li.sort_unstable();
    ts_li.dedup();
    assert_eq!(ts_li.len(), 50);
    for pair in ts_li.windows(2) {
      assert!(pair[0] < pair[1], "timestamps must be strictly increasing");
    }
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}
#[test]
fn region_cache_refreshes_after_a_split() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let left = codec.pack_key(b"a");
    let right = codec.pack_key(b"z");
    let Some(old) = cache.find(&left) else {
      return Err(KvError::RegionError("missing region before split"));
    };
    let Some(right_old) = cache.find(&right) else {
      return Err(KvError::RegionError("missing region before split"));
    };
    assert_eq!(right_old.id, old.id);

    let split = codec.pack_key(b"m");
    assert!(cluster.split_region(&split).is_some());
    cache.invalidate(old.id);
    cluster.fill_cache(&mut cache);
    let Some(left_region) = cache.find(&left) else {
      return Err(KvError::RegionError("missing left region"));
    };
    let Some(right_region) = cache.find(&right) else {
      return Err(KvError::RegionError("missing right region"));
    };
    assert_ne!(left_region.id, right_region.id);
    assert_eq!(
      cache.by_id(left_region.id).map(|meta| meta.id),
      Some(left_region.id)
    );
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}
#[test]
fn not_leader_updates_the_cache_without_pd() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"route");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let leader = metapb::Peer {
      id: 9,
      store_id: 9,
      role: 0,
      is_witness: false,
    };
    let error = errorpb::Error {
      not_leader: Some(Box::new(errorpb::NotLeader {
        region_id: meta.id,
        leader: Some(leader),
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error).expect("leader recovery"),
      RegionRecovery::LeaderChanged
    );
    let Some(next) = cache.find(&key) else {
      return Err(KvError::RegionError("region evicted"));
    };
    assert_eq!(next.id, meta.id);
    assert_eq!(next.store_id, 9);
    assert_eq!(next.leader.map(|peer| peer.store_id), Some(9));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn epoch_not_match_inserts_current_region_inline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let start = codec.pack_key(b"");
    let end = codec.pack_key(b"zzz");
    let Some(meta) = cache.find(&start) else {
      return Err(KvError::RegionError("missing region"));
    };
    let mut encoded_start = Vec::new();
    anydb_tuple::encode_memcmp(&start, &mut encoded_start);
    let mut encoded_end = Vec::new();
    anydb_tuple::encode_memcmp(&end, &mut encoded_end);
    let region = metapb::Region {
      id: 55,
      start_key: encoded_start,
      end_key: encoded_end,
      region_epoch: Some(metapb::RegionEpoch {
        conf_ver: 2,
        version: 2,
      }),
      peer_li: vec![metapb::Peer {
        id: 1,
        store_id: 3,
        role: 0,
        is_witness: false,
      }],
      encryption_meta: Vec::new(),
      is_in_flashback: false,
      flashback_start_ts: 0,
    };
    let error = errorpb::Error {
      epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
        current_region_li: vec![region],
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error).expect("epoch recovery"),
      RegionRecovery::EpochChanged
    );
    let Some(next) = cache.find(&codec.pack_key(b"a")) else {
      return Err(KvError::RegionError("inline region missing"));
    };
    assert_eq!(next.id, 55);
    assert_eq!(next.store_id, 3);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn bucket_version_not_match_updates_boundary_and_split() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"bucket");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let split = codec.pack_key(b"m");
    let mut encoded = Vec::new();
    anydb_tuple::encode_memcmp(&split, &mut encoded);
    let error = errorpb::Error {
      bucket_version_not_match: Some(Box::new(errorpb::BucketVersionNotMatch {
        version: 7,
        key_li: vec![encoded],
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error).expect("bucket recovery"),
      RegionRecovery::BucketChanged
    );
    let Some(next) = cache.by_id(meta.id) else {
      return Err(KvError::RegionError("region evicted"));
    };
    let Some(bucket) = next.bucket.as_ref() else {
      return Err(KvError::RegionError("bucket missing"));
    };
    assert_eq!(bucket.version, 7);
    assert_eq!(bucket.key_li, vec![split.clone()]);
    let sub_li = bucket.sub_range_li(&codec.pack_key(b"a"), &codec.pack_key(b"z"));
    assert_eq!(sub_li.len(), 2);
    assert_eq!(sub_li[1].0, split);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn bucket_meta_splits_only_inside_the_requested_range() {
  let bucket = BucketMeta {
    version: 3,
    key_li: vec![
      Vec::new(),
      b"b".to_vec(),
      b"d".to_vec(),
      b"z".to_vec(),
      Vec::new(),
    ],
  };
  let sub_li = bucket.sub_range_li(b"a", b"e");
  assert_eq!(
    sub_li,
    vec![
      (b"a".to_vec(), b"b".to_vec()),
      (b"b".to_vec(), b"d".to_vec()),
      (b"d".to_vec(), b"e".to_vec())
    ]
  );
  assert!(bucket.sub_range_li(b"e", b"e").is_empty());
}

/// Number of polls one probe batch stays on the wire.
const PROBE_YIELD_CNT: u32 = 8;

/// TSO source that keeps each batch in flight across several polls.
#[derive(Default)]
struct ProbeSource {
  call_cnt: Cell<u32>,
  active_cnt: Cell<u32>,
  peak_cnt: Cell<u32>,
  next: Cell<u64>,
}

impl TsoSource for ProbeSource {
  async fn tso_batch(&self, count: u32) -> Result<TsoAlloc, KvError> {
    let call_idx = self.call_cnt.get();
    self.call_cnt.set(call_idx.saturating_add(1));
    // Allocate by dispatch order so pipelined batches keep increasing
    // timestamps even when they resume in a different order.
    let logical_end = self.next.get().saturating_add(u64::from(count));
    self.next.set(logical_end);
    let active = self.active_cnt.get().saturating_add(1);
    self.active_cnt.set(active);
    self.peak_cnt.set(self.peak_cnt.get().max(active));
    for _ in 0..PROBE_YIELD_CNT {
      yield_now().await;
    }
    self.active_cnt.set(active - 1);
    Ok(TsoAlloc {
      physical: 1,
      logical_end,
      suffix_bit: 0,
    })
  }
}

#[test]
fn tso_batcher_pipelines_batches_on_one_ordered_stream() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = Rc::new(ProbeSource::default());
    let batcher = TsoBatcher::new(Rc::clone(&source));
    let first_batcher = batcher.clone();
    let first = hio::spawn_local(async move { first_batcher.tso().await });
    // The second caller waits until the first batch is on the wire, then asks
    // for a timestamp. With the default depth two it must overlap on the same
    // ordered stream, while the batcher still delivers results in order.
    let second_batcher = batcher.clone();
    let second_source = Rc::clone(&source);
    let second = hio::spawn_local(async move {
      for _ in 0..4096 {
        if second_source.active_cnt.get() > 0 {
          break;
        }
        yield_now().await;
      }
      assert!(
        second_source.active_cnt.get() > 0,
        "first batch never started"
      );
      second_batcher.tso().await
    });
    let first_ts = first
      .await
      .map_err(|_| KvError::RegionError("tso task join failed"))??;
    let second_ts = second
      .await
      .map_err(|_| KvError::RegionError("tso task join failed"))??;
    assert!(second_ts > first_ts, "timestamps must stay monotonic");
    assert_eq!(source.call_cnt.get(), 2, "each caller got a timestamp");
    assert_eq!(
      source.peak_cnt.get(),
      2,
      "default depth must keep both batches in flight on one ordered stream"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_depth_one_serializes_batch_on_one_ordered_stream() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = Rc::new(ProbeSource::default());
    let cfg = TsoCfg::default()
      .with_inflight_depth(1)
      .with_max_batch_wait(Duration::ZERO);
    let batcher = TsoBatcher::with_cfg(Rc::clone(&source), cfg);
    let first_batcher = batcher.clone();
    let first = hio::spawn_local(async move { first_batcher.tso().await });
    // With depth one the second caller must wait for the first batch instead of
    // overlapping on the ordered stream.
    let second_batcher = batcher.clone();
    let second_source = Rc::clone(&source);
    let second = hio::spawn_local(async move {
      for _ in 0..4096 {
        if second_source.active_cnt.get() > 0 {
          break;
        }
        yield_now().await;
      }
      assert!(
        second_source.active_cnt.get() > 0,
        "first batch never started"
      );
      second_batcher.tso().await
    });
    let first_ts = first
      .await
      .map_err(|_| KvError::RegionError("tso task join failed"))??;
    let second_ts = second
      .await
      .map_err(|_| KvError::RegionError("tso task join failed"))??;
    assert!(second_ts > first_ts, "timestamps must stay monotonic");
    assert_eq!(source.call_cnt.get(), 2, "each caller got a timestamp");
    assert_eq!(
      source.peak_cnt.get(),
      1,
      "depth one must not overlap batches"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Failure kind one [`FailSource`] batch returns.
#[derive(Clone, Copy)]
enum FailKind {
  Timeout,
  Unavailable,
}

/// TSO source that always fails with a fixed error category.
struct FailSource {
  kind: FailKind,
}

impl TsoSource for FailSource {
  async fn tso_batch(&self, _count: u32) -> Result<TsoAlloc, KvError> {
    match self.kind {
      FailKind::Timeout => Err(KvError::Timeout(TimeoutKind::Transaction)),
      FailKind::Unavailable => Err(KvError::Grpc(GrpcError::Unavailable)),
    }
  }
}

#[test]
fn tso_batcher_preserves_the_source_failure_kind() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let batcher = TsoBatcher::new(FailSource {
      kind: FailKind::Timeout,
    });
    match batcher.tso().await {
      Err(KvError::Timeout(TimeoutKind::Transaction)) => {}
      _ => return Err(KvError::RegionError("expected the timeout kind")),
    }
    let batcher = TsoBatcher::new(FailSource {
      kind: FailKind::Unavailable,
    });
    match batcher.tso().await {
      Err(KvError::Grpc(GrpcError::Unavailable)) => {}
      _ => return Err(KvError::RegionError("expected the grpc category")),
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tso_batcher_resets_the_gate_between_low_concurrency_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = Rc::new(ProbeSource::default());
    let batcher = TsoBatcher::new(Rc::clone(&source));
    let first = batcher.tso().await?;
    let second = batcher.tso().await?;
    assert!(second > first, "timestamps must stay strictly increasing");
    assert_eq!(source.call_cnt.get(), 2);
    assert_eq!(source.peak_cnt.get(), 1, "sequential calls never overlap");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// One PD member advertising `addr` as the leader.
fn pd_member(addr: &str) -> pdpb::Member {
  pdpb::Member {
    name: String::from("pd"),
    member_id: 1,
    peer_url_li: Vec::new(),
    client_url_li: vec![format!("http://{addr}")],
    leader_priority: 0,
    deploy_path: String::new(),
    binary_version: String::new(),
    git_hash: String::new(),
    dc_location: String::new(),
  }
}

fn ok_header() -> pdpb::ResponseHeader {
  pdpb::ResponseHeader {
    cluster_id: 21,
    error: None,
  }
}

/// One healthy stores response carrying a single store.
fn store_msg(id: u64, addr: &str) -> pdpb::GetAllStoresResponse {
  pdpb::GetAllStoresResponse {
    header: Some(ok_header()),
    store_li: vec![metapb::Store {
      id,
      address: addr.to_owned(),
      state: metapb::StoreState::Up as i32,
      label_li: Vec::new(),
      version: String::new(),
      peer_address: String::new(),
      status_address: String::new(),
      git_hash: String::new(),
      start_timestamp: 0,
      deploy_path: String::new(),
      last_heartbeat: 0,
      physically_destroyed: false,
      node_state: 0,
    }],
  }
}

fn member_msg(addr: &str) -> pdpb::GetMembersResponse {
  pdpb::GetMembersResponse {
    header: Some(ok_header()),
    member_li: Vec::new(),
    leader: Some(pd_member(addr)),
    etcd_leader: None,
    tso_allocator_leader: BTreeMap::new(),
  }
}

#[test]
fn pd_follow_leader_probes_endpoint_when_current_member_is_dead() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let endpoint_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let endpoint_addr = endpoint_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?
      .to_string();
    // The endpoint answers GET_MEMBERS, then serves the retried call on the
    // leader connection it opened.
    let leader_url_addr = endpoint_addr.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let endpoint = hio::try_spawn_local(async move {
      let addr = leader_url_addr;
      let (stream, _peer) = endpoint_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &member_msg(&addr)).await?;
      srv.send_head(stream_id, true).await?;

      let (stream, _peer) = endpoint_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &store_msg(7, &addr)).await?;
      srv.send_head(stream_id, true).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd endpoint spawn failed"))?;

    // The current member completes its handshake and then dies, so only
    // probing the configured endpoint can discover the leader.
    let dead_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let dead_addr = dead_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let dead = hio::try_spawn_local(async move {
      let (stream, _peer) = dead_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("dead member spawn failed"))?;

    let channel = GrpcChannel::connect("127.0.0.1", dead_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("dead member connect failed"))?;
    let pd = PdClient::with_channel(channel, 21, endpoint_addr.clone());
    let store_li = pd.get_all_store().await?;
    assert_eq!(store_li.len(), 1);
    assert_eq!(store_li[0].id, 7);
    // The redirect replaced the leader with the URL PD reported.
    assert_eq!(pd.leader_addr(), format!("http://{endpoint_addr}"));

    dead
      .await
      .map_err(|_| KvError::RegionError("dead member join failed"))?
      .map_err(|_| KvError::RegionError("dead member io failed"))?;
    let _ = stop_tx.send(());
    endpoint
      .await
      .map_err(|_| KvError::RegionError("pd endpoint join failed"))?
      .map_err(|_| KvError::RegionError("pd endpoint io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_rpc_retries_after_a_leader_redirect() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let leader_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let leader_addr = leader_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?
      .to_string();
    // The real leader answers only the retried call.
    let redirect_addr = leader_addr.clone();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let leader = hio::try_spawn_local(async move {
      let addr = leader_addr;
      let (stream, _peer) = leader_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &store_msg(9, &addr)).await?;
      srv.send_head(stream_id, true).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("leader pd spawn failed"))?;

    let stale_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let stale_addr = stale_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    // Send gRPC UNAVAILABLE to trigger rediscovery. A PD header error is a
    // business rejection, even when its message happens to say "not leader".
    let redirect = redirect_addr.clone();
    let (stale_stop_tx, stale_stop_rx) = oneshot::channel::<()>();
    let stale = hio::try_spawn_local(async move {
      let (stream, _peer) = stale_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv
        .send_trailer_status(stream_id, "14", "not leader")
        .await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &member_msg(&redirect)).await?;
      srv.send_head(stream_id, true).await?;
      let _ = stale_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("stale pd spawn failed"))?;

    let channel = GrpcChannel::connect("127.0.0.1", stale_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("stale member connect failed"))?;
    let pd = PdClient::with_channel(channel, 21, String::from("127.0.0.1:1"));
    let store_li = pd.get_all_store().await?;
    assert_eq!(store_li.len(), 1);
    assert_eq!(store_li[0].id, 9);
    assert_eq!(pd.leader_addr(), format!("http://{redirect_addr}"));

    let _ = stale_stop_tx.send(());
    let _ = stop_tx.send(());
    stale
      .await
      .map_err(|_| KvError::RegionError("stale pd join failed"))?
      .map_err(|_| KvError::RegionError("stale pd io failed"))?;
    leader
      .await
      .map_err(|_| KvError::RegionError("leader pd join failed"))?
      .map_err(|_| KvError::RegionError("leader pd io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pd_tso_stream_times_out_when_the_leader_stalls() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    // Accept the TSO stream and answer its head, but never send a timestamp.
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let (stream, _peer) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd tso server spawn failed"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd tso connect failed"))?;
    let pd = PdClient::with_channel(channel, 21, addr.to_string());
    match pd.tso_batch(1).await {
      Err(KvError::Timeout(TimeoutKind::Statement)) => {}
      _ => return Err(KvError::RegionError("expected the pd tso deadline")),
    }
    let _ = stop_tx.send(());
    srv
      .await
      .map_err(|_| KvError::RegionError("pd tso server join failed"))?
      .map_err(|_| KvError::RegionError("pd tso server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
