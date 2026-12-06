//! Unit tests for the internal region-retry and primary-verification contract.

use std::{
  cell::{Cell, RefCell},
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{errorpb, metapb};
use hio::MockRuntime;

use crate::{
  error::KvError,
  mock::{MockCluster, MockTiKvClient},
  real::{RegionAttemptError, region_attempt_error, run_region_retry, verify_primary_with},
  region::{LocalRegionCache, RegionMeta},
  txn::ReadMode,
};

type TestResult = Result<(), BaseError>;

fn leader_peer() -> metapb::Peer {
  metapb::Peer {
    id: 9,
    store_id: 9,
    role: 0,
    is_witness: false,
  }
}

#[test]
fn not_leader_updates_the_cache_and_retries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"retry");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let attempt_cnt = Cell::new(0u32);
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::empty(),
      Instant::now(),
      |current| {
        attempt_cnt.set(attempt_cnt.get() + 1);
        let first = attempt_cnt.get() == 1;
        let region_id = current.id;
        async move {
          if first {
            Err(RegionAttemptError::Region(Box::new(errorpb::Error {
              not_leader: Some(Box::new(errorpb::NotLeader {
                region_id,
                leader: Some(leader_peer()),
              })),
              ..Default::default()
            })))
          } else {
            Ok(7)
          }
        }
      },
      |_key| async { Err::<RegionMeta, KvError>(KvError::RegionError("no pd")) },
    )
    .await;
    assert_eq!(out?, 7);
    assert_eq!(attempt_cnt.get(), 2);
    let Some(next) = cache.borrow().find(&key) else {
      return Err(KvError::RegionError("region evicted"));
    };
    assert_eq!(
      next.store_id, 9,
      "inline NotLeader recovery was not applied"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn server_is_busy_backs_off_and_retries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let Some(meta) = cache.find(&codec.pack_key(b"busy")) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let attempt_cnt = Cell::new(0u32);
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::empty(),
      Instant::now(),
      |_current| {
        attempt_cnt.set(attempt_cnt.get() + 1);
        let first = attempt_cnt.get() == 1;
        async move {
          if first {
            Err(RegionAttemptError::Region(Box::new(errorpb::Error {
              server_is_busy: Some(Box::new(errorpb::ServerIsBusy {
                reason: String::new(),
                backoff_ms: 1,
                estimated_wait_ms: 1,
                applied_index: 0,
              })),
              ..Default::default()
            })))
          } else {
            Ok(9)
          }
        }
      },
      |_key| async { Err::<RegionMeta, KvError>(KvError::RegionError("no pd")) },
    )
    .await;
    assert_eq!(out?, 9);
    assert_eq!(attempt_cnt.get(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn retry_stops_at_the_lock_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let Some(meta) = cache.find(&codec.pack_key(b"budget")) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let deadline = Instant::now() - Duration::from_millis(1);
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::new(None, None, Some(deadline)),
      Instant::now(),
      |_current| async move {
        Err(RegionAttemptError::Region(Box::new(errorpb::Error {
          server_is_busy: Some(Box::new(errorpb::ServerIsBusy {
            reason: String::new(),
            backoff_ms: 50,
            estimated_wait_ms: 50,
            applied_index: 0,
          })),
          ..Default::default()
        })))
      },
      |_key| async { Err::<RegionMeta, KvError>(KvError::RegionError("no pd")) },
    )
    .await;
    match out {
      Err(KvError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Lock),
      _other => return Err(KvError::RegionError("expected a lock timeout")),
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn verify_primary_surfaces_a_committed_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = codec.pack_key(b"undetermined");
    let start_ts = cluster.tso_one();
    let commit_ts = start_ts + 5;
    cluster.commit_write(
      vec![(key.clone(), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );

    let status = verify_primary_with(
      &client,
      key,
      start_ts,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    assert_eq!(status.commit_ts, commit_ts);

    let unknown_ts = cluster.tso_one();
    let status = verify_primary_with(
      &client,
      codec.pack_key(b"missing"),
      unknown_ts,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    assert_eq!(
      status.commit_ts, 0,
      "unknown transaction was reported committed"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn fatal_attempt_returns_after_one_try() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let Some(meta) = cache.find(&codec.pack_key(b"fatal")) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let attempt_cnt = Cell::new(0u32);
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::empty(),
      Instant::now(),
      |_current| {
        attempt_cnt.set(attempt_cnt.get() + 1);
        async move { Err(RegionAttemptError::Fatal(KvError::DataNotReady)) }
      },
      |_key| async { Err::<RegionMeta, KvError>(KvError::RegionError("no pd")) },
    )
    .await;
    assert!(matches!(out, Err(KvError::DataNotReady)));
    assert_eq!(attempt_cnt.get(), 1, "a fatal attempt must not be retried");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn transport_retry_depends_on_idempotence() -> TestResult {
  // Writes must never replay a transport failure.
  assert!(matches!(
    region_attempt_error(false, KvError::Grpc(GrpcError::Closed)),
    RegionAttemptError::Fatal(_)
  ));
  assert!(matches!(
    region_attempt_error(false, KvError::Grpc(GrpcError::Unavailable)),
    RegionAttemptError::Fatal(_)
  ));
  // Idempotent reads may.
  assert!(matches!(
    region_attempt_error(true, KvError::Grpc(GrpcError::Closed)),
    RegionAttemptError::Transient(_)
  ));
  assert!(matches!(
    region_attempt_error(true, KvError::Grpc(GrpcError::Unavailable)),
    RegionAttemptError::Transient(_)
  ));
  // Non-transport failures stay fatal even for reads.
  assert!(matches!(
    region_attempt_error(true, KvError::Timeout(TimeoutKind::Statement)),
    RegionAttemptError::Fatal(_)
  ));
  assert!(matches!(
    region_attempt_error(true, KvError::DataNotReady),
    RegionAttemptError::Fatal(_)
  ));
  Ok(())
}

#[test]
fn transient_attempt_is_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let Some(meta) = cache.find(&codec.pack_key(b"transient")) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let attempt_cnt = Cell::new(0u32);
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::empty(),
      Instant::now(),
      |_current| {
        attempt_cnt.set(attempt_cnt.get() + 1);
        let first = attempt_cnt.get() == 1;
        async move {
          if first {
            Err(RegionAttemptError::Transient(KvError::Grpc(
              GrpcError::Closed,
            )))
          } else {
            Ok(11)
          }
        }
      },
      |_key| async { Err::<RegionMeta, KvError>(KvError::RegionError("no pd")) },
    )
    .await;
    assert_eq!(out?, 11);
    assert_eq!(attempt_cnt.get(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn invalidated_region_refreshes_from_pd() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"refresh");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let meta = (*meta).clone();
    let cache = RefCell::new(cache);
    let attempt_cnt = Cell::new(0u32);
    let refresh_cnt = Cell::new(0u32);
    let refreshed = RegionMeta {
      id: 77,
      start_key: meta.start_key.clone(),
      end_key: meta.end_key.clone(),
      epoch: meta.epoch,
      leader: Some(leader_peer()),
      peer_li: vec![leader_peer()],
      term: 0,
      store_id: 9,
      bucket: None,
    };
    let out: Result<u32, KvError> = run_region_retry(
      &cache,
      &meta,
      TimeoutBudget::empty(),
      Instant::now(),
      |current| {
        attempt_cnt.set(attempt_cnt.get() + 1);
        let first = attempt_cnt.get() == 1;
        let region_id = current.id;
        async move {
          if first {
            Err(RegionAttemptError::Region(Box::new(errorpb::Error {
              region_not_found: Some(Box::new(errorpb::RegionNotFound { region_id })),
              ..Default::default()
            })))
          } else {
            assert_eq!(region_id, 77, "refreshed metadata was not used");
            Ok(13)
          }
        }
      },
      |_key| {
        refresh_cnt.set(refresh_cnt.get() + 1);
        let meta = refreshed.clone();
        async move { Ok(meta) }
      },
    )
    .await;
    assert_eq!(out?, 13);
    assert_eq!(attempt_cnt.get(), 2);
    assert_eq!(refresh_cnt.get(), 1, "PD refresh was not requested");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn follower_and_stale_read_select_non_leader_peer() {
  let leader = metapb::Peer {
    id: 1,
    store_id: 101,
    role: 0,
    is_witness: false,
  };
  let f1 = metapb::Peer {
    id: 2,
    store_id: 102,
    role: 0,
    is_witness: false,
  };
  let f2 = metapb::Peer {
    id: 3,
    store_id: 103,
    role: 0,
    is_witness: false,
  };
  let witness = metapb::Peer {
    id: 4,
    store_id: 104,
    role: 0,
    is_witness: true,
  };
  let multi = RegionMeta {
    id: 10,
    start_key: Vec::new(),
    end_key: Vec::new(),
    epoch: metapb::RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![leader, f1, witness, f2],
    term: 7,
    store_id: leader.store_id,
    bucket: None,
  };
  assert_eq!(multi.select_peer(ReadMode::Leader, 0), Some(&leader));
  assert_eq!(multi.select_peer(ReadMode::RcCheckTs, 1), Some(&leader));
  assert_eq!(multi.select_peer(ReadMode::Follower, 0), Some(&f1));
  assert_eq!(multi.select_peer(ReadMode::Follower, 1), Some(&f2));
  assert_eq!(multi.select_peer(ReadMode::StaleRead, 2), Some(&f1));

  let single = RegionMeta {
    peer_li: vec![leader],
    ..multi
  };
  assert_eq!(single.select_peer(ReadMode::Follower, 0), Some(&leader));
}
