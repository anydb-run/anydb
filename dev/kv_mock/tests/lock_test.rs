//! Lock resolution through `CheckTxnStatus`, `CheckSecondaryLocks` and
//! `ResolveLock`/`ResolveLockLite`.

use std::{
  error, slice,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv::{
  KvError, LockResolver, LockedKey, ResolveOutcome, ResolvedLockCache, TiKvClient, TxnCfg, TxnMode,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_kv_proto::{errorpb, kvrpcpb};
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn pessimistic_cfg() -> TxnCfg {
  TxnCfg {
    mode: TxnMode::Pessimistic,
    ..TxnCfg::new()
  }
}

#[test]
fn expired_lock_resolves_through_check_txn_status() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"expired");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"v")?;
    owner.lock(slice::from_ref(&key), false).await?;
    let locked = cluster.txn_lock_li(owner.start_ts());
    let Some(locked) = locked.into_iter().next() else {
      return Err(KvError::RegionError("missing lock"));
    };
    assert_eq!(cluster.lock_cnt(), 1);

    // Expire the owner, then let the resolver roll it back through
    // `CheckTxnStatus -> ResolveLockLite`.
    cluster.expire_lock(owner.start_ts());
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let resolver = LockResolver::new(client);
    let outcome = resolver
      .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(cluster.lock_cnt(), 0, "expired lock was not released");
    assert_eq!(resolver.cache().borrow().len(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn async_commit_secondary_resolves_through_check_secondary_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let primary = row_key(1024, b"primary");
    let secondary = row_key(1024, b"secondary");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&primary, b"p")?;
    owner.put(&secondary, b"s")?;
    owner
      .lock(&[primary.clone(), secondary.clone()], false)
      .await?;
    let start_ts = owner.start_ts();
    let Some(mut locked) = cluster.txn_lock_li(start_ts).into_iter().next() else {
      return Err(KvError::RegionError("missing lock"));
    };
    locked.use_async_commit = true;
    locked.secondary_li = vec![codec.pack_key(&secondary)];
    locked.min_commit_ts = start_ts + 7;
    locked.txn_size = 2;
    // The primary must be expired before secondaries may be probed.
    cluster.expire_lock(start_ts);

    let client = MockTiKvClient::new(cluster.clone(), codec);
    let resolver = LockResolver::new(client);
    let outcome = resolver
      .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    match outcome {
      ResolveOutcome::Committed(ts) => assert_eq!(ts, start_ts + 7),
      other => {
        return Err(KvError::RegionError(
          if other == ResolveOutcome::RolledBack {
            "async commit rolled back"
          } else {
            "unexpected outcome"
          },
        ));
      }
    }
    assert_eq!(cluster.lock_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn active_lock_backs_off_within_the_lock_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"active");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"v")?;
    owner.lock(slice::from_ref(&key), false).await?;
    let Some(locked) = cluster.txn_lock_li(owner.start_ts()).into_iter().next() else {
      return Err(KvError::RegionError("missing lock"));
    };
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let resolver = LockResolver::new(client);
    let deadline = Instant::now() + Duration::from_millis(20);
    let started = Instant::now();
    let err = match resolver
      .resolve(
        &locked,
        TimeoutBudget::new(None, None, Some(deadline)),
        Instant::now(),
        None,
      )
      .await
    {
      Err(err) => err,
      Ok(_) => return Err(KvError::RegionError("expected a lock timeout")),
    };
    let elapsed = started.elapsed();
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Lock)));
    assert!(
      elapsed >= Duration::from_millis(10),
      "resolver did not back off"
    );
    assert!(
      elapsed < Duration::from_secs(2),
      "resolver overshot the budget"
    );
    assert_eq!(cluster.lock_cnt(), 1, "an active lock must stay held");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn active_async_commit_lock_is_never_probed_or_rolled_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let primary = row_key(1024, b"async-active-primary");
    let secondary = row_key(1024, b"async-active-secondary");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&primary, b"p")?;
    owner.put(&secondary, b"s")?;
    owner
      .lock(&[primary.clone(), secondary.clone()], false)
      .await?;
    let start_ts = owner.start_ts();
    let Some(mut locked) = cluster.txn_lock_li(start_ts).into_iter().next() else {
      return Err(KvError::RegionError("missing lock"));
    };
    locked.use_async_commit = true;
    locked.secondary_li = vec![codec.pack_key(&secondary)];
    locked.min_commit_ts = start_ts + 7;
    let before = cluster.lock_cnt();

    let client = MockTiKvClient::new(cluster.clone(), codec);
    let resolver = LockResolver::new(client);
    let deadline = Instant::now() + Duration::from_millis(20);
    let err = match resolver
      .resolve(
        &locked,
        TimeoutBudget::new(None, None, Some(deadline)),
        Instant::now(),
        None,
      )
      .await
    {
      Err(err) => err,
      Ok(_) => return Err(KvError::RegionError("active async lock was resolved")),
    };
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Lock)));
    assert_eq!(
      cluster.lock_cnt(),
      before,
      "an active async-commit lock must not be rolled back"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn async_commit_with_a_missing_secondary_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let primary = row_key(1024, b"partial-primary");
    let secondary = row_key(1024, b"partial-secondary");
    let missing = row_key(1024, b"partial-missing");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&primary, b"p")?;
    owner.put(&secondary, b"s")?;
    owner
      .lock(&[primary.clone(), secondary.clone()], false)
      .await?;
    let start_ts = owner.start_ts();
    let Some(mut locked) = cluster.txn_lock_li(start_ts).into_iter().next() else {
      return Err(KvError::RegionError("missing lock"));
    };
    locked.use_async_commit = true;
    locked.secondary_li = vec![codec.pack_key(&secondary), codec.pack_key(&missing)];
    locked.min_commit_ts = start_ts + 7;
    cluster.expire_lock(start_ts);

    let client = MockTiKvClient::new(cluster.clone(), codec);
    let resolver = LockResolver::new(client);
    let outcome = resolver
      .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(cluster.lock_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn lock_cache_partitions_by_read_timestamp() {
  // A fresh request-scoped cache carries no hints until a lock is resolved, so
  // an uncontended request never attaches a resolved-lock payload.
  let fresh = ResolvedLockCache::new();
  assert!(fresh.bypass_start_li(30).is_empty());
  assert!(fresh.access_start_li(30).is_empty());

  let mut cache = ResolvedLockCache::new();
  cache.insert(10, ResolveOutcome::Committed(20));
  cache.insert(11, ResolveOutcome::Committed(40));
  cache.insert(12, ResolveOutcome::RolledBack);

  // Visible commit: TiKV must read the value through `access_locks`, so the
  // start_ts must NOT be bypassed.
  let access = cache.access_start_li(30);
  assert_eq!(access, vec![10]);
  let bypass = cache.bypass_start_li(30);
  assert!(bypass.contains(&11));
  assert!(bypass.contains(&12));
  assert!(!bypass.contains(&10));
  // Wire values are start timestamps, never commit timestamps.
  assert!(!bypass.contains(&20));
  assert!(!access.contains(&20));

  // A write RPC has read_ts == 0: no resolved-lock hint may be attached, or a
  // stale hint from an earlier read would leak into every write.
  assert!(cache.access_start_li(0).is_empty());
  assert!(cache.bypass_start_li(0).is_empty());
}

#[test]
fn assertion_failed_maps_to_conflict() {
  let error = kvrpcpb::KeyError {
    assertion_failed: Some(Box::new(kvrpcpb::AssertionFailed::default())),
    ..Default::default()
  };
  assert!(matches!(TiKvClient::key_error(error), KvError::Conflict));
}

#[test]
fn retryable_key_error_maps_to_conflict() {
  let error = kvrpcpb::KeyError {
    retryable: String::from("lock wait timeout"),
    ..Default::default()
  };
  assert!(matches!(TiKvClient::key_error(error), KvError::Conflict));
}

#[test]
fn abort_key_error_maps_to_region_error() {
  let error = kvrpcpb::KeyError {
    abort: String::from("region unavailable"),
    ..Default::default()
  };
  assert!(matches!(
    TiKvClient::key_error(error),
    KvError::RegionError("tikv aborted the request")
  ));
}

#[test]
fn shared_lock_key_errors_map_to_their_client_variants() {
  let upgrade = kvrpcpb::KeyError {
    lock_upgrade_conflict: Some(Box::new(kvrpcpb::LockUpgradeConflict {
      key: b"k".to_vec(),
      start_ts: 7,
      owner_start_ts: 9,
      reason: kvrpcpb::LockUpgradeConflictReason::SecondUpgrader as i32,
    })),
    ..Default::default()
  };
  assert!(matches!(
    TiKvClient::key_error(upgrade),
    KvError::LockUpgradeConflict
  ));

  let lost = kvrpcpb::KeyError {
    shared_lock_lost: Some(Box::new(kvrpcpb::SharedLockLost {
      key: b"k".to_vec(),
      start_ts: 7,
    })),
    ..Default::default()
  };
  assert!(matches!(
    TiKvClient::key_error(lost),
    KvError::SharedLockLost
  ));
}

#[test]
fn incompatible_request_keeps_its_structured_range() {
  let info = errorpb::IncompatibleRequest {
    reason: errorpb::IncompatibleRequestReason::TxnProtocolVersionOutOfRange as i32,
    message: String::from("unsupported"),
    provided_txn_protocol_version: 2,
    min_compatible_txn_protocol_version: 0,
    max_compatible_txn_protocol_version: 1,
  };
  let error = KvError::incompatible(&info);
  assert!(!error.is_retryable());
  match error {
    KvError::IncompatibleRequest(info) => {
      assert_eq!(info.provided, 2);
      assert_eq!(info.min_compatible, 0);
      assert_eq!(info.max_compatible, 1);
    }
    other => panic!("unexpected error {other:?}"),
  }
}

#[test]
fn lock_info_unpacks_shared_holder_recursively() {
  let inner = kvrpcpb::LockInfo {
    key: b"foreign".to_vec(),
    primary_lock: b"foreign-primary".to_vec(),
    lock_version: 7,
    lock_type: kvrpcpb::Op::SharedLock as i32,
    ..Default::default()
  };
  let outer = kvrpcpb::LockInfo {
    key: b"container".to_vec(),
    shared_lock_li: vec![inner],
    ..Default::default()
  };
  let view = LockedKey::from_info(&outer);
  assert_eq!(view.shared_lock_li.len(), 1);
  assert_eq!(view.shared_lock_li[0].lock_ts, 7);
  assert_eq!(view.shared_lock_li[0].primary, b"foreign-primary".to_vec());
}

#[test]
fn shared_lock_container_resolves_every_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared-resolve");
    let mut left = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    left.ensure_primary(&key);
    left.lock_shared(slice::from_ref(&key), false).await?;
    let mut right = begin_mock(
      cluster.clone(),
      codec.clone(),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    right.ensure_primary(&key);
    right.lock_shared(slice::from_ref(&key), false).await?;
    cluster.expire_lock(left.start_ts());
    cluster.expire_lock(right.start_ts());

    // TiKV reports a shared-lock container with one nested holder per
    // transaction; the resolver must clear both instead of the empty container.
    let container = cluster
      .lock_container(&codec.pack_key(&key))
      .ok_or(KvError::RegionError("missing shared-lock container"))?;
    assert_eq!(container.shared_lock_li.len(), 2);
    let resolver = LockResolver::new(MockTiKvClient::new(cluster.clone(), codec));
    let outcome = resolver
      .resolve(&container, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(cluster.lock_cnt(), 0, "a shared holder survived resolution");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
