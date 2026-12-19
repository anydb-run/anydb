//! API v2 keyspace resolution, prefix isolation and destroy-range guards.

use std::{error, time::Instant};

use anydb_base::{
  OrgId, RootScope, TimeoutBudget, VALKEY_SPACE_IDENTITY, valkey_db_end, valkey_db_head,
  valkey_meta_prefix, valkey_version_end, valkey_version_start,
};
use anydb_kv::{
  ContextCfg, GcBound, GcCoordinator, GcDestroyTask, KvError, MIN_PHYSICAL_TABLE_ID, TxnCfg,
  resolve_keyspace, unsafe_destroy_range,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_kv_proto::keyspacepb::KeyspaceState;
use anydb_tuple::{decode_memcmp, encode_i64};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

/// Full half-open range of one physical table: next complete table id, or `u`.
fn table_range(table: i64) -> (Vec<u8>, Vec<u8>) {
  let mut start = vec![b't'];
  start.extend_from_slice(&encode_i64(table));
  let end = match table.checked_add(1) {
    Some(next) => {
      let mut end = vec![b't'];
      end.extend_from_slice(&encode_i64(next));
      end
    }
    None => vec![b't' + 1],
  };
  (start, end)
}

#[test]
fn resolve_enforces_enabled_state_and_auto_create() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let scope = RootScope::named("ks_alpha")?;
    assert!(matches!(
      resolve_keyspace(&cluster, &scope, false).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    let codec = resolve_keyspace(&cluster, &scope, true).await?;
    assert_eq!(codec.name(), "ks_alpha");
    assert_eq!(codec.prefix()[0], b'x');
    assert_eq!(codec.prefix().len(), 4);
    assert!(!codec.end_key().is_empty());

    cluster.set_keyspace_state("ks_alpha", KeyspaceState::Disabled);
    assert!(matches!(
      resolve_keyspace(&cluster, &scope, false).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pack_and_strip_never_leak_across_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let alpha = cluster.add_keyspace("ks_alpha");
    let beta = cluster.add_keyspace("ks_beta");
    assert_ne!(alpha.id, beta.id);
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;

    let logical = row_key(1024, b"row");
    let alpha_physical = alpha.pack_key(&logical);
    let beta_physical = beta.pack_key(&logical);
    assert_ne!(alpha_physical, beta_physical);
    assert_eq!(alpha.strip_key(&alpha_physical)?, logical);
    assert!(alpha.strip_key(&beta_physical).is_err());

    let range = alpha.pack_range(&row_key(1024, b"a"), b"");
    assert!(!range.start.is_empty());
    assert_eq!(range.end, alpha.end_key().to_vec());
    assert!(range.start < range.end);

    let (mce_start, mce_end) = alpha.mce_bound();
    let (prefix, _) = decode_memcmp(&mce_start)?;
    let (upper, _) = decode_memcmp(&mce_end)?;
    assert_eq!(prefix, alpha.prefix());
    assert_eq!(upper, alpha.end_key());
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn logical_key_is_physically_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    cluster.add_keyspace("ks_beta");
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;
    let key = row_key(1024, b"same");

    let mut alpha_txn = begin_mock(
      cluster.clone(),
      alpha.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    alpha_txn.put(&key, b"alpha")?;
    alpha_txn.commit().await?;

    let mut beta_txn = begin_mock(
      cluster.clone(),
      beta.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    beta_txn.put(&key, b"beta")?;
    beta_txn.commit().await?;

    let alpha_reader = begin_mock(
      cluster.clone(),
      alpha,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let beta_reader =
      begin_mock(cluster.clone(), beta, TxnCfg::new(), TimeoutBudget::empty()).await?;
    assert_eq!(alpha_reader.get(&key).await?, Some(b"alpha".to_vec()));
    assert_eq!(beta_reader.get(&key).await?, Some(b"beta".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn destroy_range_is_guarded_and_stays_inside_one_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    cluster.add_keyspace("ks_beta");
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;
    let alpha_client = MockTiKvClient::new(cluster.clone(), alpha.clone());
    let beta_client = MockTiKvClient::new(cluster.clone(), beta.clone());
    let key = row_key(1024, b"same");

    for (codec, value) in [(&alpha, b"alpha".as_slice()), (&beta, b"beta".as_slice())] {
      let mut txn = begin_mock(
        cluster.clone(),
        codec.clone(),
        TxnCfg::new(),
        TimeoutBudget::empty(),
      )
      .await?;
      txn.put(&key, value)?;
      txn.commit().await?;
    }

    let (start, end) = table_range(1024);
    unsafe_destroy_range(
      &alpha_client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    let remaining = cluster.key_li();
    assert!(!remaining.is_empty());
    for physical in remaining {
      assert!(beta.strip_key(&physical).is_ok(), "beta data disappeared");
    }

    let foreign_start = beta.pack_key(&row_key(2048, b"x"));
    assert!(matches!(
      alpha.validate_unsafe_destroy_range(&foreign_start, beta.end_key(), 1024),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    let system_start = alpha.pack_key(&row_key(5, b"x"));
    assert!(matches!(
      alpha.validate_unsafe_destroy_range(&system_start, alpha.end_key(), 1024),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    let (beta_start, beta_end) = table_range(2048);
    unsafe_destroy_range(
      &beta_client,
      &beta_start,
      &beta_end,
      1024,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn gc_coordinator_isolates_service_and_gates_destroy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    let alpha = cluster.codec("ks_alpha")?;
    let client = MockTiKvClient::new(cluster.clone(), alpha.clone());
    let coordinator = GcCoordinator::new(&alpha, 3);
    let expected = format!("anydb_ks{}_slot_3", alpha.id().get());
    assert_eq!(coordinator.service_id(), expected.as_str());
    GcCoordinator::validate_service_id(alpha.id().get(), coordinator.service_id())?;
    assert!(
      GcCoordinator::validate_service_id(alpha.id().get() + 1, coordinator.service_id()).is_err()
    );

    assert!(
      coordinator
        .advance(&cluster, 0, 60, TimeoutBudget::empty(), None)
        .await
        .is_err(),
      "a zero safe-point candidate must be rejected"
    );
    let safe_point = coordinator
      .advance(&cluster, 100, 60, TimeoutBudget::empty(), None)
      .await?;
    assert_eq!(safe_point.txn_safe_point, 100);
    assert_eq!(
      safe_point.gc_safe_point, 0,
      "advancing txn_safe_point must leave physical gc_safe_point untouched"
    );

    let blocked = GcBound {
      gc_safe_point: 100,
      txn_safe_point: 90,
    };
    let range = table_range(1024);
    let done = coordinator
      .drain_destroy(
        &client,
        GcDestroyTask {
          safe_point: blocked,
          drop_ts: 100,
          range_li: std::slice::from_ref(&range),
        },
        TimeoutBudget::empty(),
        None,
      )
      .await?;
    assert_eq!(done, 0);

    let gc_advanced = cluster.advance_gc_safe_point(alpha.id().get(), 200)?;
    assert_eq!(gc_advanced, 100);
    let eligible = GcBound {
      gc_safe_point: gc_advanced,
      txn_safe_point: safe_point.txn_safe_point,
    };
    let done = coordinator
      .drain_destroy(
        &client,
        GcDestroyTask {
          safe_point: eligible,
          drop_ts: 100,
          range_li: std::slice::from_ref(&range),
        },
        TimeoutBudget::empty(),
        None,
      )
      .await?;
    assert_eq!(done, 1);
    assert_eq!(cluster.destroy_li().len(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Physical database bounds in the current `v{org}{gen}{space}{db}` layout.
fn valkey_db_bounds(org: u64, org_gen: u64, db: u64) -> (Vec<u8>, Vec<u8>) {
  let head = valkey_db_head(OrgId::new(org), org_gen, VALKEY_SPACE_IDENTITY, db);
  let end = valkey_db_end(OrgId::new(org), org_gen, VALKEY_SPACE_IDENTITY, db);
  (head, end)
}

/// Container version bounds in the current layout.
fn valkey_version_bounds(org: u64, org_gen: u64, db: u64, version: u64) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_version_start(OrgId::new(org), org_gen, VALKEY_SPACE_IDENTITY, db, version);
  let end = valkey_version_end(OrgId::new(org), org_gen, VALKEY_SPACE_IDENTITY, db, version);
  (start, end)
}

#[test]
fn destroy_range_accepts_only_exact_valkey_database_intervals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (start, end) = valkey_db_bounds(1, 1, 2);
    codec.validate_unsafe_destroy_range(
      &codec.pack_key(&start),
      &codec.pack_key(&end),
      MIN_PHYSICAL_TABLE_ID,
    )?;
    // A range wider than one physical database must never reach the store.
    let (_, wide_end) = valkey_db_bounds(1, 1, 4);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&start),
        &codec.pack_key(&wide_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    // Crossing orgs is forbidden even when both bounds name one database.
    let (_, foreign_end) = valkey_db_bounds(2, 1, 3);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&start),
        &codec.pack_key(&foreign_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    // The reserved org can never be flushed.
    let (reserved_start, reserved_end) = valkey_db_bounds(0, 1, 2);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&reserved_start),
        &codec.pack_key(&reserved_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn destroy_range_validates_both_sql_table_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (start, end) = table_range(1024);
    let start = codec.pack_key(&start);
    codec.validate_unsafe_destroy_range(&start, &codec.pack_key(&end), MIN_PHYSICAL_TABLE_ID)?;
    // An endpoint skipping the next table would destroy a later table too.
    let (_, skip_end) = table_range(1025);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &start,
        &codec.pack_key(&skip_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    // An end bound below the start would silently re-sweep earlier data.
    let (_, lower_end) = table_range(1000);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &start,
        &codec.pack_key(&lower_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    // A system table start is rejected before its end is considered.
    let (system_start, _) = table_range(5);
    let (_, system_end) = table_range(5);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&system_start),
        &codec.pack_key(&system_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn uncontended_context_carries_no_resolved_lock_hints() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    // A fresh request starts with empty resolved/committed lock lists, so an
    // uncontended read never pays for a core-wide cache scan.
    let ctx = codec.build_context(ContextCfg {
      now: Instant::now(),
      ..ContextCfg::default()
    })?;
    assert!(ctx.resolved_lock_li.is_empty());
    assert!(ctx.committed_lock_li.is_empty());
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn destroy_range_accepts_only_exact_valkey_version_intervals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (start, end) = valkey_version_bounds(1, 1, 2, 7);
    codec.validate_unsafe_destroy_range(
      &codec.pack_key(&start),
      &codec.pack_key(&end),
      MIN_PHYSICAL_TABLE_ID,
    )?;

    let mut sub_key = start.clone();
    sub_key.push(b'D');
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&sub_key),
        &codec.pack_key(&end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));

    let (_, wide_end) = valkey_version_bounds(1, 1, 2, 8);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&start),
        &codec.pack_key(&wide_end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));

    let (reserved, _) = valkey_version_bounds(0, 1, 2, 7);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&reserved),
        &codec.pack_key(&end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));

    let meta = valkey_meta_prefix(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 2);
    assert!(matches!(
      codec.validate_unsafe_destroy_range(
        &codec.pack_key(&meta),
        &codec.pack_key(&end),
        MIN_PHYSICAL_TABLE_ID,
      ),
      Err(KvError::UnsafeDestroyRejected(_))
    ));

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let mut row = start.clone();
    row.extend_from_slice(b"D\x00\x00\x00\x00");
    txn.put(&row, b"x")?;
    txn.commit().await?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    assert!(
      !cluster
        .key_li()
        .iter()
        .any(|key| codec.strip_key(key).ok() == Some(row.as_slice()))
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
