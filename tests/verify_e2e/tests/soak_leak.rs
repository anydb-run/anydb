//! Sustained soak and resource-leak verification.
//!
//! The tests drive deterministic mock storage through thousands of mixed OLTP
//! statements, DDL, savepoints, `LISTEN`/`NOTIFY`, timeout aborts, Tier-2
//! session churn and idle-connection park/resume cycles. Every test ends by
//! asserting the owned counters are back at zero: no pessimistic lock, no
//! Tier-2 session, no idle slot and no resident auto-increment window beyond
//! the configured cap.

use std::{
  rc::Rc,
  slice,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup, tier2::Tier2State};
use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  DatabaseId, LockStrength, LockWait, SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT, TenantId, TimeoutBudget, TimeoutCeiling,
};
use anydb_kv::{KeyspaceCodec, KvBackend, MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_verify_e2e::{
  DeterministicRng, TestResult, VerifyError, exec_sql, loopback_pair, message, mock_runtime,
};
use hio::{idle::idle_set_with, slab::SLOT_PER_PAGE};

/// Builds one logical soak key without a per-iteration heap string.
fn soak_key(slot: u16, out: &mut Vec<u8>) {
  out.clear();
  out.extend_from_slice(b"soak/key/");
  out.extend_from_slice(&slot.to_le_bytes());
}

/// Runs one savepoint round trip and verifies the outer write survived.
async fn savepoint_round_trip(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  key: &[u8],
  seq: u64,
) -> Result<(), VerifyError> {
  let mut txn = SqlTxn::begin(
    KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
    SqlTxnCfg::new(),
  )
  .await?;
  txn.put(key, b"outer")?;
  txn.savepoint("s1")?;
  txn.put(key, b"inner")?;
  let report = txn.rollback_to_savepoint("s1").await?;
  assert_eq!(report.removed_write_n, 1);
  txn.put(key, &seq.to_le_bytes())?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn mixed_oltp_ddl_and_notify_soak_leaves_no_lock() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, database, role.clone()).identity.clone();
    let mut listener_session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut ddl_session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec_sql(&mut listener_session, "LISTEN soak_chan").await?;

    let cluster = engine.mock_cluster().expect("mock engine").clone();
    let codec = engine.keyspace.clone();
    let mut rng = DeterministicRng::new(0xC0FF_EE35);
    let mut key = Vec::with_capacity(24);
    let mut table_name = String::new();
    let mut notify_cnt = 0_u64;
    let mut ddl_cnt = 0_u64;

    for step in 1..=3_000_u64 {
      soak_key((rng.below(128)) as u16, &mut key);
      match rng.below(6) {
        0 => {
          let mut txn = SqlTxn::begin(
            KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
            SqlTxnCfg::new().optimistic(),
          )
          .await?;
          txn.put(&key, &step.to_le_bytes())?;
          txn.commit().await?;
        }
        1 => {
          let mut txn = SqlTxn::begin(
            KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
            SqlTxnCfg::new().optimistic(),
          )
          .await?;
          let _ = txn.get(&key).await?;
          txn.put(&key, &step.to_le_bytes())?;
          txn.commit().await?;
        }
        2 => {
          let mut txn = SqlTxn::begin(
            KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
            SqlTxnCfg::new().optimistic(),
          )
          .await?;
          txn.delete(&key)?;
          txn.commit().await?;
        }
        3 => {
          let mut txn = SqlTxn::begin(
            KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
            SqlTxnCfg::new().optimistic(),
          )
          .await?;
          let _ = txn.get(&key).await?;
          txn.rollback().await?;
        }
        4 => savepoint_round_trip(&cluster, &codec, &key, step).await?,
        _ => {
          let mut txn = SqlTxn::begin(
            KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
            SqlTxnCfg::new().optimistic(),
          )
          .await?;
          txn.notify(b"soak-tick".to_vec())?;
          let outcome = txn.commit().await?;
          assert_eq!(outcome.notice_li.len(), 1);
        }
      }
      // A committed or rolled-back transaction never leaves a lock behind.
      assert_eq!(cluster.lock_cnt(), 0, "lock leaked at step {step}");

      if step % 300 == 0 {
        exec_sql(&mut ddl_session, "NOTIFY soak_chan, 'tick'").await?;
        let notification_li = listener_session.take_notification_li();
        assert!(
          notification_li
            .iter()
            .any(|(channel, payload)| channel == "soak_chan" && payload == "tick"),
          "LISTEN/NOTIFY did not deliver at step {step}"
        );
        notify_cnt += 1;
      }
      if step % 750 == 0 {
        table_name.clear();
        table_name.push_str("soak_ddl_");
        table_name.push_str(&(step / 750).to_string());
        let create = format!("CREATE TABLE {table_name} (id int8, v text)");
        exec_sql(&mut ddl_session, &create).await?;
        let insert = format!("INSERT INTO {table_name} (id, v) VALUES (1, 'x')");
        exec_sql(&mut ddl_session, &insert).await?;
        ddl_cnt += 1;
      }
    }
    assert!(notify_cnt >= 10);
    assert!(ddl_cnt >= 4);
    assert_eq!(cluster.lock_cnt(), 0, "final lock leak");
    // Two live sessions own exactly two Tier-2 entries.
    assert_eq!(engine.tier2.session_cnt(), 2);
    drop(listener_session);
    drop(ddl_session);
    assert_eq!(engine.tier2.session_cnt(), 0, "Tier-2 session leaked");
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn timeout_and_lock_rollback_release_every_lock() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let past = Instant::now() - Duration::from_millis(5);
    let case_li = [
      (
        TimeoutBudget::new(Some(past), None, None),
        SQLSTATE_QUERY_CANCELED,
      ),
      (
        TimeoutBudget::new(None, None, Some(past)),
        SQLSTATE_LOCK_NOT_AVAILABLE,
      ),
      (
        TimeoutBudget::new(None, Some(past), None),
        SQLSTATE_TRANSACTION_TIMEOUT,
      ),
    ];
    for (budget, code) in case_li {
      let mut txn = SqlTxn::begin(
        KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
        SqlTxnCfg::new().with_budget(budget),
      )
      .await?;
      let err = txn
        .get(b"soak/timeout")
        .await
        .err()
        .ok_or_else(|| message("missing timeout"))?;
      assert_eq!(err.sqlstate(), code);
      txn.rollback().await?;
      assert_eq!(cluster.lock_cnt(), 0);
    }
    let mut txn = SqlTxn::begin(
      KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
      SqlTxnCfg::new().with_idle_deadline(Some(past)),
    )
    .await?;
    let err = txn
      .get(b"soak/idle")
      .await
      .err()
      .ok_or_else(|| message("missing idle timeout"))?;
    assert_eq!(err.sqlstate(), SQLSTATE_IDLE_IN_TXN_TIMEOUT);
    txn.rollback().await?;

    // Pessimistic contention: the waiter's lock budget expires, its own lock
    // is released, and the owner's lock survives until its explicit rollback.
    let owner_key = b"soak/lock/owner".to_vec();
    let waiter_key = b"soak/lock/waiter".to_vec();
    let mut owner = SqlTxn::begin(
      KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
      SqlTxnCfg::new().pessimistic(),
    )
    .await?;
    owner
      .lock_key_li(
        slice::from_ref(&owner_key),
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(cluster.lock_cnt(), 1);

    // The window only has to outlive the uncontended first lock; the contended
    // call still backs off for the whole budget before reporting `55P03`.
    let deadline = Instant::now() + Duration::from_millis(200);
    let mut waiter = SqlTxn::begin(
      KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
      SqlTxnCfg::new()
        .pessimistic()
        .with_budget(TimeoutBudget::new(None, None, Some(deadline))),
    )
    .await?;
    // The waiter first holds its own lock, so the timeout path below proves the
    // failed call neither leaks a probe lock nor releases earlier locks.
    waiter
      .lock_key_li(
        slice::from_ref(&waiter_key),
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(cluster.lock_cnt(), 2, "waiter lock was not acquired");
    // A multi-key wait keeps `force_single` off, so the mock reports the
    // conflict and the request backs off until the lock budget expires.
    let err = waiter
      .lock_key_li(
        &[b"soak/lock/other".to_vec(), owner_key],
        LockStrength::Update,
        LockWait::Block,
      )
      .await
      .err()
      .ok_or_else(|| message("missing lock timeout"))?;
    assert_eq!(err.sqlstate(), SQLSTATE_LOCK_NOT_AVAILABLE);
    // A failed lock attempt keeps the pessimistic locks acquired by earlier
    // statements; they are released only when the transaction rolls back. The
    // probe key of the failed call must not be left behind.
    let waiter_lock_li = cluster.txn_lock_li(waiter.start_ts());
    assert_eq!(
      waiter_lock_li.len(),
      1,
      "a timed-out wait must keep earlier statement locks"
    );
    assert_eq!(waiter_lock_li[0].key, codec.pack_key(&waiter_key));
    assert_eq!(
      cluster.lock_cnt(),
      2,
      "the timed-out waiter must keep its own earlier lock and the owner's lock"
    );
    waiter.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 1);
    owner.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0, "dangling pessimistic lock");
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn tier2_session_and_autoid_cache_stay_bounded() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let tier2 = Tier2State::<KvBackend>::new();
    let tenant = TenantId::new(1);
    let db = DatabaseId::new(1);
    for step in 0..5_000_u64 {
      let session = tier2.new_session();
      tier2
        .listen(session, tenant, db, "soak_chan")
        .map_err(message)?;
      tier2.unlisten(session, tenant, db, None).map_err(message)?;
      if step % 7 == 0 {
        tier2.drop_session(session);
      }
    }
    // The first sweep dropped every seventh session; this pass releases the
    // remaining live entries and proves the map returns to empty.
    for session in 0..5_000_u64 {
      tier2.drop_session(session);
    }
    assert_eq!(tier2.session_cnt(), 0, "Tier-2 session leaked");

    let cfg = AutoIdCfg {
      max_entry: 8,
      ..AutoIdCfg::default()
    };
    let cluster = MockCluster::new();
    cluster.add_keyspace("soak");
    let codec = cluster.codec("soak")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster, codec));
    let cache = BoundedAutoIdCache::new(store, cfg)?;
    for seq in 0..64_u64 {
      let key = AutoIdKey::column(
        1,
        1,
        0,
        u32::try_from(seq).expect("sequence id must fit a column id"),
      )
      .expect("column key");
      let id = cache.alloc_one(key, AutoIdKind::Int8, 0).await?;
      assert!(id > 0);
      assert!(cache.len() <= cache.capacity(), "bounded cache overflow");
      assert!(cache.slot_cnt() <= cache.capacity(), "slab overflow");
    }
    assert_eq!(cache.capacity(), 8);
    assert!(cache.len() <= 8);
    let before = cache.len();
    assert!(before > 0);
    let reclaimed = cache.reclaim(0);
    assert_eq!(reclaimed, before);
    assert_eq!(cache.len(), 0);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

/// The private `pg_server::IdleStore` is a thin wrapper over this exact
/// `hio::idle::IdleTcpSet`: parking, resuming and `reclaim_idle` delegate to it.
/// Exercising the set directly proves slots and slab pages are returned.
#[hio::test]
async fn idle_set_returns_every_slot_and_reclaims_page() {
  // Two full slab pages make the reclaim assertion independent of the page
  // capacity constant used by the current allocator tuning.
  const IDLE_SLOT_CNT: usize = SLOT_PER_PAGE * 2;
  let mut set = idle_set_with::<u32>().expect("idle set");
  let mut client_li = Vec::with_capacity(IDLE_SLOT_CNT);
  let mut key_li = Vec::with_capacity(IDLE_SLOT_CNT);
  for pid in 0..IDLE_SLOT_CNT {
    let (client, stream) = loopback_pair().expect("loopback pair");
    client_li.push(client);
    let key = set
      .park_with(stream, u32::try_from(pid).expect("pid"))
      .map_err(|(_, err)| err)
      .expect("park");
    key_li.push(key);
  }
  assert_eq!(set.len(), IDLE_SLOT_CNT);
  for (pid, key) in key_li.into_iter().enumerate() {
    let (stream, meta) = set.unpark_with(key).expect("resume");
    assert_eq!(meta, u32::try_from(pid).expect("pid"));
    drop(stream);
  }
  assert!(set.is_empty(), "idle slot leaked");
  let freed = set.reclaim_idle();
  assert!(freed > 0, "empty slab pages were not reclaimed");
  drop(client_li);
}
