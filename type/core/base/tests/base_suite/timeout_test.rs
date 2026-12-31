use std::time::{Duration, Instant};

use anydb_base::{
  EffectiveTimeout, Error, SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT, TimeoutBudget,
  TimeoutCeiling, TimeoutCfg, TimeoutKind,
};

const ORG: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 5_000,
  transaction_ms: 60_000,
  idle_in_txn_ms: 30_000,
  lock_ms: 2_000,
  idle_session_ms: 600_000,
  lock_ttl_cap_ms: 15_000,
};

const DATABASE: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 4_000,
  transaction_ms: 50_000,
  idle_in_txn_ms: 20_000,
  lock_ms: 1_000,
  idle_session_ms: 500_000,
  lock_ttl_cap_ms: 10_000,
};

const ROLE: TimeoutCeiling = TimeoutCeiling {
  statement_ms: 3_000,
  transaction_ms: 40_000,
  idle_in_txn_ms: 10_000,
  lock_ms: 500,
  idle_session_ms: 400_000,
  lock_ttl_cap_ms: 5_000,
};

const SESSION: TimeoutCfg = TimeoutCfg {
  statement_ms: 1_000,
  transaction_ms: 30_000,
  idle_in_txn_ms: 5_000,
  lock_ms: 100,
  idle_session_ms: 300_000,
};

#[test]
fn resolve_picks_the_smallest_non_zero_layer() {
  // Every layer sets a value: the session is tightest.
  let effective = EffectiveTimeout::resolve(SESSION, ORG, DATABASE, ROLE);
  assert_eq!(effective.statement_ms, 1_000);
  assert_eq!(effective.transaction_ms, 30_000);
  assert_eq!(effective.idle_in_txn_ms, 5_000);
  assert_eq!(effective.lock_ms, 100);
  assert_eq!(effective.idle_session_ms, 300_000);
  // `lock_ttl_cap_ms` ignores the session and takes the three policy layers.
  assert_eq!(effective.lock_ttl_cap_ms, 5_000);
}

#[test]
fn resolve_falls_through_zero_layer() {
  // A zero session leaves the role ceiling.
  let effective = EffectiveTimeout::resolve(TimeoutCfg::default(), ORG, DATABASE, ROLE);
  assert_eq!(effective.statement_ms, 3_000);
  assert_eq!(effective.transaction_ms, 40_000);
  assert_eq!(effective.idle_in_txn_ms, 10_000);
  assert_eq!(effective.lock_ms, 500);
  assert_eq!(effective.idle_session_ms, 400_000);

  // A zero role leaves the database ceiling.
  let effective = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    ORG,
    DATABASE,
    TimeoutCeiling::default(),
  );
  assert_eq!(effective.statement_ms, 4_000);
  assert_eq!(effective.transaction_ms, 50_000);
  assert_eq!(effective.idle_in_txn_ms, 20_000);
  assert_eq!(effective.lock_ms, 1_000);
  assert_eq!(effective.idle_session_ms, 500_000);
  assert_eq!(effective.lock_ttl_cap_ms, 10_000);

  // A zero database leaves the org ceiling.
  let effective = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    ORG,
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
  );
  assert_eq!(effective.statement_ms, 5_000);
  assert_eq!(effective.transaction_ms, 60_000);
  assert_eq!(effective.idle_in_txn_ms, 30_000);
  assert_eq!(effective.lock_ms, 2_000);
  assert_eq!(effective.idle_session_ms, 600_000);
  assert_eq!(effective.lock_ttl_cap_ms, 15_000);
}

#[test]
fn resolve_never_lets_a_session_bypass_a_ceiling() {
  // Zero in the request must not disable a configured ceiling.
  let effective = EffectiveTimeout::resolve(
    TimeoutCfg::default(),
    ORG,
    TimeoutCeiling::default(),
    TimeoutCeiling::default(),
  );
  assert_eq!(effective.statement_ms, 5_000);

  // `u64::MAX` is still clamped by the smallest non-zero layer.
  let bypass = TimeoutCfg {
    statement_ms: u64::MAX,
    transaction_ms: u64::MAX,
    idle_in_txn_ms: u64::MAX,
    lock_ms: u64::MAX,
    idle_session_ms: u64::MAX,
  };
  let effective = EffectiveTimeout::resolve(bypass, ORG, DATABASE, ROLE);
  assert_eq!(effective.statement_ms, 3_000);
  assert_eq!(effective.transaction_ms, 40_000);
  assert_eq!(effective.idle_in_txn_ms, 10_000);
  assert_eq!(effective.lock_ms, 500);
  assert_eq!(effective.idle_session_ms, 400_000);
}

#[test]
fn unlimited_org_keeps_child_layer_authoritative() {
  let unlimited = TimeoutCeiling::default();

  // Every child layer also unlimited: no deadline at all.
  let open = EffectiveTimeout::resolve(TimeoutCfg::default(), unlimited, unlimited, unlimited);
  assert_eq!(open.statement_ms, 0);
  assert_eq!(open.transaction_ms, 0);
  assert_eq!(open.idle_in_txn_ms, 0);
  assert_eq!(open.lock_ms, 0);
  assert_eq!(open.idle_session_ms, 0);
  assert_eq!(open.lock_ttl_cap_ms, 0);

  // An unlimited org does not erase a database or role bound.
  let effective = EffectiveTimeout::resolve(TimeoutCfg::default(), unlimited, DATABASE, ROLE);
  assert_eq!(effective.statement_ms, 3_000);
  assert_eq!(effective.lock_ttl_cap_ms, 5_000);

  // A session request is honoured when no policy layer bounds it.
  let effective = EffectiveTimeout::resolve(SESSION, unlimited, unlimited, unlimited);
  assert_eq!(effective.statement_ms, 1_000);
  assert_eq!(effective.transaction_ms, 30_000);
}

#[test]
fn org_downgrade_clamps_existing_child_configuration() {
  let lowered = TimeoutCeiling {
    statement_ms: 200,
    transaction_ms: 500,
    idle_in_txn_ms: 100,
    lock_ms: 50,
    idle_session_ms: 1_000,
    lock_ttl_cap_ms: 100,
  };
  // Database and role still hold their old, wider values.
  let effective = EffectiveTimeout::resolve(SESSION, lowered, DATABASE, ROLE);
  assert_eq!(effective.statement_ms, 200);
  assert_eq!(effective.transaction_ms, 500);
  assert_eq!(effective.idle_in_txn_ms, 100);
  assert_eq!(effective.lock_ms, 50);
  assert_eq!(effective.idle_session_ms, 1_000);
  assert_eq!(effective.lock_ttl_cap_ms, 100);
}

#[test]
fn validate_child_rejects_a_child_above_its_parent() {
  assert_eq!(ROLE.validate_child(ORG), Ok(()));
  assert_eq!(TimeoutCeiling::default().validate_child(ORG), Ok(()));

  let wider = TimeoutCeiling {
    statement_ms: 6_000,
    ..ORG
  };
  assert_eq!(wider.validate_child(ORG), Err(TimeoutKind::Statement));

  let wider = TimeoutCeiling {
    transaction_ms: 61_000,
    ..ROLE
  };
  assert_eq!(wider.validate_child(ORG), Err(TimeoutKind::Transaction));

  let wider = TimeoutCeiling {
    idle_in_txn_ms: 31_000,
    ..ROLE
  };
  assert_eq!(
    wider.validate_child(ORG),
    Err(TimeoutKind::IdleInTransaction)
  );

  let wider = TimeoutCeiling {
    lock_ms: 2_001,
    ..ROLE
  };
  assert_eq!(wider.validate_child(ORG), Err(TimeoutKind::Lock));

  let wider = TimeoutCeiling {
    idle_session_ms: 600_001,
    ..ROLE
  };
  assert_eq!(wider.validate_child(ORG), Err(TimeoutKind::IdleSession));

  // An unlimited parent accepts any child value.
  assert_eq!(ORG.validate_child(TimeoutCeiling::default()), Ok(()));
}

#[test]
fn validate_explicit_set_requires_reset_to_inherit() {
  assert_eq!(
    TimeoutCeiling::validate_explicit_set(TimeoutKind::Statement, 1_000, 5_000),
    Ok(())
  );
  // Above the org bound.
  assert_eq!(
    TimeoutCeiling::validate_explicit_set(TimeoutKind::Statement, 6_000, 5_000),
    Err(TimeoutKind::Statement)
  );
  // Explicit zero would disable the org cap, so it is rejected.
  assert_eq!(
    TimeoutCeiling::validate_explicit_set(TimeoutKind::Statement, 0, 5_000),
    Err(TimeoutKind::Statement)
  );
  // An unlimited org accepts any explicit value, including zero.
  assert_eq!(
    TimeoutCeiling::validate_explicit_set(TimeoutKind::Lock, 0, 0),
    Ok(())
  );
  assert_eq!(
    TimeoutCeiling::validate_explicit_set(TimeoutKind::Lock, u64::MAX, 0),
    Ok(())
  );
}

#[test]
fn connection_cap_takes_the_smallest_non_inherited_layer() {
  use anydb_base::resolve_conn_limit;

  assert_eq!(resolve_conn_limit(100, 50, 20), Some(20));
  // Zero means "unlimited" at the org/database layers, `-1` inherits.
  assert_eq!(resolve_conn_limit(0, 50, -1), Some(50));
  assert_eq!(resolve_conn_limit(100, 0, -1), Some(100));
  assert_eq!(resolve_conn_limit(100, 50, -1), Some(50));
  // No layer caps connections.
  assert_eq!(resolve_conn_limit(0, 0, -1), None);
  // `CONNECTION LIMIT 0` forbids every connection, even beside other caps.
  assert_eq!(resolve_conn_limit(0, 0, 0), Some(0));
  assert_eq!(resolve_conn_limit(100, 50, 0), Some(0));
}

#[test]
fn ceiling_limit_selects_the_matching_field() {
  assert_eq!(ORG.limit(TimeoutKind::Statement), 5_000);
  assert_eq!(ORG.limit(TimeoutKind::Transaction), 60_000);
  assert_eq!(ORG.limit(TimeoutKind::IdleInTransaction), 30_000);
  assert_eq!(ORG.limit(TimeoutKind::Lock), 2_000);
  assert_eq!(ORG.limit(TimeoutKind::IdleSession), 600_000);
}

#[test]
fn budget_reports_the_earliest_deadline_with_pg_tie_break() {
  let now = Instant::now();
  let stmt = now + Duration::from_millis(200);
  let txn = now + Duration::from_millis(500);
  let lock = now + Duration::from_millis(100);
  let budget = TimeoutBudget::new(Some(stmt), Some(txn), None).with_lock_deadline(Some(lock));

  assert_eq!(budget.effective_deadline(), Some(lock));
  assert_eq!(budget.remaining_ms(now), Some(100));
  assert_eq!(budget.remaining_dur(now), Some(Duration::from_millis(100)));
  assert_eq!(budget.expired_kind(now), None);
  assert_eq!(budget.expired_kind(lock), Some(TimeoutKind::Lock));

  // Remaining time floors at zero once the earliest deadline is reached.
  assert_eq!(budget.remaining_ms(lock), Some(0));
  assert_eq!(budget.remaining_dur(lock), Some(Duration::ZERO));
  assert_eq!(budget.remaining_ms(lock + Duration::from_secs(10)), Some(0));

  // An exact tie prefers the lock deadline over the statement deadline.
  let tie = now + Duration::from_millis(300);
  let budget = TimeoutBudget::new(Some(tie), None, Some(tie));
  assert_eq!(budget.expired_kind(tie), Some(TimeoutKind::Lock));

  // A slightly earlier statement deadline wins over a later lock deadline.
  let budget = TimeoutBudget::new(
    Some(now + Duration::from_millis(100)),
    None,
    Some(now + Duration::from_millis(101)),
  );
  assert_eq!(
    budget.expired_kind(now + Duration::from_millis(101)),
    Some(TimeoutKind::Statement)
  );

  // An expired transaction deadline takes precedence because it is FATAL.
  let budget = TimeoutBudget::new(
    Some(now + Duration::from_millis(50)),
    Some(now + Duration::from_millis(200)),
    Some(now + Duration::from_millis(50)),
  );
  assert_eq!(
    budget.expired_kind(now + Duration::from_millis(200)),
    Some(TimeoutKind::Transaction)
  );
}

#[test]
fn budget_now_methods_follow_executor_virtual_clock() {
  use hio_exec::CoreContext;

  let ctx = CoreContext::with_now_ns(1_000_000_000);
  let _enter = ctx.enter();
  let base = anydb_base::now_instant();
  let budget = TimeoutBudget::new(Some(base + Duration::from_millis(50)), None, None);

  assert_eq!(budget.remaining_ms_now(), Some(50));
  assert_eq!(budget.remaining_dur_now(), Some(Duration::from_millis(50)));
  assert_eq!(budget.expired_kind_now(), None);
  assert!(budget.check_now().is_ok());
  assert_eq!(
    budget
      .effective_deadline_checked()
      .expect("deadline resolves")
      .expect("deadline configured")
      .get(),
    1_050
  );

  ctx.advance_time(1_050_000_000);
  assert_eq!(budget.expired_kind_now(), Some(TimeoutKind::Statement));
  assert_eq!(budget.remaining_ms_now(), Some(0));
  assert_eq!(budget.remaining_dur_now(), Some(Duration::ZERO));
  assert!(matches!(
    budget.check_now(),
    Err(Error::Timeout(TimeoutKind::Statement))
  ));
  assert!(matches!(
    budget.effective_deadline_checked(),
    Err(Error::Timeout(TimeoutKind::Statement))
  ));
  assert_eq!(
    budget.expired_kind_or_default_now(TimeoutKind::Lock),
    TimeoutKind::Statement
  );
}

#[test]
fn timeout_kind_maps_to_pg_sqlstate() {
  assert_eq!(TimeoutKind::Statement.sqlstate(), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    TimeoutKind::Transaction.sqlstate(),
    SQLSTATE_TRANSACTION_TIMEOUT
  );
  assert!(!TimeoutKind::Statement.is_fatal());
  assert!(!TimeoutKind::Lock.is_fatal());
  assert!(TimeoutKind::Transaction.is_fatal());
  assert!(TimeoutKind::IdleInTransaction.is_fatal());
  assert!(TimeoutKind::IdleSession.is_fatal());
  assert_eq!(
    Error::Timeout(TimeoutKind::Statement).sqlstate(),
    SQLSTATE_QUERY_CANCELED
  );
}
