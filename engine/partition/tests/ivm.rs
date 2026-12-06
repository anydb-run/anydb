//! Algebraic IVM eligibility and the `SYS_IVM_LEASE` single-writer protocol.

mod support;

use core::future::Future;
use std::error::Error as StdError;

use anydb_base::TimeoutBudget;
use anydb_catalog::{SYS_IVM_LEASE, ivm_lease_key};
use anydb_partition::{
  AggKind, BaseEvent, Error, IVM_LEASE_LEN, IvmAction, IvmFeature, IvmLease, IvmVerdict, JoinShape,
  LEASE_NO_OWNER, LeaseId, LeaseWindow, Result as PartResult, ViewShape, acquire, action_for,
  mark_applied, release, renew,
};
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use hio::MockRuntime;
use support::MemHost;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<T>(fut: impl Future<Output = PartResult<T>>) -> PartResult<T> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn shape(
  base_cnt: usize,
  join: Option<JoinShape>,
  agg_li: Vec<AggKind>,
  feature_li: Vec<IvmFeature>,
) -> ViewShape {
  ViewShape {
    base_cnt,
    join,
    agg_li,
    feature_li,
  }
}

#[test]
fn eligibility_accepts_filters_joins_and_reversible_aggregates() {
  assert!(
    shape(1, None, Vec::new(), Vec::new())
      .eligibility()
      .is_eligible()
  );
  assert!(
    shape(
      1,
      None,
      vec![AggKind::Count, AggKind::Sum, AggKind::Avg],
      Vec::new()
    )
    .eligibility()
    .is_eligible()
  );
  assert!(
    shape(
      2,
      Some(JoinShape {
        inner: true,
        equality_pk_fk: true,
        bounded: true,
      }),
      vec![AggKind::Count],
      Vec::new()
    )
    .eligibility()
    .is_eligible()
  );
}

#[test]
fn eligibility_rejects_non_algebraic_features() {
  for feature in [
    IvmFeature::Min,
    IvmFeature::Max,
    IvmFeature::Distinct,
    IvmFeature::Window,
    IvmFeature::Other,
  ] {
    assert!(
      !shape(1, None, Vec::new(), vec![feature])
        .eligibility()
        .is_eligible()
    );
  }
  assert!(
    !shape(0, None, Vec::new(), Vec::new())
      .eligibility()
      .is_eligible()
  );
  assert!(
    !shape(3, None, Vec::new(), Vec::new())
      .eligibility()
      .is_eligible()
  );
  assert!(
    !shape(
      2,
      Some(JoinShape {
        inner: false,
        equality_pk_fk: true,
        bounded: true,
      }),
      Vec::new(),
      Vec::new()
    )
    .eligibility()
    .is_eligible()
  );
  assert!(
    !shape(
      2,
      Some(JoinShape {
        inner: true,
        equality_pk_fk: false,
        bounded: true,
      }),
      Vec::new(),
      Vec::new()
    )
    .eligibility()
    .is_eligible()
  );
  assert!(
    !shape(
      2,
      Some(JoinShape {
        inner: true,
        equality_pk_fk: true,
        bounded: false,
      }),
      Vec::new(),
      Vec::new()
    )
    .eligibility()
    .is_eligible()
  );
  assert!(
    !shape(1, None, vec![AggKind::Other], Vec::new())
      .eligibility()
      .is_eligible()
  );
}

#[test]
fn base_events_fall_back_to_full_refresh() {
  let eligible = shape(1, None, Vec::new(), Vec::new());
  let ineligible = shape(2, None, Vec::new(), Vec::new());
  assert_eq!(action_for(&eligible, BaseEvent::Insert), IvmAction::Delta);
  assert_eq!(action_for(&eligible, BaseEvent::Update), IvmAction::Delta);
  assert_eq!(action_for(&eligible, BaseEvent::Delete), IvmAction::Delta);
  assert_eq!(
    action_for(&eligible, BaseEvent::Truncate),
    IvmAction::FullRefresh
  );
  assert_eq!(
    action_for(&eligible, BaseEvent::Alter),
    IvmAction::FullRefresh
  );
  assert_eq!(
    action_for(&ineligible, BaseEvent::Insert),
    IvmAction::FullRefresh
  );
  assert!(matches!(eligible.eligibility(), IvmVerdict::Eligible));
}

#[test]
fn lease_row_layout_targets_sys_ivm_lease() {
  assert_eq!(SYS_IVM_LEASE, 77);
  let key = ivm_lease_key(1, 2, 3);
  assert_eq!(key[0], TABLE_PREFIX);
  assert_eq!(&key[1..9], &encode_i64(SYS_IVM_LEASE)[..]);
  assert_eq!(&key[11..19], &1_u64.to_be_bytes()[..]);
  assert_eq!(&key[19..27], &2_u64.to_be_bytes()[..]);
  assert_eq!(&key[27..35], &3_u64.to_be_bytes()[..]);
  assert_ne!(key, ivm_lease_key(1, 2, 4));
}

#[test]
fn lease_value_roundtrips() {
  let lease = IvmLease {
    owner: 7,
    epoch: 4,
    lease_until_ms: 1_234,
    applied_ts: 99,
  };
  let raw = lease.encode();
  assert_eq!(raw.len(), IVM_LEASE_LEN);
  assert_eq!(IvmLease::decode(&raw).expect("decode"), lease);
  assert!(IvmLease::decode(&raw[..10]).is_err());
  assert!(IvmLease::decode(&[0; 33]).is_err());
}

#[test]
fn unowned_sentinel_can_never_hold_a_lease() -> TestResult {
  let mut host = MemHost::new();
  let err = block_on(acquire(
    &mut host,
    LeaseId {
      tenant_id: 1,
      db_id: 2,
      view_id: 3,
    },
    LEASE_NO_OWNER,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))
  .expect_err("unowned sentinel must be rejected");
  assert!(matches!(err, Error::IvmLeaseInvalidOwner));
  assert_eq!(err.sqlstate(), "22023");
  assert!(host.lease_li.is_empty(), "no lease row was written");
  Ok(())
}

#[test]
fn zero_ttl_is_rejected() -> TestResult {
  let mut host = MemHost::new();
  let err = block_on(acquire(
    &mut host,
    LeaseId {
      tenant_id: 1,
      db_id: 2,
      view_id: 3,
    },
    7,
    LeaseWindow { ttl_ms: 0 },
    TimeoutBudget::empty(),
  ))
  .expect_err("zero ttl");
  assert!(matches!(err, Error::IvmLeaseInvalidTtl));
  Ok(())
}

#[test]
fn renewal_rejects_a_non_advancing_expiry_and_fences_at_the_boundary() -> TestResult {
  let mut host = MemHost::new();
  let id = LeaseId {
    tenant_id: 1,
    db_id: 2,
    view_id: 3,
  };
  host.now_ms.set(1_000);
  let guard = block_on(acquire(
    &mut host,
    id,
    7,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))?;
  host.now_ms.set(1_400);
  let err = block_on(renew(&mut host, &guard, 100, TimeoutBudget::empty()))
    .expect_err("expiry must advance");
  assert!(matches!(err, Error::Host(_)));
  assert_eq!(guard.lease().lease_until_ms, 1_500);
  host.now_ms.set(1_500);
  let err = block_on(renew(&mut host, &guard, 500, TimeoutBudget::empty()))
    .expect_err("the expiry millisecond is already dead");
  assert!(matches!(
    err,
    Error::IvmLeaseFenced {
      view_id: 3,
      epoch: 1
    }
  ));
  Ok(())
}

#[test]
fn lease_enforces_a_single_writer_and_fences_stale_epochs() -> TestResult {
  let mut host = MemHost::new();
  let id = LeaseId {
    tenant_id: 1,
    db_id: 2,
    view_id: 3,
  };
  host.now_ms.set(1_000);
  let guard = block_on(acquire(
    &mut host,
    id,
    7,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(guard.lease().epoch, 1);
  assert_eq!(guard.lease().owner, 7);
  assert_eq!(guard.lease().lease_until_ms, 1_500);

  host.now_ms.set(1_100);
  let err = block_on(acquire(
    &mut host,
    id,
    8,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))
  .expect_err("lease held");
  assert_eq!(err.sqlstate(), "55P03");
  assert!(matches!(err, Error::IvmLeaseHeld { view_id: 3 }));

  host.now_ms.set(1_200);
  let guard = block_on(renew(&mut host, &guard, 500, TimeoutBudget::empty()))?;
  assert_eq!(guard.lease().lease_until_ms, 1_700);
  let guard = block_on(mark_applied(
    &mut host,
    &guard,
    42,
    Vec::new(),
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(guard.lease().applied_ts, 42);
  let err = block_on(mark_applied(
    &mut host,
    &guard,
    10,
    Vec::new(),
    TimeoutBudget::empty(),
  ))
  .expect_err("a lagging applied_ts must be rejected");
  assert!(matches!(
    err,
    Error::IvmAppliedRegress {
      view_id: 3,
      current: 42,
      applied_ts: 10
    }
  ));
  let replay = block_on(mark_applied(
    &mut host,
    &guard,
    42,
    Vec::new(),
    TimeoutBudget::empty(),
  ))
  .expect_err("an equal applied_ts is a replay and must be rejected");
  assert!(matches!(
    replay,
    Error::IvmAppliedRegress {
      view_id: 3,
      current: 42,
      applied_ts: 42
    }
  ));
  assert_eq!(guard.lease().applied_ts, 42, "applied TSO never regresses");

  let stale = guard;
  host.now_ms.set(2_000);
  let next = block_on(acquire(
    &mut host,
    id,
    8,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(next.lease().epoch, 2);
  assert_eq!(next.lease().owner, 8);
  host.now_ms.set(2_100);
  let err = block_on(renew(&mut host, &stale, 500, TimeoutBudget::empty())).expect_err("fenced");
  assert!(matches!(
    err,
    Error::IvmLeaseFenced {
      view_id: 3,
      epoch: 1
    }
  ));

  block_on(release(&mut host, &next, TimeoutBudget::empty()))?;
  let key = ivm_lease_key(id.tenant_id, id.db_id, id.view_id);
  let released = IvmLease::decode(host.lease_li.get(&key[..]).expect("row")).expect("decode");
  assert_eq!(released.owner, 0);
  assert_eq!(released.lease_until_ms, 0);

  host.now_ms.set(2_200);
  let third = block_on(acquire(
    &mut host,
    id,
    9,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(third.lease().epoch, 3);
  assert_eq!(third.lease().applied_ts, 42);
  Ok(())
}

#[test]
fn lease_compare_and_put_detects_a_lost_race() -> TestResult {
  let mut host = MemHost::new();
  let id = LeaseId {
    tenant_id: 1,
    db_id: 2,
    view_id: 3,
  };
  host.now_ms.set(1_000);
  let guard = block_on(acquire(
    &mut host,
    id,
    7,
    LeaseWindow { ttl_ms: 500 },
    TimeoutBudget::empty(),
  ))?;
  host.fail_next_put.set(true);
  host.now_ms.set(1_100);
  let err = block_on(renew(&mut host, &guard, 500, TimeoutBudget::empty())).expect_err("lost race");
  assert!(matches!(
    err,
    Error::IvmLeaseFenced {
      view_id: 3,
      epoch: 1
    }
  ));
  Ok(())
}
