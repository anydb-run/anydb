//! GV6_25 and GV6_56 regressions: detach fence/commit TSO alignment across
//! restart recovery and explicit error propagation in `PartBound::matches_versioned`.

mod support;

use core::{future::Future, pin::Pin};
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  BoundValue, DetachPhase, DetachPoll, Error as PartError, HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1,
  PartBound, PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionState, PartitionStrategy, Result as PartResult, SchemeCfg, ValueKind, begin_detach,
  partition_state, poll_detach, resume_detach,
};
use hio::MockRuntime;
use support::MemHost;

fn range_part(name: &str, table_id: u64, phys: i64, lower: i64, upper: i64) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Range {
      lower: vec![BoundValue::Value(PartValue::Int(lower))],
      upper: vec![BoundValue::Value(PartValue::Int(upper))],
    },
  )
}

fn range_scheme(part_li: Vec<Partition>) -> PartResult<PartitionScheme> {
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<F: Future + ?Sized>(fut: Pin<Box<F>>) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn empty() -> TimeoutBudget {
  TimeoutBudget::empty()
}

#[test]
fn gv6_25_begin_detach_unifies_fence_ts_and_commit_ts_across_recovery() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 101, 1, 10),
    range_part("p2", 12, 102, 10, 20),
  ])?);
  let mut host = MemHost::new();
  host.commit_ts.set(99);

  // Caller supplies stale `fence_ts = 12` while catalog commit advances to `99`.
  let mut fsm = block_on(box_fut(begin_detach(
    &mut host,
    &mut dir,
    &[0],
    12,
    empty(),
  )))?;
  assert_eq!(fsm.phase(), DetachPhase::PendingDetach);
  assert_eq!(fsm.fence_ts(), 99);
  assert_eq!(
    partition_state(&dir, &[0])?,
    PartitionState::PendingDetach { fence_ts: 99 }
  );
  assert_eq!(
    host.state_log.borrow().as_slice(),
    &[PartitionState::PendingDetach { fence_ts: 99 }]
  );

  // Simulate process crash and rebuild the FSM from the persisted directory state.
  host.drain_cnt.set(1);
  let poll_before_restart = block_on(box_fut(poll_detach(&mut host, &mut dir, &mut fsm, empty())))?;
  assert_eq!(
    poll_before_restart,
    DetachPoll::Draining {
      pending_node_cnt: 1
    }
  );

  let mut recovered = resume_detach(&dir, &[0])?;
  assert_eq!(recovered.fence_ts(), 99);
  host.drain_cnt.set(0);
  let poll_after_restart = block_on(box_fut(poll_detach(
    &mut host,
    &mut dir,
    &mut recovered,
    empty(),
  )))?;
  assert_eq!(poll_after_restart, DetachPoll::Detached);
  assert_eq!(partition_state(&dir, &[0])?, PartitionState::Detached);
  assert_eq!(host.barrier_log.borrow().as_slice(), &[99, 99]);

  // Resuming an already-detached partition fails cleanly.
  assert!(matches!(
    resume_detach(&dir, &[0]),
    Err(PartError::DetachState(_))
  ));
  Ok(())
}

#[test]
fn gv6_56_matches_versioned_propagates_invalid_modulus_and_hash_spec() -> TestResult {
  let zero_mod = PartBound::Hash {
    modulus: 0,
    remainder: 0,
  };
  let key = [PartValue::Int(7)];
  assert!(matches!(
    zero_mod.matches_versioned(&key, HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1),
    Err(PartError::InvalidBound(_))
  ));

  let valid_hash = PartBound::Hash {
    modulus: 4,
    remainder: 0,
  };
  assert!(matches!(
    valid_hash.matches_versioned(&key, 99, HASH_LAYOUT_PG_V1),
    Err(PartError::UnsupportedHashAlgo {
      algo_version: 99,
      layout_id: HASH_LAYOUT_PG_V1
    })
  ));
  assert!(matches!(
    valid_hash.matches_versioned(&key, HASH_ALGO_PG_V1, 77),
    Err(PartError::UnsupportedHashAlgo {
      algo_version: HASH_ALGO_PG_V1,
      layout_id: 77
    })
  ));
  Ok(())
}
