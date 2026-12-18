//! Retry classification and base-error bridging of auto-increment failures.

use anydb_autoid::AutoIdErr;
use anydb_base::{
  Error, SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_SERIALIZATION_FAILURE, TimeoutKind,
};
use anydb_kv::KvError;

#[test]
fn conflict_is_retryable_and_other_failure_is_final() {
  let conflict = AutoIdErr::Conflict { attempt: 16 };
  assert!(conflict.is_retryable());
  assert_eq!(conflict.timeout_kind(), None);
  assert_eq!(conflict.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);

  let overflow = AutoIdErr::Overflow { max: 9 };
  assert!(!overflow.is_retryable());
  assert_eq!(overflow.timeout_kind(), None);
  assert_eq!(overflow.sqlstate(), SQLSTATE_NUMERIC_OUT_OF_RANGE);
}

#[test]
fn kv_failure_delegates_retry_and_timeout_classification() {
  let timeout = AutoIdErr::Kv(KvError::Timeout(TimeoutKind::Statement));
  assert_eq!(timeout.timeout_kind(), Some(TimeoutKind::Statement));
  assert!(!timeout.is_retryable());
  let base: Error = timeout.into();
  assert_eq!(base.sqlstate(), TimeoutKind::Statement.sqlstate());

  let conflict = AutoIdErr::Kv(KvError::Conflict);
  assert!(conflict.is_retryable());
  let base: Error = conflict.into();
  assert_eq!(base.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);
}
