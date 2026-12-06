use anydb_base::{SQLSTATE_DEADLOCK_DETECTED, TimeoutKind};
use anydb_catalog::Error;
use anydb_kv::KvError;

#[test]
fn sqlstate_matches_diagnostic_for_storage_failure() {
  let error_li = [
    Error::Kv(KvError::Timeout(TimeoutKind::Statement)),
    Error::Kv(KvError::Timeout(TimeoutKind::Lock)),
    Error::Kv(KvError::Deadlock),
  ];
  for error in error_li {
    assert_eq!(error.sqlstate(), error.to_diag().sqlstate, "{error}");
  }
  assert_eq!(
    Error::Kv(KvError::Timeout(TimeoutKind::Statement)).sqlstate(),
    TimeoutKind::Statement.sqlstate()
  );
  assert_eq!(
    Error::Kv(KvError::Timeout(TimeoutKind::Lock)).sqlstate(),
    TimeoutKind::Lock.sqlstate()
  );
  assert_eq!(
    Error::Kv(KvError::Deadlock).sqlstate(),
    SQLSTATE_DEADLOCK_DETECTED
  );
}

#[test]
fn retry_and_timeout_classification_delegates_to_storage() {
  let conflict = Error::Kv(KvError::Conflict);
  assert!(conflict.is_retryable());
  assert_eq!(conflict.timeout_kind(), None);
  let timeout = Error::Kv(KvError::Timeout(TimeoutKind::Transaction));
  assert!(!timeout.is_retryable());
  assert_eq!(timeout.timeout_kind(), Some(TimeoutKind::Transaction));
  assert!(!Error::CorruptKey.is_retryable());
  assert_eq!(Error::CorruptKey.timeout_kind(), None);
}

#[test]
fn base_conversion_keeps_the_failure_class() {
  use anydb_base::Error as BaseError;
  assert!(matches!(
    BaseError::from(Error::Kv(KvError::Conflict)),
    BaseError::Conflict
  ));
  assert!(matches!(
    BaseError::from(Error::CorruptKey),
    BaseError::Codec("catalog key")
  ));
  assert!(matches!(
    BaseError::from(Error::Kv(KvError::Deadlock)),
    BaseError::Deadlock
  ));
}
