use anydb_base::{
  Error as BaseError, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_SERIALIZATION_FAILURE, TimeoutKind,
};
use anydb_catalog::Error;
use anydb_spi_kv::KvErr;

#[test]
fn sqlstate_matches_diagnostic_for_storage_failure() {
  let error_li = [
    Error::Wire(BaseError::Timeout(TimeoutKind::Statement)),
    Error::Kv(KvErr::LockTimeout),
    Error::Kv(KvErr::KeyLocked),
    Error::Kv(KvErr::Conflict),
  ];
  for error in error_li {
    assert_eq!(error.sqlstate(), error.to_diag().sqlstate, "{error}");
  }
  assert_eq!(
    Error::Wire(BaseError::Timeout(TimeoutKind::Statement)).sqlstate(),
    TimeoutKind::Statement.sqlstate()
  );
  assert_eq!(
    Error::Kv(KvErr::LockTimeout).sqlstate(),
    TimeoutKind::Lock.sqlstate()
  );
  assert_eq!(
    Error::Kv(KvErr::KeyLocked).sqlstate(),
    SQLSTATE_LOCK_NOT_AVAILABLE
  );
  assert_eq!(
    Error::Kv(KvErr::Conflict).sqlstate(),
    SQLSTATE_SERIALIZATION_FAILURE
  );
}

#[test]
fn retry_and_timeout_classification_delegates_to_storage() {
  let conflict = Error::Kv(KvErr::Conflict);
  assert!(conflict.is_retryable());
  assert_eq!(conflict.timeout_kind(), None);
  let lock_timeout = Error::Kv(KvErr::LockTimeout);
  assert!(!lock_timeout.is_retryable());
  assert_eq!(lock_timeout.timeout_kind(), Some(TimeoutKind::Lock));
  let txn_timeout = Error::Wire(BaseError::Timeout(TimeoutKind::Transaction));
  assert!(!txn_timeout.is_retryable());
  assert_eq!(txn_timeout.timeout_kind(), Some(TimeoutKind::Transaction));
  assert!(!Error::CorruptKey.is_retryable());
  assert_eq!(Error::CorruptKey.timeout_kind(), None);
}

#[test]
fn base_conversion_keeps_the_failure_class() {
  assert!(matches!(
    BaseError::from(Error::Kv(KvErr::Conflict)),
    BaseError::Conflict
  ));
  assert!(matches!(
    BaseError::from(Error::CorruptKey),
    BaseError::Codec("catalog key")
  ));
  assert!(matches!(
    BaseError::from(Error::Kv(KvErr::LockTimeout)),
    BaseError::Timeout(TimeoutKind::Lock)
  ));
}
