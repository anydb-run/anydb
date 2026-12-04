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
    assert_eq!(error.sqlstate(), error.to_pg_diag().sqlstate, "{error}");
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
