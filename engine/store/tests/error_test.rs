use core::mem::size_of;

use anydb_base::{SQLSTATE_DEADLOCK_DETECTED, TimeoutKind};
use anydb_catalog::Error as CatalogError;
use anydb_index::Error as IndexError;
use anydb_kv::KvError;
use anydb_store::Error;

#[test]
fn sqlstate_matches_diagnostic_for_wrapped_failure() {
  let error_li = [
    Error::Kv(KvError::Timeout(TimeoutKind::Statement)),
    Error::Kv(KvError::Deadlock),
    Error::Catalog(CatalogError::Kv(KvError::Timeout(TimeoutKind::Transaction))),
    Error::Catalog(CatalogError::Kv(KvError::Deadlock)),
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvError::Timeout(
      TimeoutKind::Lock,
    )))),
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvError::Deadlock))),
  ];
  for error in error_li {
    assert_eq!(error.sqlstate(), error.to_diag().sqlstate, "{error}");
  }
  assert_eq!(
    Error::Kv(KvError::Timeout(TimeoutKind::Statement)).sqlstate(),
    TimeoutKind::Statement.sqlstate()
  );
  assert_eq!(
    Error::Catalog(CatalogError::Kv(KvError::Deadlock)).sqlstate(),
    SQLSTATE_DEADLOCK_DETECTED
  );
  assert_eq!(
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvError::Deadlock))).sqlstate(),
    SQLSTATE_DEADLOCK_DETECTED
  );
}

#[test]
fn error_stays_below_the_boxing_threshold() {
  // The variants keep their payloads inline; this guard fires if a future
  // payload grows the enum past the point where boxing becomes cheaper.
  let size = size_of::<Error>();
  assert!(size <= 96, "store::Error grew to {size} bytes");
}
