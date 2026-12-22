use core::mem::size_of;

use anydb_base::{SQLSTATE_SERIALIZATION_FAILURE, TimeoutKind};
use anydb_catalog::Error as CatalogError;
use anydb_index::Error as IndexError;
use anydb_kv_spi::KvErr;
use anydb_store::Error;

#[test]
fn sqlstate_matches_diagnostic_for_wrapped_failure() {
  let error_li = [
    Error::Kv(KvErr::LockTimeout),
    Error::Kv(KvErr::Conflict),
    Error::Catalog(CatalogError::Kv(KvErr::LockTimeout)),
    Error::Catalog(CatalogError::Kv(KvErr::Conflict)),
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvErr::LockTimeout))),
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvErr::Conflict))),
  ];
  for error in error_li {
    assert_eq!(error.sqlstate(), error.to_diag().sqlstate, "{error}");
  }
  assert_eq!(
    Error::Kv(KvErr::LockTimeout).sqlstate(),
    TimeoutKind::Lock.sqlstate()
  );
  assert_eq!(
    Error::Catalog(CatalogError::Kv(KvErr::Conflict)).sqlstate(),
    SQLSTATE_SERIALIZATION_FAILURE
  );
  assert_eq!(
    Error::Index(IndexError::Catalog(CatalogError::Kv(KvErr::Conflict))).sqlstate(),
    SQLSTATE_SERIALIZATION_FAILURE
  );
}

#[test]
fn error_stays_below_the_boxing_threshold() {
  // The variants keep their payloads inline; this guard fires if a future
  // payload grows the enum past the point where boxing becomes cheaper.
  let size = size_of::<Error>();
  assert!(size <= 96, "store::Error grew to {size} bytes");
}
