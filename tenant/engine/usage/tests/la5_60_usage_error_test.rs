//! LA5_60 regression test: usage serialization errors stay retryable with 40001.

use anydb_base::Error as BaseError;
use anydb_spi_rel::RelErr;
use anydb_usage::Error;

#[test]
fn serialization_error_is_retryable_with_sqlstate() {
  let err = Error::Rel(RelErr::Serialization(Box::from("shard fence unavailable")));
  assert!(err.is_retryable());
  assert_eq!(err.sqlstate(), Some("40001"));

  let base = BaseError::from(err);
  assert!(matches!(base, BaseError::Conflict));
  assert_eq!(base.sqlstate(), "40001");
}
