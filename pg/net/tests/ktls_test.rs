//! Kernel TLS record-boundary error normalization.

use anydb_pg_net::is_ktls_close_notify;
use hio::IoError;
use hio_trait::ErrorKind;

#[test]
fn eio_at_a_record_boundary_is_a_clean_close() {
  let eio = IoError::from_os(ErrorKind::Other, 5);
  assert!(is_ktls_close_notify(&eio));
  let other = IoError::from_os(ErrorKind::Other, 6);
  assert!(!is_ktls_close_notify(&other));
  assert!(!is_ktls_close_notify(&IoError::new(ErrorKind::Other)));
}
