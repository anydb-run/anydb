//! Kernel TLS record-boundary error normalization.

#![cfg(target_os = "linux")]

use std::io::{Error, ErrorKind};

use anydb_net::is_ktls_close_notify;
#[cfg(target_os = "linux")]
use hio::IoError;

#[test]
#[cfg(target_os = "linux")]
fn eio_at_a_record_boundary_is_a_clean_close() {
  let eio = IoError::from(Error::from_raw_os_error(5));
  assert!(is_ktls_close_notify(&eio));
  let other = IoError::from(Error::from_raw_os_error(6));
  assert!(!is_ktls_close_notify(&other));
  assert!(!is_ktls_close_notify(&IoError::from(ErrorKind::Other)));
}
