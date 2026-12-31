//! Handshake, transfer and lifetime behaviour of the unbuffered TLS stream.
//!
//! Every network test runs on the deterministic in-memory backend: both
//! handshakes are polled side by side over the mock fabric, and no host socket
//! is opened. The certificate is generated in-process, so the suite needs no
//! fixture on disk.
//!
//! The pure checks run under Miri as well; the handshake tests drive the ring
//! provider, whose assembly implementations Miri cannot execute, so they are
//! skipped there.

use std::io::{Error as StdIoError, ErrorKind};

use hio_buf::{BufPool, SizeClass};
use hio_tls::{TlsError, USER_TLS_SIZE};
use hio_trait::{ErrorKind as IoKind, IoError};
use rustls::Error;

/// Bytes an idle connection may occupy, transport aside.
const IDLE_MAX: usize = 2048;

/// Buffer classes a drained connection must leave untouched.
const CLASS_LI: [SizeClass; 5] = [
  SizeClass::K1,
  SizeClass::K2,
  SizeClass::K4,
  SizeClass::K16,
  SizeClass::K64,
];

#[test]
fn tls_error_maps_to_io_kind() {
  assert_eq!(
    StdIoError::from(TlsError::InvalidDnsName).kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(
    StdIoError::from(TlsError::UnexpectedEof).kind(),
    ErrorKind::UnexpectedEof
  );
  assert_eq!(
    StdIoError::from(TlsError::RecordOverflow).kind(),
    ErrorKind::InvalidData
  );
  assert_eq!(
    StdIoError::from(TlsError::HandshakeIncomplete).kind(),
    ErrorKind::NotConnected
  );
  assert_eq!(
    StdIoError::from(TlsError::UnsupportedKtls).kind(),
    ErrorKind::Unsupported
  );
  // A transport failure keeps its own kind instead of being wrapped again.
  let inner = IoError::from(ErrorKind::ConnectionReset);
  assert_eq!(
    StdIoError::from(TlsError::Io(inner)).kind(),
    ErrorKind::ConnectionReset
  );
}

#[test]
fn io_error_round_trips_through_tls_error() {
  // A backend-built kind and raw code must survive a `TlsError` round trip
  // unchanged instead of being re-derived from the errno.
  let inner = IoError::from_os(IoKind::InvalidData, 5);
  let back = IoError::from(TlsError::from(inner));
  assert_eq!(back.kind(), IoKind::InvalidData);
  assert_eq!(back.raw_os_error(), Some(5));
}

#[test]
fn a_rustls_error_maps_to_invalid_data() {
  let err = StdIoError::from(TlsError::Rustls(Error::General(
    "record layer failure".to_string(),
  )));
  assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn a_drained_pool_holds_no_block() {
  let pool = BufPool::new();
  for class in CLASS_LI {
    let buf = pool.alloc(class);
    assert_eq!(pool.live_block_cnt(class), 1, "one borrowed block");
    drop(buf);
    assert_eq!(pool.live_block_cnt(class), 0, "the block returned");
  }
}

/// The userspace machine must leave room for the transport inside the budget.
const _: () = assert!(USER_TLS_SIZE < IDLE_MAX);

#[cfg(not(miri))]
mod wire;
