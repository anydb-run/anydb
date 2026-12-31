#![cfg(feature = "std")]
//! Lossless error and path contracts that the `std` feature unlocks.
//!
//! These checks pin the two properties that make the `no_std` contract usable
//! from a host: an [`IoError`] keeps the raw system code across both standard
//! conversions, and the path views keep non-UTF-8 name bytes untouched.

use std::{
  error::Error,
  io::{Error as IoStdError, ErrorKind as IoKind},
  net::{TcpStream, UdpSocket},
  time::Duration,
};

use hio_trait::{
  Domain, ErrorKind, IntoPathView, IoDriver, IoError, IoResult, NetDriver, NetStdDriver, PathOwned,
  PathView, RemoteWake, SockCfg, SockType,
};

#[test]
fn io_error_keeps_the_raw_system_code() {
  let err = IoError::from_os(ErrorKind::PermissionDenied, 13);
  assert_eq!(err.kind(), ErrorKind::PermissionDenied);
  assert_eq!(err.raw_os_error(), Some(13));

  // Inbound: a real errno is classified and preserved.
  let from_std = IoError::from(IoStdError::from_raw_os_error(2));
  assert_eq!(from_std.kind(), ErrorKind::NotFound);
  assert_eq!(from_std.raw_os_error(), Some(2));

  // Outbound: the raw code round-trips byte for byte.
  let back: IoStdError = from_std.into();
  assert_eq!(back.raw_os_error(), Some(2));
  assert_eq!(back.kind(), IoKind::NotFound);

  // A kind-only error carries no system code and maps back by class.
  let plain = IoError::new(ErrorKind::TimedOut);
  assert_eq!(plain.raw_os_error(), None);
  let plain_std: IoStdError = plain.into();
  assert_eq!(plain_std.kind(), IoKind::TimedOut);

  // Closed-handle classification stays distinct from a generic `Other`.
  assert!(IoError::closed().is_closed());
  assert!(!IoError::new(ErrorKind::Other).is_closed());

  assert_eq!(plain.to_string(), "timed out");
  assert!(plain.source().is_none());
  assert_eq!(err.to_string(), "permission denied (os error 13)");
}

#[test]
fn error_kind_discriminants_stay_stable() {
  // `IoError` is `#[repr(C)]` over `#[repr(u8)] ErrorKind`, so the numbers are
  // ABI: `Other` stays at 18 and later kinds append after it.
  assert_eq!(ErrorKind::Other as u8, 18);
  assert_eq!(ErrorKind::DirectoryNotEmpty as u8, 19);
  assert_eq!(ErrorKind::HostUnreachable as u8, 20);
  assert_eq!(ErrorKind::NetworkUnreachable as u8, 21);
  assert_eq!(ErrorKind::MessageTooLong as u8, 22);
  assert_eq!(ErrorKind::ReadOnlyFilesystem as u8, 23);
  assert_eq!(ErrorKind::NotADirectory as u8, 24);
}

/// Checks both standard conversions and the display text of one kind.
fn assert_kind_round_trip(kind: ErrorKind, std_kind: IoKind, text: &str) {
  assert_eq!(ErrorKind::from_std(std_kind), kind);
  assert_eq!(kind.as_str(), text);
  assert_eq!(kind.to_std(), std_kind);

  let err: IoStdError = IoError::new(kind).into();
  assert_eq!(err.kind(), std_kind);
  assert_eq!(err.to_string(), text);
}

#[test]
fn directory_not_empty_round_trips() {
  assert_kind_round_trip(
    ErrorKind::DirectoryNotEmpty,
    IoKind::DirectoryNotEmpty,
    "directory not empty",
  );
}

#[test]
fn unreachable_kind_round_trip() {
  assert_kind_round_trip(
    ErrorKind::HostUnreachable,
    IoKind::HostUnreachable,
    "host unreachable",
  );
  assert_kind_round_trip(
    ErrorKind::NetworkUnreachable,
    IoKind::NetworkUnreachable,
    "network unreachable",
  );
  assert_kind_round_trip(
    ErrorKind::ReadOnlyFilesystem,
    IoKind::ReadOnlyFilesystem,
    "read-only filesystem",
  );
  assert_kind_round_trip(
    ErrorKind::NotADirectory,
    IoKind::NotADirectory,
    "not a directory",
  );
}

#[test]
fn io_result_aliases_match_the_standard_shape() {
  fn fail() -> IoResult<u8> {
    Err(IoError::from_os(ErrorKind::BrokenPipe, 32))
  }

  let res = fail();
  assert_eq!(res.unwrap_err().raw_os_error(), Some(32));
}

#[test]
fn path_view_keeps_non_utf8_bytes() {
  // A slash followed by two bytes that cannot appear in UTF-8.
  const RAW: &[u8] = b"/\xFF\xFElog";

  let view = PathView::new(RAW);
  assert_eq!(view.as_bytes(), RAW);
  assert_eq!(view.len(), RAW.len());
  assert_eq!(view.to_str(), None);
  assert!(!view.is_empty());
  assert_eq!(view.into_path_view(), view);

  let owned = PathOwned::from(RAW);
  assert_eq!(owned.as_bytes(), RAW);
  assert_eq!(owned.as_view(), view);
  assert_eq!(owned.to_str(), None);
  assert_eq!(owned.clone().into_vec(), RAW.to_vec());

  // A borrowed owner converts without allocating a new path value.
  let borrowed: PathView<'_> = (&owned).into_path_view();
  assert_eq!(borrowed, view);
}

#[cfg(unix)]
#[test]
fn std_path_conversions_keep_non_utf8_bytes() {
  use std::{
    ffi::OsString,
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::PathBuf,
  };

  const RAW: &[u8] = b"/tmp/\xFFname";
  let path = PathBuf::from(OsString::from_vec(RAW.to_vec()));

  assert_eq!(path.into_path_view().as_bytes(), RAW);
  assert_eq!(PathOwned::from(path.as_path()).as_bytes(), RAW);
  assert_eq!(PathView::from(path.as_path()).as_bytes(), RAW);

  let owned = PathOwned::from(RAW);
  assert_eq!(owned.to_path_buf().as_os_str().as_bytes(), RAW);

  // Consuming conversion adopts the byte buffer in place on Unix.
  let owned = PathOwned::new(RAW.to_vec());
  let ptr = owned.as_bytes().as_ptr();
  let path = owned.into_path_buf();
  assert_eq!(path.as_os_str().as_bytes(), RAW);
  assert_eq!(path.as_os_str().as_bytes().as_ptr(), ptr);

  // `From<PathOwned>` takes the same zero-copy path.
  let owned = PathOwned::new(RAW.to_vec());
  let ptr = owned.as_bytes().as_ptr();
  let path: PathBuf = owned.into();
  assert_eq!(path.as_os_str().as_bytes().as_ptr(), ptr);
}

#[derive(Clone)]
struct DummyWake;

impl RemoteWake for DummyWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

struct DummySockDriver;

impl IoDriver for DummySockDriver {
  type Wake = DummyWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    Ok(0)
  }

  fn local_wake(&self) -> Self::Wake {
    DummyWake
  }
}

impl NetDriver for DummySockDriver {
  type UnboundSock = ();
  type Sock = ();
  type BufPool = ();
  type ManagedBuf = Vec<u8>;

  fn sock_open(&self, _domain: Domain, _ty: SockType, _cfg: &SockCfg) -> IoResult<()> {
    Ok(())
  }

  fn sock_adopt(&self, _unbound: ()) -> IoResult<()> {
    Ok(())
  }

  fn buf_pool_new(&self, _buf_cap: u16, _buf_len: u32) -> IoResult<()> {
    Ok(())
  }

  async fn sock_close(&self, _sock: ()) -> IoResult<()> {
    Ok(())
  }
}

impl NetStdDriver for DummySockDriver {
  fn sock_from_std_tcp(&self, _sock: TcpStream) -> IoResult<()> {
    Ok(())
  }

  fn sock_from_std_udp(&self, _sock: UdpSocket) -> IoResult<()> {
    Ok(())
  }
}

#[test]
fn net_std_driver_is_exported_only_with_std() {
  // A backend that names `NetStdDriver` compiles only when the crate was built
  // with the `std` feature; the `--no-default-features` builds prove the trait
  // and its two standard socket conversions are absent there.
  fn accepts_net_std<D: NetStdDriver>() {}
  accepts_net_std::<DummySockDriver>();
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn oversized_datagram_maps_to_message_too_long() {
  // Linux reports `EMSGSIZE` as 90; the standard library still calls it
  // `Uncategorized`, so the portable layer recovers the class from the code.
  let err = IoError::from(IoStdError::from_raw_os_error(90));
  assert_eq!(err.kind(), ErrorKind::MessageTooLong);
  assert_eq!(err.raw_os_error(), Some(90));
  assert_eq!(
    IoError::new(ErrorKind::MessageTooLong).to_string(),
    "message too long"
  );
}
