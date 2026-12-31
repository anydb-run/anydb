#![cfg(all(target_os = "linux", feature = "tcp", feature = "ktls"))]
#![cfg(not(miri))]

//! Kernel TLS offload view of [`UringSock`].
//!
//! The handle only exposes an offload descriptor while it owns a stream
//! descriptor, so the cases below walk the lifecycle instead of exchanging TLS
//! records: the kernel record layer itself is covered by the socket tests of
//! the selector crate.

#[path = "support/drive.rs"]
mod drive;

use std::time::Duration;

use drive::block_on;
use hio_trait::{
  AsKtlsFd, Domain, DriverCfg, ErrorKind, KtlsCipher, KtlsKey, KtlsVersion, NetDriver, SockCfg,
  SockType,
};
use hio_uring::{UringDriver, UringSock};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Compile-time proof that the handle carries the offload view.
fn assert_ktls_fd<T: AsKtlsFd + ?Sized>() {}

/// Opens and adopts one IPv4 socket of `ty` on `driver`.
fn adopt(driver: &UringDriver, ty: SockType) -> UringSock {
  let unbound = driver
    .sock_open(Domain::V4, ty, &SockCfg::new())
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Key material for one direction, with every byte derived from `seed`.
fn make_key(seed: u8) -> KtlsKey {
  let mut key = [0u8; 32];
  for (idx, slot) in key.iter_mut().enumerate() {
    *slot = seed.wrapping_add(idx as u8);
  }
  KtlsKey {
    version: KtlsVersion::Tls13,
    cipher: KtlsCipher::Aes128Gcm,
    key,
    iv: [seed; 12],
    salt: [0x5a, 0xc3, 0x21, 0x7e],
    seq: 0,
  }
}

#[test]
fn ktls_view_follows_the_socket_lifecycle() {
  assert_ktls_fd::<UringSock>();

  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let tx = make_key(0x11);
  let rx = make_key(0x44);

  // A stream handle hands its raw descriptor to the offload layer.
  let mut stream = adopt(&driver, SockType::Stream);
  let fd = stream.raw_fd();
  assert!(fd >= 0, "an adopted stream has no descriptor");
  assert_eq!(
    stream.ktls_raw_fd(),
    Some(fd),
    "the stream hid its offload descriptor"
  );
  // A stream that never connected has no record layer the kernel could attach,
  // so the install reaches the kernel and reports its own refusal.
  assert!(
    stream
      .install_ktls(&tx, &rx)
      .expect_err("unconnected offload was accepted")
      .raw_os_error()
      .is_some(),
    "unconnected install did not report a kernel error"
  );

  // A datagram handle carries no byte stream, so it exposes no offload view.
  let dgram = adopt(&driver, SockType::Dgram);
  assert_eq!(
    dgram.ktls_raw_fd(),
    None,
    "datagram socket exposed an offload fd"
  );
  assert_eq!(
    dgram
      .install_ktls(&tx, &rx)
      .expect_err("datagram offload was accepted")
      .kind(),
    ErrorKind::Unsupported
  );

  // Detaching the descriptor leaves the handle closed, so both the view and the
  // install refuse it instead of touching a stale descriptor number.
  let owned = stream.detach_fd().expect("detach returned no descriptor");
  assert_eq!(
    stream.ktls_raw_fd(),
    None,
    "detached handle kept an offload fd"
  );
  assert_eq!(
    stream
      .install_ktls(&tx, &rx)
      .expect_err("detached handle was accepted")
      .kind(),
    ErrorKind::InvalidInput,
    "a closed handle reports the shared installer's invalid-descriptor error"
  );
  drop(owned);

  block_on(&driver, driver.sock_close(dgram)).expect("datagram close failed");
  drop(stream);
}
