#![cfg(all(target_os = "linux", feature = "udp"))]

//! State transitions of the cached datagram segmentation-offload probe.

use std::{io, os::fd::RawFd};

use hio_posix::{
  net_ext::{GSO_OFF, GSO_PROBE_SEG},
  udp::UdpAux,
};
use hio_trait::{Domain, GSO_MAX_PAYLOAD_V4};
use libc::{AF_INET, SOCK_DGRAM, close, socket};

#[test]
fn rejected_probe_is_sticky() {
  let aux = UdpAux::new();
  // An invalid descriptor makes the probe fail, so every call reports one byte
  // and the state stays off.
  for _ in 0..3 {
    assert_eq!(aux.gso_max_seg(-1, Domain::V4), 1);
  }
  assert_eq!(aux.gso_state(), GSO_OFF);
  assert!(aux.gso_disabled());
}

#[test]
fn accepted_probe_caches_the_answer() {
  // SAFETY: the call only reads its argument list and returns a fresh
  // descriptor or -1.
  let fd: RawFd = unsafe { socket(AF_INET, SOCK_DGRAM, 0) };
  assert!(fd >= 0, "socket: {}", io::Error::last_os_error());
  let aux = UdpAux::new();
  let seg = aux.gso_max_seg(fd, Domain::V4);
  // A kernel without the option reports one byte; a supported one reports the
  // domain maximum, or the probe size if its reset failed.
  assert!(seg == 1 || seg == GSO_PROBE_SEG as u16 || seg == GSO_MAX_PAYLOAD_V4);
  // The answer is cached, so the second call agrees with the first.
  assert_eq!(aux.gso_max_seg(fd, Domain::V4), seg);
  assert_eq!(aux.gso_disabled(), seg == 1);
  // SAFETY: `fd` was returned by `socket` above and is closed exactly once.
  unsafe { close(fd) };
}
