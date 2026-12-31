//! Lazy handshake tests for the `std_net` scenes.

use std::fs::read_dir;

use super::*;

/// Open descriptors of this process, used to observe the lazy handshake.
///
/// `/dev/fd` enumerates them on Linux (through `/proc/self/fd`) and on the
/// BSDs, and the directory handle itself appears identically in every count.
fn fd_cnt() -> usize {
  read_dir("/dev/fd").expect("list open descriptors").count()
}

#[test]
fn scene_construction_defers_the_handshake() {
  let base = fd_cnt();
  let echo = Echo64::new();
  let udp = UdpPing::new();
  let multi = EchoMulti64::new();
  let proxy = TcpProxy4k::new();
  let batch = UdpBatch64::new();
  assert_eq!(fd_cnt(), base, "construction must not open a socket");

  // The first prep still performs the whole handshake.
  let mut echo = echo;
  <Echo64 as SyncCase>::prep(&mut echo);
  assert!(fd_cnt() > base, "prep must open the echo endpoints");

  drop((echo, udp, multi, proxy, batch));
  assert_eq!(fd_cnt(), base, "dropping a scene must close its endpoints");
}
