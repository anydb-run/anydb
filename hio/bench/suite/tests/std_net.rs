//! Lazy handshake tests for the `std_net` scenes.

#![cfg(unix)]

use std::fs::read_dir;

use hio_bench::std_net_registry;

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
  let mut reg = std_net_registry();
  assert_eq!(fd_cnt(), base, "construction must not open a socket");

  // The first prep still performs the whole handshake.
  let echo = reg
    .entry_li
    .iter_mut()
    .find(|entry| entry.scene == "net/tcp_echo_64b" && entry.imp == "std")
    .expect("net/tcp_echo_64b std entry");
  (echo.prep)();
  assert!(fd_cnt() > base, "prep must open the echo endpoints");

  drop(reg);
  assert_eq!(fd_cnt(), base, "dropping a scene must close its endpoints");
}
