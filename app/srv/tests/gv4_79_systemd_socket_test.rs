//! Regression checks for `GV4_79`: shared systemd socket adoption verifies
//! `SO_TYPE` before wrapping inherited descriptors.
#![cfg(all(unix, any(feature = "dns", feature = "mail_send")))]

use std::{
  ffi::c_void,
  mem::size_of,
  net::{TcpListener, UdpSocket},
  os::fd::AsRawFd,
};

use anydb_srv::service::adopt_tcp_listener_from_fds;
#[cfg(feature = "dns")]
use anydb_srv::service::adopt_udp_socket_from_fds;
use sd_reload::ListenFd;

fn listen_fd(fd: i32) -> ListenFd {
  ListenFd { fd, name: None }
}

fn fd_socket_type(fd: i32) -> Option<libc::c_int> {
  let mut sock_type: libc::c_int = 0;
  let mut len = size_of::<libc::c_int>() as libc::socklen_t;
  // SAFETY: `sock_type` and `len` are live stack locals; the kernel writes one
  // `c_int` through the pointer and updates `len` without exceeding storage.
  let rc = unsafe {
    libc::getsockopt(
      fd,
      libc::SOL_SOCKET,
      libc::SO_TYPE,
      (&raw mut sock_type).cast::<c_void>(),
      &raw mut len,
    )
  };
  (rc == 0).then_some(sock_type)
}

#[test]
fn tcp_adopt_skips_udp_descriptor_on_same_port() {
  let udp = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
  let port = udp.local_addr().expect("udp addr").port();
  let tcp = TcpListener::bind(("127.0.0.1", port)).expect("bind tcp");
  let adopted = adopt_tcp_listener_from_fds(
    port,
    [listen_fd(udp.as_raw_fd()), listen_fd(tcp.as_raw_fd())],
  )
  .expect("adopt tcp")
  .expect("tcp listener must be adopted");
  assert_eq!(adopted.local_addr().expect("adopted addr").port(), port);
  assert_eq!(
    fd_socket_type(adopted.as_raw_fd()),
    Some(libc::SOCK_STREAM),
    "adopted descriptor must remain a stream socket"
  );
}

#[test]
fn tcp_adopt_ignores_udp_only_descriptor() {
  let udp = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
  let port = udp.local_addr().expect("udp addr").port();
  let adopted = adopt_tcp_listener_from_fds(port, [listen_fd(udp.as_raw_fd())]).expect("adopt tcp");
  assert!(
    adopted.is_none(),
    "udp descriptor must not be adopted as tcp"
  );
}

#[cfg(feature = "dns")]
#[test]
fn udp_adopt_skips_tcp_descriptor_on_same_port() {
  let tcp = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  let port = tcp.local_addr().expect("tcp addr").port();
  let udp = UdpSocket::bind(("127.0.0.1", port)).expect("bind udp");
  let adopted = adopt_udp_socket_from_fds(
    port,
    [listen_fd(tcp.as_raw_fd()), listen_fd(udp.as_raw_fd())],
  )
  .expect("adopt udp")
  .expect("udp socket must be adopted");
  assert_eq!(adopted.local_addr().expect("adopted addr").port(), port);
  assert_eq!(
    fd_socket_type(adopted.as_raw_fd()),
    Some(libc::SOCK_DGRAM),
    "adopted descriptor must remain a datagram socket"
  );
}
