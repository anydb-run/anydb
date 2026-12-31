//! Datagram primitives on top of the shared readiness handle.
//!
//! Every path follows the same shape. The socket registers its interest when it
//! is adopted, an operation waits on the cached readiness of its side before it
//! calls the kernel, and a `WouldBlock` clears the matching bits and parks
//! until the next report.
//!
//! A batch moves one message per datagram by default. The loop may replace the
//! per-message calls with one OS-level batched call through [`UdpBatchHost`];
//! either way each slot reports its own address, ECN code point and length, so
//! the metadata contract stays exact.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use hio_trait::UdpPktMeta;

mod batch;
mod driver_macro;
mod entry;
mod msg;
mod raw;

pub use batch::UdpBatchHost;
pub use entry::{
  dont_frag_ok, gso_max_seg, set_gro, set_tos_ecn, set_ttl, try_recv_batch, try_recv_connected,
  try_recv_from, try_send_batch, try_send_connected, try_send_gso, try_send_to, udp_bind,
  udp_connect, udp_local_addr, udp_recv_batch, udp_recv_connected, udp_recv_from,
  udp_recv_meta_from, udp_send_batch, udp_send_connected, udp_send_gso, udp_send_to,
};
pub use msg::{MsghdrX, empty_msg, recv_msg_loop, send_msg_loop};

/// Message returned when a window made no progress.
const TXT_ZERO_PROGRESS: &str = "the kernel accepted no datagram";

/// Metadata of a batch slot the kernel did not fill.
const META_ZERO: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};
