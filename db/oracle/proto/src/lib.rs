//! Oracle TNS Thin packet framing.
//!
//! The crate is a pure slice codec for the Oracle Net wire envelope: it owns
//! the 8-byte TNS packet header, the packet-type discriminants and the
//! connection helpers the listener needs. It performs no IO and holds no
//! runtime state.
//!
//! `hio_tls` provides the kernel TLS capability flag so a TNS listener can
//! advertise offloaded record protection without probing the kernel itself.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod error;
mod packet;

use core::net::SocketAddr;

use anydb_base::EngineKind;
use anydb_net::NetConn;
pub use error::{Error, Result};
use hio_tls::ktls_compiled;
pub use packet::{
  TNS_ACCEPT, TNS_ACK, TNS_CONNECT, TNS_DATA, TNS_HEADER_LEN, TNS_MARKER, TNS_NULL, TNS_REFUSE,
  TnsHeader, split_packet,
};

/// Engine discriminant served by this protocol.
pub const ENGINE: EngineKind = EngineKind::Oracle;

/// Default listener port of the Oracle engine.
pub const DEFAULT_PORT: u16 = ENGINE.default_port();

/// Whether this build can offload TNS record protection to the Linux kernel.
pub const KTLS_COMPILED: bool = ktls_compiled();

/// Peer address of one TNS transport, or `None` for a local socket.
#[inline]
#[must_use]
pub fn peer_of(conn: &NetConn) -> Option<SocketAddr> {
  conn.peer
}
