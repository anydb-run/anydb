//! Oracle TNS Thin wire protocol.
//!
//! The crate is a pure slice codec for the Oracle Net envelope and the TTC
//! messages it carries:
//!
//! - [`TnsHeader`], [`TnsPacket`] and the packet-kind constants describe the
//!   8-byte TNS header, including `CONNECT`/`ACCEPT`/`REDIRECT`/`REFUSE`,
//!   `DATA`, `MARKER`, `RESEND`, `ABORT` and `NULL` packets.
//! - [`ConnectDescriptor`] parses `DESCRIPTION`/`ADDRESS`/`CONNECT_DATA`
//!   grammar, including `SERVICE_NAME=<tenant>/<pdb>` and `SID`.
//! - [`TtcFrame`] frames TTC messages and upgrades to the `NSPTL` 32-bit
//!   length extension when the peer negotiated version 315 or later.
//! - [`ProtocolNegotiation`], [`DataTypeNegotiation`], [`Dty`] and the
//!   [`OracleVerifier`] handshake cover session negotiation and
//!   `O5LOGON`/`O7LOGON` exchange.
//! - [`Oall8Request`], [`TransactionRequest`], [`ControlRequest`], [`LobRead2`],
//!   [`LobWrite2`] and [`OerError`] cover the TTC remote calls.
//!
//! Decoding borrows from the caller's input and encoding writes into a
//! caller-provided scratch buffer, so a session can keep one packet buffer for
//! its whole lifetime. The crate performs no IO and holds no runtime state.
//!
//! `hio_tls` provides the kernel TLS capability flag so a TNS listener can
//! advertise offloaded record protection without probing the kernel itself.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod buf;
mod connect;
mod descriptor;
mod error;
mod logon;
mod packet;
mod tls;
mod ttc;

use core::net::SocketAddr;

use anydb_base::EngineKind;
use anydb_net::NetConn;
pub use buf::{Reader, Writer};
pub use connect::{
  AcceptPacket, Address, CONNECT_DATA_OFFSET, CONNECT_HEADER_LEN, ConnectData, ConnectDescriptor,
  ConnectHeader, ConnectPacket, UserAtTenant, decode_redirect, decode_refuse, encode_redirect,
  encode_refuse, parse_user_at_tenant, split_service_name,
};
pub use error::{Error, Result};
use hio_tls::ktls_compiled;
pub use logon::{
  AuthChallenge, AuthResponse, LOGON_SALT_LEN, LOGON_SESSION_KEY_LEN, LogonMode, OracleVerifier,
  entropy_fill, entropy_vec,
};
pub use packet::{
  MAX_TNS_CONNECT_DATA, MAX_TNS_PACKET, TNS_ABORT, TNS_ACCEPT, TNS_ACK, TNS_CHARSET_AL32UTF8,
  TNS_CONNECT, TNS_DATA, TNS_DEFAULT_SDU, TNS_DEFAULT_TDU, TNS_HEADER_LEN, TNS_MARKER, TNS_NULL,
  TNS_REDIRECT, TNS_REFUSE, TNS_RESEND, TNS_VERSION_315, TNS_VERSION_COMPAT, TNS_VERSION_DESIRED,
  TnsHeader, TnsKind, TnsPacket, encode_packet, fragment_into, split_packet, split_packet_bounded,
  split_packet_checked, split_packet_kind, write_packet,
};
pub use tls::{TCPS_PROTOCOL, TcpsCfg, tenant_of_conn, tenant_of_sni};
pub use ttc::{
  ControlRequest, DATA_TYPE_DEF_LEN, DataTypeDef, DataTypeNegotiation, Dty, LOB_PIECE_FIRST,
  LOB_PIECE_LAST, LOB_PIECE_NEXT, LobChunk, LobRead2, LobWrite2, NSPTL_LONG_LEN, NSPTL_LONG_MARKER,
  NSPTL_SHORT_LEN, OALL8_EXECUTE, OALL8_FETCH, OALL8_PARSE, OALL8_RETURNING, OER_SQLSTATE_LEN,
  Oall8Bind, Oall8Request, OerError, PROTOCOL_NEGOTIATION_LEN, ProtocolNegotiation, Row, RowSet,
  TTC_FUNC_AUTH_PHASE_ONE, TTC_FUNC_LOB_READ2, TTC_FUNC_LOB_WRITE2, TTC_FUNC_LOGOFF,
  TTC_FUNC_O5LOGON, TTC_FUNC_O7LOGON, TTC_FUNC_OALL8, TTC_FUNC_OCLOSE, TTC_FUNC_OCOMMIT,
  TTC_FUNC_OOPEN, TTC_FUNC_OPING, TTC_FUNC_OROLLBACK, TTC_MSG_DATA_TYPE, TTC_MSG_ERROR,
  TTC_MSG_FUNCTION, TTC_MSG_LOB, TTC_MSG_PROTOCOL, TTC_MSG_ROW_DATA, TTC_MSG_ROW_HEADER,
  TTC_MSG_STATUS, TTC_MSG_WARNING, TransactionRequest, TtcFrame, TtcFunction, TtcMsgKind,
  TtcRequest, TtcWriter,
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
