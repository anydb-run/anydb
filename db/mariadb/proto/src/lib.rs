//! MariaDB 13 wire-protocol framing primitives.
//!
//! Every physical packet starts with a three-byte little-endian payload length
//! followed by a one-byte sequence id. The crate owns that header and the
//! protocol constants shared by the session, replication and admin layers.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod packet;

use anydb_base::EngineKind;
pub use error::{Error, Result};
pub use packet::{HEADER_LEN, MAX_PAYLOAD_LEN, PacketHeader, validate_payload_len};

/// Engine discriminant served by this protocol.
pub const ENGINE: EngineKind = EngineKind::MariaDb;

/// Protocol version advertised in the initial handshake.
pub const PROTOCOL_VERSION: u8 = 10;

/// Default listener port of the MariaDB engine.
pub const DEFAULT_PORT: u16 = ENGINE.default_port();

/// First four bytes of every v4 binlog event.
pub const BINLOG_MAGIC: [u8; 4] = [0xfe, 0x62, 0x69, 0x6e];
