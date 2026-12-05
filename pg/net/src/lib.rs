//! Per-core PostgreSQL network layer over `anydb_net` and `hio`.
//!
//! The crate owns the PostgreSQL-specific transport framing on top of
//! [`anydb_net`]: startup negotiation that answers `SSLRequest` and upgrades
//! through [`anydb_net::TlsAcceptorSlot`], a pooled frame channel, and the
//! outbound logical replication client.

mod cfg;
mod dial;
mod error;
mod listener;
mod pg_stream;
mod proto;
mod repl_client;

pub use cfg::{
  DEFAULT_FLUSH_THRESHOLD, DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, DEFAULT_STARTUP_TIMEOUT,
  DEFAULT_UDS_DIR, FRAME_HEADER_LEN, LEN_FIELD_LEN, MIN_FRAME_LEN, MIN_STARTUP_LEN, NetCfg,
  STARTUP_HEAD_LEN, StreamCfg, uds_path,
};
pub use dial::{Endpoint, connect_tcp, connect_uds, dial};
pub use error::{Error, Result};
pub use listener::{Conn, Incoming, Listener, negotiate};
pub use pg_stream::{Frame, IdleState, PgStream, StartupPacket};
pub use repl_client::{OwnedReplMsg, PgReplClient, ReplCfg};
