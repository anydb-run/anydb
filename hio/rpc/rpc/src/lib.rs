//! Per-core `!Send` multiplexed RPC over [`hio_quic_plain`], [`RpcConn`], and [`icode`].
//!
//! Replaces gRPC/HTTP2/Protobuf on trusted datacenter networks with compact
//! little-endian frame headers (v2), relative monotonic timeout budgets,
//! cooperative cancellation, bounded admission control, optional idempotency
//! keys, deterministic `icode` payloads, one QUIC bidirectional stream per
//! RPC invocation, and plane-isolated multi-path ECF/BLEST scheduling.

mod client;
mod codec;
mod conn;
mod ctx;
mod error;
mod frame;
mod idem;
mod mpath;
#[cfg(all(feature = "quic-plain", feature = "quic-mtls"))]
mod peer;
mod server;

#[cfg(feature = "quic-plain")]
pub use client::RpcClient;
pub use client::{CallOpts, ConnRpcClient, RetryPolicy};
pub use codec::{decode_msg, encode_msg};
pub use conn::{RpcConn, RpcStream};
pub use ctx::{CallBudget, CallCtx};
pub use error::{ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, RpcErr, RpcResult};
pub use frame::{
  FRAME_VER, IncrementalFrameReader, MsgKind, RpcFrame, RpcFrameHead, read_rpc_frame,
  read_rpc_frame_head, read_rpc_frame_limited, write_rpc_frame,
};
#[cfg(feature = "quic-plain")]
pub use frame::{read_frame, read_frame_limited, write_frame};
pub use hio_ctrl::ExpBackoff;
pub use hio_sync::{AbortFut, AbortSource, AbortToken};
pub use idem::{
  DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL, IDEM_DONE_ERR, IDEM_DONE_OK, IDEM_IN_FLIGHT, IDEM_UNKNOWN,
  IdemBegin, IdemGuard, IdemOutcome, IdemQueryStatus, IdemState, IdemTable, IdemWait,
  idem_wait_error,
};
pub use mpath::{
  CallPlan, EcfBlestPathSelector, MAX_PATHS, MultiPathCfg, MultiPathRpcClient, NetClass, PathId,
  PathMeta, PathSelector, PathSlotView, PathState, Plane, PlaneMask, SchedMode,
};
#[cfg(all(feature = "quic-plain", feature = "quic-mtls"))]
pub use peer::{PeerResetWatch, PeerRpcConn, PeerRpcStream};
#[cfg(all(feature = "quic-plain", feature = "quic-mtls"))]
pub use server::PeerRpcSetServer;
#[cfg(feature = "quic-mtls")]
pub use server::{MtlsRpcServer, MtlsRpcSetServer};
pub use server::{
  ResetWatcher, RpcAcceptConn, RpcServerCore, RpcServerStream, ServerLimits, ServerMetrics,
  StreamRpcHandler, send_rpc_err,
};
#[cfg(feature = "quic-plain")]
pub use server::{RpcHandler, RpcServer, RpcSetServer, send_err};
