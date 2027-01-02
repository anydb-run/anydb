//! Cross-core cancellation routing, per-core session-identity interning,
//! and PID-indexed idle-slot observation over `hio_conn`.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod cancel;
mod identity;
mod idle_slot;

pub use cancel::{
  CANCEL_INBOX_CAP, CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq,
  CancelTaskGuard, MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, PID_CORE_BITS, PID_CORE_CNT,
  PID_CORE_MASK, PID_CORE_MAX, PID_CORE_SHIFT, PID_NODE_BITS, PID_NODE_MASK, PID_NODE_SHIFT,
  PID_SEQ_BITS, PID_SEQ_BROADCAST, PID_SEQ_MASK, PID_SEQ_SHIFT, constant_time_eq,
  derive_cancel_secret, encode_pid, is_local_pid, is_valid_session_pid, pid_core, pid_is_broadcast,
  pid_node_id, serve_cancel, serve_cancel_with, spawn_cancel_dispatch,
};
pub use hio_conn::Shutdown;
pub use identity::SessionIdentityTable;
pub use idle_slot::IdleSlotHandle;
