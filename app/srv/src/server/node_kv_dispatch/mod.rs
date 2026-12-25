//! Thread-local KV dispatcher, bounded concurrent core mailbox, remote lease RPC authority, and lease renewal.

#[cfg(feature = "role-kv")]
mod auth;
#[cfg(feature = "role-kv")]
mod dispatch;
#[cfg(feature = "role-kv")]
mod lease;
#[cfg(feature = "role-kv")]
mod mailbox;
#[cfg(feature = "role-kv")]
mod router;

#[cfg(feature = "role-kv")]
pub use dispatch::{CoreKvCmd, CoreRelCmd, NodeCoreKvDispatch, NodeShardMgr};
#[cfg(feature = "role-kv")]
pub(super) use {
  auth::{KvMeshCmd, NodeLeaseAuthority, RpcWitnessLeaseAuthority, spawn_kv_mesh_actor},
  lease::{LeaseRenewArgs, spawn_lease_renew_loop},
  mailbox::spawn_core_kv_mailbox_loop,
  router::{spawn_kv_rpc_server, spawn_shard_ctrl_router},
};
