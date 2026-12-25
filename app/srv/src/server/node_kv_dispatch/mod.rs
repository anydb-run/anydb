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
pub use dispatch::{CoreKvCmd, CoreRelCmd, NodeCoreKvDispatch};
#[cfg(feature = "role-kv")]
pub(super) use {
  auth::{KvMeshCmd, NodeLeaseAuthority, RpcWitnessLeaseAuthority, spawn_kv_mesh_actor},
  lease::{
    LeaseRenewArgs, spawn_lease_renew_loop, spawn_shard_ctrl_router, spawn_kv_rpc_server,
  },
  mailbox::spawn_core_kv_mailbox_loop,
};
