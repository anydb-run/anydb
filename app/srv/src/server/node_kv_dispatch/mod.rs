//! Thread-local KV dispatcher, bounded concurrent core mailbox, remote lease RPC authority, and lease renewal.

#[cfg(feature = "role-kv")]
mod auth;
#[cfg(feature = "role-kv")]
mod cmd;
#[cfg(feature = "role-kv")]
mod dispatch;
#[cfg(feature = "role-kv")]
mod lease;
#[cfg(feature = "role-kv")]
mod lease_shutdown;
#[cfg(feature = "role-kv")]
mod lease_startup;
#[cfg(feature = "role-kv")]
mod mailbox;
#[cfg(feature = "role-kv")]
mod router;

#[cfg(feature = "role-kv")]
#[inline]
pub(super) fn shard_owner_core(shard_id: u64, total_cores: usize) -> usize {
  usize::try_from(shard_id).unwrap_or(0) % total_cores.max(1)
}

#[cfg(feature = "role-kv")]
#[doc(hidden)]
pub use dispatch::__test_reply_pool;
#[cfg(feature = "role-kv")]
pub use dispatch::{CoreKvCmd, NodeCoreKvDispatch, NodeShardMgr, NotDrainedCache};
#[cfg(feature = "role-kv")]
pub use lease::{LeaseRenewArgs, spawn_lease_renew_loop};
#[cfg(feature = "role-kv")]
#[doc(hidden)]
pub use lease::{build_roster_members, install_shard_coverage_roster};
#[cfg(feature = "role-kv")]
pub(super) use {
  auth::{KvMeshCmd, NodeLeaseAuthority, RpcWitnessLeaseAuthority, spawn_kv_mesh_actor},
  dispatch::{
    COLD_REPLY_POOL_CAP, CoreRelCmd, HOT_REPLY_POOL_CAP, MeshStopSignal, PooledReply,
    is_shard_drained, pooled_raw_reply_channel_with_cap, pooled_reply_channel_with_cap,
  },
  lease_shutdown::revoke_grants_on_shutdown,
  lease_startup::{StartupLease, acquire_startup},
  mailbox::spawn_core_kv_mailbox_loop,
  router::{KvRpcMultipathSpec, spawn_kv_rpc_server_multipath, spawn_shard_ctrl_router},
};
