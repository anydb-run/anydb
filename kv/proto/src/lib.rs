//! Checked-in pure Rust protobuf messages for the TiKV 9 protocol stack.
//!
//! The structs mirror the live `kvproto` revision `08fddd37` and `tipb`
//! revision `cf70966b` wire fields, so they encode and decode the exact format
//! TiKV, PD and TiCDC speak. Legacy helper fields that no live TiKV 9 path
//! uses are omitted. No `build.rs`, `protoc` or code generator runs at build
//! time.
//!
//! Every field name follows the workspace convention: singular names for a
//! single value and a `_li` suffix for repeated values. The `#[prost]` tag
//! attributes keep the upstream field numbers untouched.

pub mod cdcpb;
pub mod coprocessor;
pub mod errorpb;
pub mod keyspacepb;
pub mod kvrpcpb;
pub mod metapb;
pub mod pdpb;
pub mod tikvpb;
pub mod tipb;

/// Fully qualified gRPC method paths.
pub mod path {
  /// Methods of `tikvpb.Tikv`.
  pub mod tikv {
    /// Point read.
    pub const KV_GET: &str = "/tikvpb.Tikv/KvGet";
    /// Range scan.
    pub const KV_SCAN: &str = "/tikvpb.Tikv/KvScan";
    /// Prewrite.
    pub const KV_PREWRITE: &str = "/tikvpb.Tikv/KvPrewrite";
    /// Pessimistic lock.
    pub const KV_PESSIMISTIC_LOCK: &str = "/tikvpb.Tikv/KvPessimisticLock";
    /// Pessimistic rollback; the `KV` prefix is upper case on the wire.
    pub const KV_PESSIMISTIC_ROLLBACK: &str = "/tikvpb.Tikv/KVPessimisticRollback";
    /// Transaction heartbeat.
    pub const KV_TXN_HEART_BEAT: &str = "/tikvpb.Tikv/KvTxnHeartBeat";
    /// Transaction status check.
    pub const KV_CHECK_TXN_STATUS: &str = "/tikvpb.Tikv/KvCheckTxnStatus";
    /// Secondary lock check.
    pub const KV_CHECK_SECONDARY_LOCKS: &str = "/tikvpb.Tikv/KvCheckSecondaryLocks";
    /// Commit.
    pub const KV_COMMIT: &str = "/tikvpb.Tikv/KvCommit";
    /// Cleanup.
    pub const KV_CLEANUP: &str = "/tikvpb.Tikv/KvCleanup";
    /// Batch read.
    pub const KV_BATCH_GET: &str = "/tikvpb.Tikv/KvBatchGet";
    /// Batch rollback.
    pub const KV_BATCH_ROLLBACK: &str = "/tikvpb.Tikv/KvBatchRollback";
    /// Lock scan.
    pub const KV_SCAN_LOCK: &str = "/tikvpb.Tikv/KvScanLock";
    /// Lock resolution.
    pub const KV_RESOLVE_LOCK: &str = "/tikvpb.Tikv/KvResolveLock";
    /// Range deletion.
    pub const KV_DELETE_RANGE: &str = "/tikvpb.Tikv/KvDeleteRange";
    /// Flashback phase one.
    pub const KV_PREPARE_FLASHBACK_TO_VERSION: &str = "/tikvpb.Tikv/KvPrepareFlashbackToVersion";
    /// Flashback phase two.
    pub const KV_FLASHBACK_TO_VERSION: &str = "/tikvpb.Tikv/KvFlashbackToVersion";
    /// Pipelined flush.
    pub const KV_FLUSH: &str = "/tikvpb.Tikv/KvFlush";
    /// Buffer batch read.
    pub const KV_BUFFER_BATCH_GET: &str = "/tikvpb.Tikv/KvBufferBatchGet";
    /// Unconditional range destruction.
    pub const UNSAFE_DESTROY_RANGE: &str = "/tikvpb.Tikv/UnsafeDestroyRange";
    /// Coprocessor request.
    pub const COPROCESSOR: &str = "/tikvpb.Tikv/Coprocessor";
    /// Multiplexed batch commands.
    pub const BATCH_COMMANDS: &str = "/tikvpb.Tikv/BatchCommands";
    /// Store safe timestamp.
    pub const GET_STORE_SAFE_TS: &str = "/tikvpb.Tikv/GetStoreSafeTS";
    /// Store health feedback.
    pub const GET_HEALTH_FEEDBACK: &str = "/tikvpb.Tikv/GetHealthFeedback";
    /// Transaction status broadcast.
    pub const BROADCAST_TXN_STATUS: &str = "/tikvpb.Tikv/BroadcastTxnStatus";
  }

  /// Methods of `pdpb.PD`.
  pub mod pd {
    /// Member list.
    pub const GET_MEMBERS: &str = "/pdpb.PD/GetMembers";
    /// Timestamp oracle stream.
    pub const TSO: &str = "/pdpb.PD/Tso";
    /// One store.
    pub const GET_STORE: &str = "/pdpb.PD/GetStore";
    /// Every store.
    pub const GET_ALL_STORES: &str = "/pdpb.PD/GetAllStores";
    /// Region by key.
    pub const GET_REGION: &str = "/pdpb.PD/GetRegion";
    /// Region by identifier.
    pub const GET_REGION_BY_ID: &str = "/pdpb.PD/GetRegionByID";
    /// Ordered region scan.
    pub const SCAN_REGIONS: &str = "/pdpb.PD/ScanRegions";
    /// Batch region scan.
    pub const BATCH_SCAN_REGIONS: &str = "/pdpb.PD/BatchScanRegions";
    /// Read a keyspace safe point.
    pub const GET_GC_SAFE_POINT_V2: &str = "/pdpb.PD/GetGCSafePointV2";
    /// Advance a keyspace safe point.
    pub const UPDATE_GC_SAFE_POINT_V2: &str = "/pdpb.PD/UpdateGCSafePointV2";
    /// Register a service safe point.
    pub const UPDATE_SERVICE_SAFE_POINT_V2: &str = "/pdpb.PD/UpdateServiceSafePointV2";
    /// Minimum cluster timestamp.
    pub const GET_MIN_TS: &str = "/pdpb.PD/GetMinTS";
    /// GC state of one keyspace.
    pub const GET_GC_STATE: &str = "/pdpb.PD/GetGCState";
    /// Install or replace one GC barrier.
    pub const SET_GC_BARRIER: &str = "/pdpb.PD/SetGCBarrier";
    /// Remove one GC barrier.
    pub const DELETE_GC_BARRIER: &str = "/pdpb.PD/DeleteGCBarrier";
    /// Advance the GC safe point of a keyspace.
    pub const ADVANCE_GC_SAFE_POINT: &str = "/pdpb.PD/AdvanceGCSafePoint";
    /// Advance the transaction safe point of a keyspace.
    pub const ADVANCE_TXN_SAFE_POINT: &str = "/pdpb.PD/AdvanceTxnSafePoint";
    /// GC state of every keyspace.
    pub const GET_ALL_KEYSPACES_GC_STATES: &str = "/pdpb.PD/GetAllKeyspacesGCStates";
  }

  /// Methods of the independent `keyspacepb.Keyspace` service.
  pub mod keyspace {
    /// Load one keyspace.
    pub const LOAD_KEYSPACE: &str = "/keyspacepb.Keyspace/LoadKeyspace";
    /// Watch keyspace metadata.
    pub const WATCH_KEYSPACES: &str = "/keyspacepb.Keyspace/WatchKeyspaces";
    /// Change a keyspace state.
    pub const UPDATE_KEYSPACE_STATE: &str = "/keyspacepb.Keyspace/UpdateKeyspaceState";
    /// Page through keyspaces.
    pub const GET_ALL_KEYSPACES: &str = "/keyspacepb.Keyspace/GetAllKeyspaces";
  }

  /// Methods of `cdcpb.ChangeData`.
  pub mod cdc {
    /// Multiplexed change feed.
    pub const EVENT_FEED_V2: &str = "/cdcpb.ChangeData/EventFeedV2";
  }
}
