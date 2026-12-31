//! Optional single-node embedded assembly over the real symmetric storage stack.
//!
//! Enabling the `local` feature re-exports the shared assembly entry implemented
//! by `anydb_srv::server::local_stack`, which composes a segment-append
//! `DiskObjStore`, an NVMe `HybridCache` and a leased `ShardMgr` inside one data
//! directory. The default build keeps the crate as a thin protocol bridge
//! without these storage dependencies.

pub use anydb_srv::server::local_stack::{
  CACHE_DIR, CommitUsageMeter, EPOCH_FILE, KvNamespace, LocalCfg, LocalError, LocalKvStore,
  LocalNode, LocalObjStore, NamespaceUsageDelta, OBJ_DIR, open_local,
};
