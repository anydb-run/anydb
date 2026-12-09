//! TiKV 9 client for anydb.
//!
//! The crate is the single layer that injects and strips the API v2
//! `x{keyspace}` prefix. It runs entirely on one `hio` core: region routing,
//! TSO batching, Percolator transactions, unary coprocessor scheduling and CDC
//! all stay `!Send` and allocation-light.
//!
//! [`mock`] provides a deterministic in-memory TiKV, PD, keyspace and CDC
//! simulator that several clients with different keyspaces can share.

mod backend;
mod cdc;
mod cfg;
mod copr;
mod error;
mod http;
mod join;
mod keyspace;
mod lock;
#[cfg(feature = "mock")]
mod mock;
mod pd;
mod real;
mod region;
mod retry;
pub mod rpc;
mod sched;
mod transport;
mod txn;
mod usage;

pub use backend::{
  ClusterBackend, CoprReq, CoprTask, DestroyReq, GetReq, KvBackend, KvClient, KvIdentity, Route,
  ScanReq, TikvCluster,
};
pub use cdc::{
  CdcBatch, CdcClient, CdcEvent, CdcOp, CdcPollReq, CdcPollResp, CdcSource, GrpcCdcSource,
  OldValueCache, ResolvedWatermark,
};
pub use cfg::connect_transport;
pub use copr::{
  AnalyzeRun, CoprBatch, CoprClient, CoprOpt, CoprRow, CoprRun, CoprStream, CoprValue, DagPlan,
  ExecNode, PagingRamp, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, decode_select, field_tp, field_type,
  field_type_of_column, wider_sql_type,
};
pub use error::{KvError, KvResult, LockedKey};
pub use keyspace::{
  ContextCfg, KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID, resolve_keyspace,
  resolve_keyspace_layout, table_key, unsafe_destroy_range,
};
pub use lock::{LockResolver, RESOLVED_LOCK_CACHE_CAP, ResolveOutcome, ResolvedLockCache};
#[cfg(feature = "mock")]
pub use mock::{MockCluster, MockCoprCall, MockRegion, MockTiKvClient};
pub use pd::{
  DestroyRangePair, GcBarrier, GcBound, GcCoordinator, GcDestroyTask, GcPd, GcState, PdClient,
  TsoAlloc, TsoBatcher, TsoSource, TxnSafePointAdvance,
};
pub use real::TiKvClient;
pub use region::{BucketMeta, LocalRegionCache, RegionMeta, RegionRecovery, recover_region_error};
pub use retry::{RetryBackoff, RetryCfg, RetryClass, RetryFailure, run_with_retry};
pub use transport::TiKvTransport;
pub use txn::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE, CommitKind, CommitOutcome,
  CommitPlan, DEFAULT_LOCK_TTL_MS, MutOp, MutationEntry, ONE_PC_MAX_MUTATION_CNT, ReadMode,
  TiKvTxn, TxnCfg, TxnMode, TxnState,
};
pub use usage::{RpcUsage, is_internal};
