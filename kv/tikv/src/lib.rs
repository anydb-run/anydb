//! TiKV 9 client for anydb.
//!
//! The crate is the single layer that injects and strips the API v2
//! `x{keyspace}` prefix. It runs entirely on one `hio` core: region routing,
//! TSO batching, Percolator transactions, unary coprocessor scheduling and CDC
//! all stay `!Send` and allocation-light.

mod backend;
mod cdc;
mod cfg;
mod copr;
mod error;
mod http;
mod join;
mod keyspace;
mod lock;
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
  ClusterBackend, CoprReq, CoprTask, DestroyReq, GetReq, KeyLi, KeyPage, KvClient, KvIdentity,
  Route, ScanLockPage, ScanLockReq, ScanLockResp, ScanRange, ScanReq, TikvCluster, bound_scan_byte,
  filter_lock_max_version, locked_key_byte, locked_key_entry_cnt,
};
pub use cdc::{
  CdcBatch, CdcClient, CdcEvent, CdcOp, CdcPollReq, CdcPollResp, CdcSource, GrpcCdcSource,
  OldValueCache, ResolvedWatermark,
};
pub use cfg::{connect_transport, connect_transport_with_cfg};
pub use copr::{
  AnalyzeRun, CoprBatch, CoprCache, CoprCacheCfg, CoprCachePageRange, CoprCacheProbe,
  CoprCacheStat, CoprCacheValue, CoprClient, CoprOpt, CoprRowRef, CoprRun, CoprStream, CoprValue,
  DEFAULT_COPR_CACHE_CAPACITY_BYTE, DEFAULT_COPR_CACHE_MAX_RANGE_CNT,
  DEFAULT_COPR_CACHE_MAX_RESULT_BYTE, DEFAULT_COPR_CACHE_MIN_PROCESS_MS, DagPlan, ExecNode,
  PagingRamp, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, copr_cache_key, decode_select, field_tp, field_type,
  field_type_of_column, numeric_field_type, storage_field_type, wider_sql_type,
};
pub use error::{IncompatibleInfo, KvError, KvResult, LockedKey};
pub use keyspace::{
  ContextCfg, DEFAULT_RESOURCE_GROUP, KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID,
  resolve_keyspace, resolve_keyspace_layout, unsafe_destroy_range,
};
pub use lock::{
  LockResolver, RESOLVED_LOCK_CACHE_CAP, ResolveOutcome, ResolvedLockCache, TXN_STATUS_CACHE_CAP,
  TxnStatusCache,
};
pub use pd::{
  ConfirmedEnd, DEFAULT_LOCK_BATCH_BYTE_LIMIT, DEFAULT_LOCK_REGION_CONCURRENCY,
  DEFAULT_LOCK_RESOLVE_CONCURRENCY, DEFAULT_SCAN_LOCK_LIMIT, DestroyRangePair, GcAdvanceReq,
  GcBarrier, GcBound, GcCoordinator, GcDestroyTask, GcDestroyVerifiedReq, GcLeaseGuard,
  GcLeaseStamp, GcLockCfg, GcLockMetric, GcLockProgress, GcLockProof, GcLockStore, GcPd,
  GcResolveReq, GcSafePointAdvance, GcState, GcTxnResolveReport, NoGcLockStore, NoLeaseGuard,
  PdClient, TsoAlloc, TsoBatcher, TsoCfg, TsoSource, TxnSafePointAdvance,
};
pub use real::TiKvClient;
pub use region::{
  BucketMeta, DEFAULT_REGION_CAPACITY, LocalRegionCache, RegionMeta, RegionRecovery,
  recover_region_error,
};
#[doc(hidden)]
pub use region::{
  L2Entry, L2RouteCache, MESH_L1_REGION_CAPACITY, MESH_L2_SHARD_CAPACITY, RegionMeshService,
  RegionRouteMesh, RouteQuerySource, build_region_mesh_test,
};
pub use retry::{RetryCfg, RetryClass, RetryFailure, retry_delay, run_with_retry};
pub use transport::TiKvTransport;
pub use txn::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE, ASYNC_COMMIT_OFFSET_MS,
  ApproxNow, CommitCheckErr, CommitKind, CommitOutcome, CommitPlan, DEFAULT_LOCK_TTL_MS,
  FLUSH_CONCURRENCY, LockEntry, MutOp, MutationEntry, ONE_PC_MAX_MUTATION_BYTE,
  ONE_PC_MAX_MUTATION_CNT, ReadMode, TiKvTxn, TxnCfg, TxnHeartbeatHub, TxnMode, TxnPhase, TxnState,
};
pub use usage::{RpcUsage, is_internal};
