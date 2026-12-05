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
mod copr;
mod error;
mod http;
mod keyspace;
mod lock;
mod mock;
mod pd;
mod real;
mod region;
mod sched;
mod transport;
mod txn;
mod usage;

pub use backend::{
  BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
  CommitReq, CommitResp, CoprReq, CoprTask, DestroyReq, FlushReq, ForceLockResult, GetReq,
  HeartbeatReq, KvBackend, KvClient, KvIdentity, PessimisticReq, PessimisticResp, PrewriteReq,
  PrewriteResp, ResolveLockReq, RollbackReq, Route, ScanReq,
};
pub use cdc::{
  CdcBatch, CdcClient, CdcEvent, CdcOp, CdcPollReq, CdcPollResp, CdcSource, GrpcCdcSource,
  OLD_VALUE_CACHE_CAP, OldValueCache, ResolvedWatermark, TICDC_VERSION, change_data_request,
};
pub use copr::{
  AnalyzeRun, CoprBatch, CoprClient, CoprOpt, CoprRow, CoprRun, CoprValue, DEFAULT_DAG_FLAG,
  DagPlan, ExecNode, FLAG_DIVIDED_BY_ZERO_AS_WARNING, FLAG_IN_SELECT_STMT,
  FLAG_TRUNCATE_AS_WARNING, MAX_PAGING_SIZE, PagingRamp, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, aggregate,
  column_ref, compare, compile_expr_ir, decode_select, field_type, field_type_of_column,
  float_literal, int_literal, order_by, pushdown_policy, text_literal, uint_literal,
  vector_distance, vector_literal, wider_sql_type,
};
pub use error::{KvError, KvResult, LockedKey};
pub use keyspace::{
  ContextCfg, KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID, resolve_keyspace,
  resolve_keyspace_layout, table_key, unsafe_destroy_range,
};
pub use lock::{
  LockResolver, MAX_LOCK_BACKOFF, RESOLVE_LOCK_LITE_MAX_TXN_SIZE, RESOLVED_LOCK_CACHE_CAP,
  ResolveOutcome, ResolvedLockCache,
};
pub use mock::{
  MockChange, MockCluster, MockCommit, MockCoprCall, MockLock, MockRegion, MockTiKvClient,
};
pub use pd::{
  DestroyRangePair, GcBarrier, GcBound, GcCoordinator, GcPd, GcState, PdClient, TsoAlloc,
  TsoBatcher, TsoSource, TxnSafePointAdvance,
};
pub use real::{
  AttemptUsage, RegionAttemptError, TiKvClient, carry_copr_route, combined_min_commit_ts,
  region_attempt_error, run_region_retry, verify_primary_with,
};
pub use region::{
  BucketMeta, DEFAULT_REGION_CAPACITY, LocalRegionCache, PREFETCH_REGION_CNT, RegionMeta,
  RegionRecovery, SingleFlight, recover_region_error,
};
pub use sched::copr_class;
pub use transport::{KeyspaceHandle, TiKvTransport};
pub use txn::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, ASYNC_COMMIT_OFFSET_MS, CommitKind, CommitOutcome, CommitPlan,
  DEFAULT_LOCK_TTL_MS, FlushedKeySet, KvTxnHandle, MAX_WAIT_PER_ATTEMPT_MS, MockTxn, MutOp,
  MutationEntry, ONE_PC_MAX_MUTATION_CNT, ReadMode, TiKvTxn, TxnCfg, TxnMode, TxnState, TxnView,
};
pub use usage::{RpcUsage, is_internal};
