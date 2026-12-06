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
  OLD_VALUE_CACHE_CAP, OldValueCache, ResolvedWatermark, TICDC_VERSION,
};
pub use cfg::{KvCompressionCfg, KvCompressionMode, connect_transport};
pub use copr::{
  AnalyzeRun, CoprBatch, CoprClient, CoprOpt, CoprRow, CoprRun, CoprStream, CoprValue, DagPlan,
  ExecNode, PagingRamp, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, aggregate, column_ref, compare,
  compile_expr_ir, decode_select, field_type, field_type_of_column, float_literal, int_literal,
  order_by, uint_literal, vector_distance, vector_literal, wider_sql_type,
};
pub use error::{KvError, KvResult, LockedKey};
pub use keyspace::{
  ContextCfg, KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID, resolve_keyspace,
  resolve_keyspace_layout, table_key, unsafe_destroy_range,
};
pub use lock::{LockResolver, RESOLVED_LOCK_CACHE_CAP, ResolveOutcome, ResolvedLockCache};
pub use mock::{MockCluster, MockCoprCall, MockRegion, MockTiKvClient};
pub use pd::{
  DestroyRangePair, GcBarrier, GcBound, GcCoordinator, GcPd, GcState, PdClient, TsoAlloc,
  TsoBatcher, TsoSource, TxnSafePointAdvance,
};
pub use real::TiKvClient;
pub use region::{BucketMeta, LocalRegionCache, RegionMeta, RegionRecovery, recover_region_error};
pub use transport::TiKvTransport;
pub use txn::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, CommitKind, CommitOutcome, CommitPlan, DEFAULT_LOCK_TTL_MS, MutOp,
  MutationEntry, ONE_PC_MAX_MUTATION_CNT, ReadMode, TiKvTxn, TxnCfg, TxnMode, TxnState,
};
pub use usage::{RpcUsage, is_internal};
