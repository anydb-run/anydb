//! Backend abstraction shared by every KV client implementation.

mod req;
mod scan_byte;

use core::{future::Future, pin::Pin};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
pub use req::*;
use scan_byte::ScanStream;

use crate::{
  cdc::{CdcSource, GrpcCdcSource},
  copr::CoprBatch,
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, KeyspaceSource},
  pd::{GcPd, PdClient},
  real::TiKvClient,
  region::RegionMeta,
  txn::TxnHeartbeatHub,
};

/// Encoded key/value pair list.
pub type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Largest number of rows issued by one region scan request.
///
/// The caller's `ScanReq::limit` is the logical result size; one region RPC
/// must stay bounded independently so an unbounded directory request never
/// asks a single region for billions of slots.
pub(crate) const SCAN_REQ_ROW_MAX: u32 = 256;

/// One logical half-open scan range.
pub type ScanRange = (Vec<u8>, Vec<u8>);

/// Keys returned by a key-only scan.
///
/// Keeping a distinct type from [`PairLi`] makes a projected key impossible to
/// confuse with a stored empty value.
pub type KeyLi = Vec<Vec<u8>>;

/// One key-only scan page bounded by row count and key bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyPage {
  /// Logical keys in scan order.
  pub key_li: KeyLi,
  /// Whether the range may hold another row past this page.
  pub has_more: bool,
}

/// Optional value list aligned with a key list.
pub type ValueLi = Vec<Option<Vec<u8>>>;

/// Trims one scan page so its key and value bytes stay within `byte_max`.
///
/// Zero `byte_max` disables the cap. The first pair is always kept so a single
/// oversized row can still make progress.
#[must_use]
pub fn bound_scan_byte(mut pair_li: PairLi, byte_max: usize) -> PairLi {
  if byte_max == 0 {
    return pair_li;
  }
  let mut byte_cnt = 0_usize;
  let mut keep = 0_usize;
  for (key, value) in &pair_li {
    let row_byte = key.len().saturating_add(value.len());
    if keep > 0 && byte_cnt.saturating_add(row_byte) > byte_max {
      break;
    }
    byte_cnt = byte_cnt.saturating_add(row_byte);
    keep += 1;
  }
  pair_li.truncate(keep);
  pair_li
}

/// Trims one key-only scan page so its key bytes stay within `byte_max`.
///
/// Zero `byte_max` disables the cap. The first key is always kept so a single
/// oversized row can still make progress.
#[must_use]
fn bound_key_byte(mut key_li: KeyLi, byte_max: usize) -> KeyLi {
  if byte_max == 0 {
    return key_li;
  }
  let mut byte_cnt = 0_usize;
  let mut keep = 0_usize;
  for key in &key_li {
    if keep > 0 && byte_cnt.saturating_add(key.len()) > byte_max {
      break;
    }
    byte_cnt = byte_cnt.saturating_add(key.len());
    keep += 1;
  }
  key_li.truncate(keep);
  key_li
}

/// Appends the routes of one region piece, split at its bucket boundaries.
///
/// Large regions are split at their bucket boundaries so each coprocessor task
/// stays small and can be scheduled independently.
pub(crate) fn push_route_li(out: &mut Vec<Route>, meta: &RegionMeta, begin: Vec<u8>, end: Vec<u8>) {
  match meta.bucket.as_ref() {
    Some(bucket) if !bucket.key_li.is_empty() => {
      for (start, end) in bucket.sub_range_li(&begin, &end) {
        out.push(Route {
          start,
          end,
          region_id: meta.id,
          store_id: meta.store_id,
        });
      }
    }
    _ => out.push(Route {
      start: begin,
      end,
      region_id: meta.id,
      store_id: meta.store_id,
    }),
  }
}

/// Builds and boxes one client future on a transient helper frame.
///
/// A concrete client can return a generator hundreds of kilobytes deep. When
/// an async body constructs such a future inline, the debug layout reserves
/// that slot in the caller's poll frame and keeps it live across the await.
/// Routing the construction through this non-inlined helper moves the large
/// temporary onto a frame that is popped once the future is boxed, so the
/// transaction state machines only retain an eight-byte pointer.
#[inline(never)]
pub(crate) fn boxed_fut<F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  Box::pin(make())
}

/// Identity and routing facts shared by every backend.
pub trait KvIdentity {
  /// Configured API v2 keyspace.
  fn keyspace(&self) -> &KeyspaceCodec;
  /// Cluster identifier reported by PD.
  fn cluster_id(&self) -> u64;
}

/// Raw two-phase-commit RPCs driven only by the transaction kernel.
///
/// Keeping the Percolator surface out of [`KvClient`] means the coprocessor,
/// CDC and executor layers that never own a transaction cannot accidentally
/// reach it. A client is a cheap single-core handle: transactions clone it to
/// drive background heartbeats and phase-two requests, so every implementation
/// is `Clone` and owns no borrowed state.
pub trait KvTxnRpc: KvIdentity + Clone + 'static {
  /// Prewrites every buffered mutation.
  fn prewrite(&self, req: PrewriteReq) -> impl Future<Output = KvResult<PrewriteResp>>;

  /// Commits one batch of keys.
  fn commit(&self, req: CommitReq) -> impl Future<Output = KvResult<CommitResp>>;

  /// Rolls back one batch of keys.
  fn rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Acquires pessimistic locks.
  fn pessimistic_lock(
    &self,
    req: PessimisticReq,
  ) -> impl Future<Output = KvResult<PessimisticResp>>;

  /// Rolls back pessimistic locks addressed by logical keys.
  fn pessimistic_rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Rolls back pessimistic locks addressed by already-packed physical keys.
  ///
  /// Lock resolution reads physical keys from TiKV lock info, so it must never
  /// pass them through the logical-key packing entry a second time.
  fn pessimistic_rollback_physical(
    &self,
    req: RollbackReq,
  ) -> impl Future<Output = KvResult<()>> {
    self.pessimistic_rollback(req)
  }

  /// Acquires pessimistic locks using the caller's current physical time
  /// estimate in milliseconds to judge whether a blocking lock expired.
  fn pessimistic_lock_at(
    &self,
    req: PessimisticReq,
    _now_phys: u64,
  ) -> impl Future<Output = KvResult<PessimisticResp>> {
    self.pessimistic_lock(req)
  }

  /// Probes the secondary locks of an async-commit transaction.
  fn check_secondary_lock(
    &self,
    req: CheckSecondaryReq,
  ) -> impl Future<Output = KvResult<CheckSecondaryResp>>;

  /// Reads the status of one transaction through its primary key.
  fn check_txn_status(
    &self,
    req: CheckTxnStatusReq,
  ) -> impl Future<Output = KvResult<CheckTxnStatusResp>>;

  /// Resolves the locks of one transaction.
  fn resolve_lock(&self, req: ResolveLockReq) -> impl Future<Output = KvResult<()>>;

  /// Renews a transaction lease.
  fn heartbeat(&self, req: HeartbeatReq) -> impl Future<Output = KvResult<u64>>;

  /// Persists one pipelined DML chunk.
  fn flush(&self, req: FlushReq) -> impl Future<Output = KvResult<()>>;

  /// Reads values already flushed by the transaction.
  fn buffer_get(&self, req: BufferGetReq) -> impl Future<Output = KvResult<ValueLi>>;
}

/// Every non-transactional operation the coprocessor and CDC layers need.
pub trait KvClient: KvIdentity + KvTxnRpc {
  /// Allocates one timestamp.
  fn tso(&self) -> impl Future<Output = KvResult<u64>>;

  /// Reads one batch of keys.
  fn get(&self, req: GetReq) -> impl Future<Output = KvResult<ValueLi>>;

  /// Scans one range.
  fn scan(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Scans several ranges at the same snapshot, preserving input order.
  ///
  /// The default implementation issues one scan per range so backends that
  /// cannot batch range probes keep their existing request and error
  /// semantics.
  fn scan_multi(&self, req_li: Vec<ScanReq>) -> impl Future<Output = KvResult<Vec<PairLi>>> {
    async move {
      let mut out_li = Vec::with_capacity(req_li.len());
      for req in req_li {
        out_li.push(self.scan(req).await?);
      }
      Ok(out_li)
    }
  }

  /// Scans one range in descending key order.
  fn scan_reverse(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Scans one range returning only keys.
  ///
  /// A key-only result is typed separately from [`PairLi`], so a projected key
  /// cannot be mistaken for a stored empty value.
  fn scan_key(&self, req: ScanReq) -> impl Future<Output = KvResult<KeyLi>> {
    async move {
      Ok(
        self
          .scan(req)
          .await?
          .into_iter()
          .map(|(key, _)| key)
          .collect(),
      )
    }
  }

  /// Scans one range in descending key order returning only keys.
  fn scan_key_reverse(&self, req: ScanReq) -> impl Future<Output = KvResult<KeyLi>> {
    async move {
      Ok(
        self
          .scan_reverse(req)
          .await?
          .into_iter()
          .map(|(key, _)| key)
          .collect(),
      )
    }
  }

  /// Scans keys within both the row count and key byte bounds.
  ///
  /// Zero `byte_max` disables the byte cap. `KeyPage::has_more` is true when
  /// the byte cap or `req.limit` stopped the scan before the range ended.
  fn scan_key_byte(
    &self,
    req: ScanReq,
    byte_max: usize,
  ) -> impl Future<Output = KvResult<KeyPage>> {
    async move {
      let limit = usize::try_from(req.limit).unwrap_or(usize::MAX);
      let fetched = self.scan_key(req).await?;
      let fetched_cnt = fetched.len();
      let key_li = bound_key_byte(fetched, byte_max);
      let byte_stopped = key_li.len() < fetched_cnt;
      let row_stopped = limit > 0 && fetched_cnt >= limit;
      Ok(KeyPage {
        key_li,
        has_more: byte_stopped || row_stopped,
      })
    }
  }

  /// Scans one range carrying at most `byte_max` key and value bytes.
  ///
  /// Zero `byte_max` disables the byte cap.
  fn scan_byte(&self, req: ScanReq, byte_max: usize) -> impl Future<Output = KvResult<PairLi>> {
    async move {
      let pair_li = self.scan(req).await?;
      Ok(bound_scan_byte(pair_li, byte_max))
    }
  }

  /// Opens a stateful byte-bounded ascending scan stream at one snapshot.
  ///
  /// Every page consumes cached rows before requesting more, and the stream
  /// keeps the tail and true continuation cursor of the last fetched chunk.
  /// Zero `byte_max` disables the byte cap.
  fn scan_byte_stream(&self, req: ScanReq, byte_max: usize) -> ScanStream {
    ScanStream::new(req, byte_max)
  }

  /// Returns the next page of one byte-bounded ascending scan stream.
  fn scan_byte_stream_next(
    &self,
    stream: &mut ScanStream,
  ) -> impl Future<Output = KvResult<PairLi>> {
    async move { stream.next_page(self).await }
  }

  /// Scans one page of unresolved locks within one region of this keyspace.
  fn scan_lock(&self, req: ScanLockReq) -> impl Future<Output = KvResult<ScanLockResp>> {
    let _ = req;
    async { Err(KvError::RegionError("scan_lock is not supported")) }
  }

  /// Queries the minimal resolved safe timestamp of one store over `[start, end)`.
  fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Runs one coprocessor request.
  fn coprocessor(&self, req: CoprReq) -> impl Future<Output = KvResult<CoprBatch>>;

  /// Destroys one guarded physical range.
  fn destroy_range(&self, req: DestroyReq) -> impl Future<Output = KvResult<()>>;

  /// Splits one physical range across the region cache.
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route>;

  /// Adaptive concurrency window of one store.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow>;

  /// Routes the contiguous covered prefix of `[start, end)`.
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route>;

  /// Routes the contiguous covered suffix of `[lower, upper)` in descending
  /// region order.
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route>;

  /// Warms routing metadata for the covered prefix of `[start, end)`.
  fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<()>>;

  /// Warms routing metadata for the covered suffix of `[lower, upper)`.
  fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<()>>;

  /// Number of distinct regions covering the routing probe, or `None` when
  /// routing is unknown and the caller must warm it through PD first.
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize>;

  /// Warms routing metadata for the probe and reports the region count.
  fn warm_region_cnt(&self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<usize>>;

  /// Per-core heartbeat hub of this backend, when it renews leases.
  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>>
  where
    Self: Sized + Clone + 'static,
  {
    None
  }

  /// Whether this client has a usable client-side coprocessor cache.
  fn copr_cache_enabled(&self) -> bool {
    false
  }
}

/// Zero-overhead static description of one cluster backend.
///
/// The associated types name the concrete client, keyspace source, GC control
/// plane and CDC source of one deployment. Every consumer binds them as static
/// generics, so the engine keeps monomorphised calls and never allocates a
/// `dyn` vtable.
pub trait ClusterBackend: Clone + 'static {
  /// Transaction and coprocessor client.
  type Kv: KvClient;
  /// PD keyspace resolution source.
  type Keyspace: KeyspaceSource;
  /// PD GC control plane.
  type Gc: GcPd;
  /// Change-data-capture source.
  type Cdc: CdcSource;
}

/// Production cluster backend: TiKV 9, PD 9 and the gRPC CDC stream.
#[derive(Clone, Copy, Debug, Default)]
pub struct TikvCluster;

impl ClusterBackend for TikvCluster {
  type Kv = TiKvClient;
  type Keyspace = PdClient;
  type Gc = PdClient;
  type Cdc = GrpcCdcSource;
}
