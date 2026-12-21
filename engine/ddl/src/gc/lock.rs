//! Epoch-fenced `SYS_GC_LEASE` lock-resolution guard and durable progress store.

use std::time::Instant;

use anydb_base::{TimeoutBudget, WireReader, WireWriter, tso_physical_ms};
use anydb_catalog::{
  GcLease, SYS_GC_LEASE, commit_mutation_li_at, gc_lease_key, table_prefix_with,
};
use anydb_kv::{
  ConfirmedEnd, GcAdvanceReq, GcBound, GcCoordinator, GcLeaseGuard, GcLeaseStamp, GcLockCfg,
  GcLockMetric, GcLockProgress, GcLockProof, GcLockStore, GcPd, GcResolveReq, GcTxnResolveReport,
  GetReq, KvClient, KvError, KvResult, MutationEntry, ReadMode,
};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{GcDrain, GcQueue, GcRange, GcRun, GcTarget};
use crate::{INTERNAL_DDL_SOURCE, error::Result};

/// Sub-row tag storing one keyspace's contiguous lock-resolution progress in `SYS_GC_LEASE`.
pub const GC_LOCK_PROGRESS_ROW_TAG: u8 = b'p';
/// Sub-row tag storing one keyspace's verified lock-resolution proof in `SYS_GC_LEASE`.
pub const GC_LOCK_PROOF_ROW_TAG: u8 = b'c';

const STATE_CODEC_VERSION: u8 = 1;

/// Returns the catalog key holding lock-resolution progress for `keyspace_id`.
pub fn gc_lock_progress_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LOCK_PROGRESS_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

/// Returns the catalog key holding lock-resolution completion proof for `keyspace_id`.
pub fn gc_lock_proof_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LOCK_PROOF_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

/// Verifies `SYS_GC_LEASE` ownership and liveness through Percolator storage.
pub struct CatalogGcLeaseGuard<'a, B: KvClient> {
  backend: &'a B,
}

impl<'a, B: KvClient> CatalogGcLeaseGuard<'a, B> {
  /// Strict guard requiring an active `SYS_GC_LEASE` row matching `(owner_id, lease_epoch)`.
  pub fn new(backend: &'a B) -> Self {
    Self { backend }
  }
}

impl<B: KvClient> GcLeaseGuard for CatalogGcLeaseGuard<'_, B> {
  async fn verify_lease(&self, stamp: GcLeaseStamp, budget: TimeoutBudget) -> KvResult<bool> {
    let now_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(now_ts);
    let lease_key = gc_lease_key(stamp.keyspace_id);
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![lease_key],
        ts: now_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    match raw {
      Some(bytes) => {
        let lease =
          GcLease::decode(&bytes).map_err(|_| KvError::RegionError("corrupt SYS_GC_LEASE row"))?;
        Ok(
          lease.is_live(now_ms)
            && lease.lease_epoch == stamp.lease_epoch
            && lease.owner_id.get() == stamp.owner_id,
        )
      }
      None => Ok(false),
    }
  }
}

/// Durable epoch-fenced store persisting lock progress and proofs in `SYS_GC_LEASE`.
pub struct CatalogGcLockStore<'a, B: KvClient> {
  backend: &'a B,
  budget: TimeoutBudget,
}

impl<'a, B: KvClient> CatalogGcLockStore<'a, B> {
  /// Strict durable store requiring a live matching `SYS_GC_LEASE` on every write.
  pub fn new(backend: &'a B, budget: TimeoutBudget) -> Self {
    Self { backend, budget }
  }

  async fn read_latest(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    let ts = self.backend.tso().await?;
    Ok(
      self
        .backend
        .get(GetReq {
          key_li: vec![key.to_vec()],
          ts,
          mode: ReadMode::Leader,
          budget: self.budget,
          now: Instant::now(),
          request_source: Some(INTERNAL_DDL_SOURCE),
        })
        .await?
        .into_iter()
        .next()
        .flatten(),
    )
  }

  async fn save_fenced(
    &self,
    key: &[u8],
    keyspace_id: u32,
    lease_epoch: u64,
    owner_id: [u8; 16],
    encoded: Vec<u8>,
  ) -> KvResult<()> {
    let lease_key = gc_lease_key(keyspace_id);
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let mut val_li = self
      .backend
      .get(GetReq {
        key_li: vec![lease_key.clone(), key.to_vec()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget: self.budget,
        now: Instant::now(),
        request_source: Some(INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter();
    let lease_raw = val_li.next().flatten();
    let prev_raw = val_li.next().flatten();

    match lease_raw {
      Some(raw) => {
        let lease =
          GcLease::decode(&raw).map_err(|_| KvError::RegionError("corrupt SYS_GC_LEASE row"))?;
        if !lease.is_live(now_ms)
          || lease.lease_epoch != lease_epoch
          || lease.owner_id.get() != owner_id
        {
          return Err(KvError::RegionError("stale or expired SYS_GC_LEASE"));
        }
      }
      None => return Err(KvError::RegionError("missing SYS_GC_LEASE row")),
    };

    let assertion = match prev_raw {
      Some(raw) => {
        let prev = decode_progress(&raw)?;
        if prev.lease_epoch > lease_epoch {
          return Err(KvError::RegionError("stale gc lock state epoch"));
        }
        Assertion::Exist
      }
      None => Assertion::NotExist,
    };

    let mutation_li = vec![
      MutationEntry::put(key, &encoded).with_assertion(assertion),
      MutationEntry::lock(&lease_key),
    ];
    commit_mutation_li_at(
      self.backend,
      start_ts,
      mutation_li,
      key,
      self.budget,
      "internal_ddl",
    )
    .await?;
    Ok(())
  }
}

impl<B: KvClient> GcLockStore for CatalogGcLockStore<'_, B> {
  async fn load_progress(&self, keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    let raw = self.read_latest(&gc_lock_progress_key(keyspace_id)).await?;
    raw.map(|bytes| decode_progress(&bytes)).transpose()
  }

  async fn save_progress(&self, progress: &GcLockProgress) -> KvResult<()> {
    let key = gc_lock_progress_key(progress.keyspace_id);
    let encoded = encode_progress(progress)?;
    self
      .save_fenced(
        &key,
        progress.keyspace_id,
        progress.lease_epoch,
        progress.owner_id,
        encoded,
      )
      .await
  }

  async fn save_proof(&self, proof: &GcLockProof) -> KvResult<()> {
    if !proof.is_complete() {
      return Err(KvError::RegionError("incomplete gc lock proof rejected"));
    }
    let key = gc_lock_proof_key(proof.keyspace_id);
    let encoded = encode_proof(proof)?;
    self
      .save_fenced(
        &key,
        proof.keyspace_id,
        proof.lease_epoch,
        proof.owner_id,
        encoded,
      )
      .await
  }

  async fn load_proof(&self, keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    let raw = self.read_latest(&gc_lock_proof_key(keyspace_id)).await?;
    raw.map(|bytes| decode_proof(&bytes)).transpose()
  }
}

impl GcQueue {
  /// Verifies that `stamp` is the live `SYS_GC_LEASE` of `keyspace_id` on
  /// `backend` before any safe point or range is mutated.
  pub(super) async fn verify_stamp<B: KvClient>(
    backend: &B,
    keyspace_id: u32,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if stamp.keyspace_id != keyspace_id {
      return Err(KvError::InvalidKeyspace("gc lease keyspace mismatch").into());
    }
    if stamp.lease_epoch == 0 {
      return Err(KvError::RegionError("gc lease epoch must be positive").into());
    }
    if !CatalogGcLeaseGuard::new(backend)
      .verify_lease(stamp, budget)
      .await?
    {
      return Err(KvError::RegionError("gc lease lost or epoch superseded").into());
    }
    Ok(())
  }

  /// Advances PD `txn_safe_point` and resolves all locks `< actual_txn_safe_point`
  /// fenced by `run.policy.stamp`, persisting progress and proof in `SYS_GC_LEASE`.
  ///
  /// Never advances physical `gc_safe_point`.
  pub async fn advance_and_resolve_with_lease<P: GcPd, B: KvClient>(
    &mut self,
    target: &GcTarget<'_, B>,
    pd: &P,
    cfg: GcLockCfg,
    run: GcRun<'_>,
  ) -> Result<GcTxnResolveReport> {
    let stamp = run.policy.stamp;
    Self::verify_stamp(
      target.backend,
      target.coordinator.keyspace().id().get(),
      stamp,
      run.budget,
    )
    .await?;
    let guard = CatalogGcLeaseGuard::new(target.backend);
    let store = CatalogGcLockStore::new(target.backend, run.budget);
    let report = target
      .coordinator
      .advance_and_resolve_locks(
        pd,
        target.backend,
        run.policy.candidate,
        run.policy.ttl,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg,
          budget: run.budget,
          abort: Some(run.abort),
        },
      )
      .await?;
    self.last_txn_safe_point = self
      .last_txn_safe_point
      .max(report.advance.new_txn_safe_point);
    self.last_lock_proof = report.proof.clone();
    Ok(report)
  }

  /// Resolves locks `< actual_txn_safe_point` across the full keyspace fenced
  /// by `run.stamp`, persisting progress and completion proof under `SYS_GC_LEASE`.
  pub async fn resolve_locks_with_lease<B: KvClient>(
    &mut self,
    target: &GcTarget<'_, B>,
    actual_txn_safe_point: u64,
    cfg: GcLockCfg,
    run: GcDrain<'_>,
  ) -> Result<Option<GcLockProof>> {
    self
      .resolve_locks_in_range_with_lease(
        target,
        (actual_txn_safe_point, (Vec::new(), Vec::new())),
        cfg,
        run,
      )
      .await
  }

  /// Resolves locks `< actual_txn_safe_point` over `scope` fenced by `run.stamp`,
  /// persisting progress and completion proof under `SYS_GC_LEASE`.
  pub async fn resolve_locks_in_range_with_lease<B: KvClient>(
    &mut self,
    target: &GcTarget<'_, B>,
    bound: (u64, GcRange),
    cfg: GcLockCfg,
    run: GcDrain<'_>,
  ) -> Result<Option<GcLockProof>> {
    let (actual_txn_safe_point, (range_start, range_end)) = bound;
    let stamp = run.stamp;
    Self::verify_stamp(
      target.backend,
      target.coordinator.keyspace().id().get(),
      stamp,
      run.budget,
    )
    .await?;
    let guard = CatalogGcLeaseGuard::new(target.backend);
    let store = CatalogGcLockStore::new(target.backend, run.budget);
    let proof = target
      .coordinator
      .resolve_locks_with(
        target.backend,
        GcResolveReq {
          actual_txn_safe_point,
          stamp,
          guard: &guard,
          store: &store,
          range_start,
          range_end,
          cfg,
          budget: run.budget,
          abort: Some(run.abort),
        },
      )
      .await?;
    self.last_txn_safe_point = self.last_txn_safe_point.max(actual_txn_safe_point);
    self.last_lock_proof = proof.clone();
    Ok(proof)
  }

  /// Advances PD physical `gc_safe_point` up to `proof.txn_safe_point` fenced
  /// by `run.stamp`.
  pub async fn advance_gc_with_lease<P: GcPd, B: KvClient>(
    &mut self,
    target_gc: &GcTarget<'_, B>,
    pd: &P,
    proof: &GcLockProof,
    run: GcDrain<'_>,
  ) -> Result<GcBound> {
    let stamp = run.stamp;
    Self::verify_stamp(
      target_gc.backend,
      target_gc.coordinator.keyspace().id().get(),
      stamp,
      run.budget,
    )
    .await?;
    let guard = CatalogGcLeaseGuard::new(target_gc.backend);
    let store = CatalogGcLockStore::new(target_gc.backend, run.budget);
    let bound = target_gc
      .coordinator
      .advance_gc_safe_point(
        pd,
        GcAdvanceReq {
          target: proof.txn_safe_point,
          stamp,
          guard: &guard,
          store: &store,
          proof,
          budget: run.budget,
          abort: Some(run.abort),
        },
      )
      .await?;
    self.last_safe_point = self.last_safe_point.max(bound.gc_safe_point);
    Ok(bound)
  }

  /// Reads the durable lock-resolution progress checkpoint from `SYS_GC_LEASE`.
  pub async fn load_lock_progress<B: KvClient>(
    backend: &B,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLockProgress>> {
    Ok(
      CatalogGcLockStore::new(backend, budget)
        .load_progress(keyspace_id)
        .await?,
    )
  }

  /// Reads the durable lock-resolution completion proof from `SYS_GC_LEASE`.
  pub async fn load_lock_proof<B: KvClient>(
    backend: &B,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLockProof>> {
    Ok(
      CatalogGcLockStore::new(backend, budget)
        .load_proof(keyspace_id)
        .await?,
    )
  }

  pub(super) async fn resolve_and_advance_gc<P: GcPd, B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    actual_txn_safe_point: u64,
    run: GcDrain<'_>,
  ) -> Result<GcBound> {
    let ks = coordinator.keyspace().id().get();
    let stamp = run.stamp;
    Self::verify_stamp(backend, ks, stamp, run.budget).await?;
    if actual_txn_safe_point == 0 {
      self.last_lock_proof = None;
      return Ok(GcBound::from_state(&pd.get_gc_state(ks).await?));
    }
    let guard = CatalogGcLeaseGuard::new(backend);
    let store = CatalogGcLockStore::new(backend, run.budget);
    // Retain an in-flight full-keyspace round's target `txn_safe_point` across
    // ticks so a timeout resumes from the durable checkpoint instead of
    // discarding all scanned regions when PD advances `txn_safe_point`.
    let mut resolve_target = actual_txn_safe_point;
    if let Some(stored) = store.load_progress(ks).await?
      && stored.range_start.is_empty()
      && stored.range_end.is_empty()
      && stored.confirmed_end != ConfirmedEnd::Complete
      && stored.txn_safe_point > 0
      && stored.txn_safe_point <= actual_txn_safe_point
      && stored.lease_epoch <= stamp.lease_epoch
    {
      resolve_target = stored.txn_safe_point;
    }
    let proof = coordinator
      .resolve_locks_with(
        backend,
        GcResolveReq {
          actual_txn_safe_point: resolve_target,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget: run.budget,
          abort: Some(run.abort),
        },
      )
      .await?;
    self.last_lock_proof = proof.clone();
    let Some(proof) = proof else {
      return Ok(GcBound::from_state(&pd.get_gc_state(ks).await?));
    };
    let bound = coordinator
      .advance_gc_safe_point(
        pd,
        GcAdvanceReq {
          target: proof.txn_safe_point,
          stamp,
          guard: &guard,
          store: &store,
          proof: &proof,
          budget: run.budget,
          abort: Some(run.abort),
        },
      )
      .await?;
    self.last_safe_point = self.last_safe_point.max(bound.gc_safe_point);
    Ok(bound)
  }
}

fn encode_progress(progress: &GcLockProgress) -> KvResult<Vec<u8>> {
  let mut wire = WireWriter::with_capacity(
    1 + 4 + 8 + 16 + 8 + 8 + 8 + progress.range_start.len() + progress.range_end.len() + 48,
  );
  wire.u8(STATE_CODEC_VERSION);
  wire.u32(progress.keyspace_id);
  wire.u64(progress.lease_epoch);
  wire.buf.extend_from_slice(&progress.owner_id);
  wire.u64(progress.txn_safe_point);
  wire.u64(progress.max_version);
  write_bytes(&mut wire, &progress.range_start)?;
  write_bytes(&mut wire, &progress.range_end)?;
  match &progress.confirmed_end {
    ConfirmedEnd::Empty => wire.u8(0),
    ConfirmedEnd::Key(key) => {
      wire.u8(1);
      write_bytes(&mut wire, key)?;
    }
    ConfirmedEnd::Complete => wire.u8(2),
  }
  write_usize(&mut wire, progress.metric.scanned_region_cnt)?;
  write_usize(&mut wire, progress.metric.rpc_round_cnt)?;
  write_usize(&mut wire, progress.metric.resolved_lock_cnt)?;
  write_usize(&mut wire, progress.metric.peak_batch_byte)?;
  write_usize(&mut wire, progress.metric.peak_batch_lock_cnt)?;
  Ok(wire.buf)
}

fn write_bytes(wire: &mut WireWriter, raw: &[u8]) -> KvResult<()> {
  wire
    .raw(raw)
    .map_err(|_| KvError::RegionError("gc lock range bound exceeds u32"))
}

fn write_usize(wire: &mut WireWriter, value: usize) -> KvResult<()> {
  let raw = u64::try_from(value).map_err(|_| KvError::RegionError("gc lock metric exceeds u64"))?;
  wire.u64(raw);
  Ok(())
}

fn encode_proof(proof: &GcLockProof) -> KvResult<Vec<u8>> {
  encode_progress(&GcLockProgress {
    keyspace_id: proof.keyspace_id,
    lease_epoch: proof.lease_epoch,
    owner_id: proof.owner_id,
    txn_safe_point: proof.txn_safe_point,
    max_version: proof.max_version,
    range_start: proof.range_start.clone(),
    range_end: proof.range_end.clone(),
    confirmed_end: proof.confirmed_end.clone(),
    metric: proof.metric,
  })
}

fn corrupt_state() -> KvError {
  KvError::RegionError("corrupt gc lock state")
}

fn read_usize(reader: &mut WireReader<'_>) -> KvResult<usize> {
  let value = reader.u64().map_err(|_| corrupt_state())?;
  if value == u64::MAX {
    return Err(corrupt_state());
  }
  usize::try_from(value).map_err(|_| corrupt_state())
}

fn decode_progress(raw: &[u8]) -> KvResult<GcLockProgress> {
  let mut reader = WireReader::new(raw);
  if reader.u8().map_err(|_| corrupt_state())? != STATE_CODEC_VERSION {
    return Err(KvError::RegionError("unsupported gc lock state version"));
  }
  let keyspace_id = reader.u32().map_err(|_| corrupt_state())?;
  let lease_epoch = reader.u64().map_err(|_| corrupt_state())?;
  let owner_slice = reader.take(16).map_err(|_| corrupt_state())?;
  let mut owner_id = [0_u8; 16];
  owner_id.copy_from_slice(owner_slice);
  let txn_safe_point = reader.u64().map_err(|_| corrupt_state())?;
  let max_version = reader.u64().map_err(|_| corrupt_state())?;
  let range_start = reader.raw().map_err(|_| corrupt_state())?.to_vec();
  let range_end = reader.raw().map_err(|_| corrupt_state())?.to_vec();
  let confirmed_end = match reader.u8().map_err(|_| corrupt_state())? {
    0 => ConfirmedEnd::Empty,
    1 => ConfirmedEnd::Key(reader.raw().map_err(|_| corrupt_state())?.to_vec()),
    2 => ConfirmedEnd::Complete,
    _ => return Err(KvError::RegionError("corrupt gc lock confirmed_end")),
  };
  let metric = GcLockMetric {
    scanned_region_cnt: read_usize(&mut reader)?,
    rpc_round_cnt: read_usize(&mut reader)?,
    resolved_lock_cnt: read_usize(&mut reader)?,
    peak_batch_byte: read_usize(&mut reader)?,
    peak_batch_lock_cnt: read_usize(&mut reader)?,
  };
  if !reader.is_empty() {
    return Err(KvError::RegionError("trailing bytes in gc lock state"));
  }
  Ok(GcLockProgress {
    keyspace_id,
    lease_epoch,
    owner_id,
    txn_safe_point,
    max_version,
    range_start,
    range_end,
    confirmed_end,
    metric,
  })
}

fn decode_proof(raw: &[u8]) -> KvResult<GcLockProof> {
  let p = decode_progress(raw)?;
  let proof = GcLockProof {
    keyspace_id: p.keyspace_id,
    lease_epoch: p.lease_epoch,
    owner_id: p.owner_id,
    txn_safe_point: p.txn_safe_point,
    max_version: p.max_version,
    range_start: p.range_start,
    range_end: p.range_end,
    confirmed_end: p.confirmed_end,
    metric: p.metric,
  };
  if !proof.is_complete() {
    return Err(KvError::RegionError("corrupt incomplete gc lock proof"));
  }
  Ok(proof)
}
