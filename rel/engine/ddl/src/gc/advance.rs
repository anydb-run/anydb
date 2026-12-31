//! Safe-point advancement, GC lease coordination and SSI bound proofs.

use std::time::Instant;

use anydb_base::{LeaseOwnerId, TimeoutBudget, hlc_to_tso_u64, tso_physical_ms};
use anydb_catalog::{Catalog, GcLease, NodeLease, node_lease_prefix};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec};

use super::{
  GcBound, GcDrain, GcLeaseStamp, GcQueue, GcRoute, GcRun, GcTarget, SafePointPlane,
  kv_plane::{
    LatestPageScan, TxnPageScan, kv_advance_watermark, kv_barrier_floor,
    kv_barrier_floor_and_expired, kv_barrier_id_from_key, kv_prune_expired_barriers,
    min_non_zero_floor, scan_prefix_pages,
  },
};
use crate::error::Result;

/// Begins a read-only transaction solely to sample the current TSO timestamp and rolls it back.
pub(super) async fn sample_tso_ts<B: KvStore>(backend: &B, budget: TimeoutBudget) -> Result<u64> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let ts = hlc_to_tso_u64(txn.start_ts());
  let _ = txn.rollback().await;
  Ok(ts?)
}

impl GcQueue {
  /// Oldest active transaction start timestamp across live nodes.
  ///
  /// The safe-point plane derives the transaction safe point from this
  /// watermark together with `gc_life_time`; a zero candidate handed to
  /// [`Self::advance_and_drain`] is replaced by this value.
  pub async fn oldest_active_start_ts<B: KvStore>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let now_ms = tso_physical_ms(sample_tso_ts(backend, budget).await?);
    self
      .oldest_active_start_ts_at(backend, now_ms, budget)
      .await
  }

  /// Scans live node leases at `LATEST` using caller-supplied `now_ms` (TSO physical ms).
  async fn oldest_active_start_ts_at<B: KvStore>(
    &self,
    backend: &B,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let deadline = budget.effective_deadline_checked()?;
    let mut oldest: Option<u64> = None;
    scan_prefix_pages(
      LatestPageScan(backend),
      node_lease_prefix(),
      deadline,
      |pair_li| {
        for pair in pair_li {
          let lease = NodeLease::decode(&pair.val)?;
          // An idle node reports zero; treating it as a lower bound would pin
          // the cluster safe point at zero forever.
          if lease.is_live(now_ms) {
            oldest = min_non_zero_floor(oldest, lease.oldest_active_start_ts);
          }
        }
        Ok(())
      },
    )
    .await?;
    Ok(oldest)
  }

  /// Collects the safety proof of one GC round and publishes its fixed bound.
  ///
  /// The round ceiling is captured before any node lease is read, so a reader
  /// that starts after the round begins can never observe a deleted epoch key
  /// it still needs. The proof records every live node incarnation generation
  /// and its registered oldest snapshot; the candidate watermark is published
  /// first and then verified against a fresh scan, so a reader registration
  /// committed in between forces the round to abort instead of deleting.
  pub async fn ssi_gc_bound<B: KvStore>(
    &self,
    catalog: &Catalog<B>,
    backend: &B,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let keyspace_id = stamp.keyspace_id;
    let round_ts = sample_tso_ts(backend, budget).await?;
    let deadline = budget.effective_deadline_checked()?;
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let proof_li = collect_ssi_node_proof(backend, deadline).await?;
    let oldest = proof_li
      .iter()
      .filter(|proof| proof.oldest != 0)
      .map(|proof| proof.oldest)
      .min();
    let watermark = oldest.map_or(round_ts, |oldest| round_ts.min(oldest));
    if watermark == 0 {
      return Ok(None);
    }
    let owner_id = LeaseOwnerId::new(stamp.owner_id);
    if catalog
      .publish_ssi_safe_point(keyspace_id, owner_id, stamp.lease_epoch, watermark, budget)
      .await?
      .is_none()
    {
      return Ok(None);
    }
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let after_li = collect_ssi_node_proof(backend, deadline).await?;
    for before in &proof_li {
      let Some(after) = after_li
        .iter()
        .find(|proof| proof.node_id == before.node_id)
      else {
        return Ok(None);
      };
      if after.owner_id != before.owner_id || after.generation != before.generation {
        return Ok(None);
      }
    }
    if after_li
      .iter()
      .any(|proof| proof.oldest != 0 && proof.oldest < watermark)
    {
      return Ok(None);
    }
    Ok(Some(watermark))
  }

  /// Acquires or renews the per-keyspace `SYS_GC_LEASE`.
  ///
  /// The owner is a 128-bit globally unique nonce and expiry is a TSO physical
  /// millisecond, so a fast local clock cannot steal a live lease. `Catalog`
  /// owns the zero-TTL rejection, so this path returns the same unified error
  /// instead of duplicating the check.
  pub async fn acquire_lease<B: KvStore>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    Ok(
      catalog
        .acquire_gc_lease(keyspace_id, owner_id, lease_epoch, ttl_ms, budget)
        .await?,
    )
  }

  /// Whether `owner_id` currently holds a live lease at a TSO physical
  /// millisecond.
  pub async fn lease_held<B: KvStore>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    Ok(
      catalog
        .get_gc_lease(keyspace_id, budget)
        .await?
        .is_some_and(|lease| lease.is_live(now_ms) && lease.owner_id == owner_id),
    )
  }

  /// Advances the safe points through `safe_point` and then drains eligible tasks.
  pub async fn advance_and_drain<P: SafePointPlane, B: KvStore>(
    &mut self,
    keyspace: &KeyspaceCodec,
    safe_point: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    self
      .advance_and_drain_routed(&[], keyspace, safe_point, backend, run)
      .await
  }

  /// Advances the safe point of one keyspace and drains through routed targets.
  ///
  /// The scan still runs on `backend` because that is where the caller pages
  /// its durable rows, but every task that carries a routing identity is
  /// destroyed through the backend of its own keyspace.
  pub async fn advance_and_drain_routed<P: SafePointPlane, B: KvStore>(
    &mut self,
    target_li: &[GcTarget<'_, B>],
    keyspace: &KeyspaceCodec,
    safe_point: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    let GcRun {
      policy,
      budget,
      abort,
    } = run;
    if policy.ttl <= 0 {
      return Err(anydb_cdc::Error::InvalidSafePointTtl.into());
    }
    // Only the caller holding the verified `SYS_GC_LEASE` stamp may advance
    // the safe point or destroy ranges. Checking before advancing rejects a
    // stale holder that lost the lease to a newer epoch.
    let stamp = policy.stamp;
    let keyspace_id = keyspace.id().get();
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let now_ts = sample_tso_ts(backend, budget).await?;
    let now_ms = tso_physical_ms(now_ts);
    let oldest = self
      .oldest_active_start_ts_at(backend, now_ms, budget)
      .await?;
    let candidate = policy.safe_point(now_ts, oldest);
    // Early in the cluster lifetime the lifetime horizon is still zero; there
    // is nothing safe to advance to and nothing eligible to drain.
    if candidate == 0 {
      return Ok(0);
    }
    let now = Instant::now();
    let (safe_bound, scan_floor) = advance_keyspace_watermark(
      safe_point,
      (backend, None),
      keyspace_id,
      candidate,
      (now_ms, now),
      budget,
    )
    .await?;
    self.last_txn_safe_point = self.last_txn_safe_point.max(safe_bound.txn_safe_point);
    self.last_safe_point = self.last_safe_point.max(safe_bound.gc_safe_point);
    let mut advanced_ks = Vec::with_capacity(1 + target_li.len());
    advanced_ks.push(keyspace_id);
    let mut floor_li = Vec::with_capacity(1 + target_li.len());
    floor_li.push((keyspace_id, scan_floor));
    for target in target_li {
      let target_ks = target.keyspace.id().get();
      if advanced_ks.contains(&target_ks) {
        continue;
      }
      advanced_ks.push(target_ks);
      let target_oldest = self
        .oldest_active_start_ts_at(target.backend, now_ms, budget)
        .await?;
      let merged_oldest = match (oldest, target_oldest) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
      };
      let target_candidate = policy.safe_point(now_ts, merged_oldest);
      if target_candidate == 0 {
        continue;
      }
      let (_, target_floor) = advance_keyspace_watermark(
        safe_point,
        (target.backend, Some(backend)),
        target_ks,
        target_candidate,
        (now_ms, now),
        budget,
      )
      .await?;
      floor_li.push((target_ks, target_floor));
    }
    let drain_run = GcDrain {
      stamp,
      budget,
      abort,
    };
    self
      .drain_routed_with_floors(
        GcRoute {
          target_li,
          safe_point,
        },
        (keyspace, backend),
        (safe_bound, &floor_li, Some(now_ts)),
        drain_run,
      )
      .await
  }
}

/// Clamps, advances, and persists one keyspace's `(txn_safe_point, gc_safe_point)` watermark.
///
/// Returns `(safe_bound, merged_floor)` where `merged_floor` combines the barrier floor read
/// under the watermark lock with any cross-backend barrier floor scanned for this keyspace.
async fn advance_keyspace_watermark<P: SafePointPlane, B: KvStore>(
  safe_point: &P,
  (backend, extra_barrier_backend): (&B, Option<&B>),
  keyspace_id: u32,
  candidate: u64,
  (now_ms, now): (u64, Instant),
  budget: TimeoutBudget,
) -> Result<(GcBound, Option<u64>)> {
  let (mut kv_floor, expired_keys) =
    kv_barrier_floor_and_expired(backend, keyspace_id, now_ms, budget).await?;
  if !expired_keys.is_empty() {
    let pruned = kv_prune_expired_barriers(backend, expired_keys, now_ms, budget).await?;
    for key in &pruned.deleted_keys {
      if let Some(barrier_id) = kv_barrier_id_from_key(keyspace_id, key) {
        safe_point.delete_barrier(keyspace_id, barrier_id, now)?;
      }
    }
    if let Some(renewed) = pruned.renewed_floor {
      kv_floor = Some(kv_floor.map_or(renewed, |cur| cur.min(renewed)));
    }
  }
  let extra_floor = match extra_barrier_backend {
    Some(extra) => kv_barrier_floor(extra, keyspace_id, now_ms, budget).await?,
    None => None,
  };
  let merged_floor = match (kv_floor, extra_floor) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (Some(a), None) | (None, Some(a)) => Some(a),
    (None, None) => None,
  };
  let bounded_candidate = merged_floor.map_or(candidate, |floor| candidate.min(floor));
  let (safe_bound, wm_floor) = kv_advance_watermark(
    backend,
    keyspace_id,
    GcBound {
      txn_safe_point: bounded_candidate,
      gc_safe_point: bounded_candidate,
    },
    now_ms,
    budget,
  )
  .await?;
  let final_floor = match (wm_floor, extra_floor) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (Some(a), None) | (None, Some(a)) => Some(a),
    (None, None) => None,
  };
  if safe_bound.txn_safe_point > 0 {
    let _ = safe_point.advance_txn_safe_point(keyspace_id, safe_bound.txn_safe_point, now)?;
  }
  if safe_bound.gc_safe_point > 0 {
    let _ = safe_point.advance_gc_safe_point(keyspace_id, safe_bound.gc_safe_point, now)?;
  }
  Ok((safe_bound, final_floor))
}

/// One live node's incarnation and registered oldest snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SsiNodeProof {
  /// Global node identifier.
  node_id: u64,
  /// Process incarnation owner bytes of the current node lease.
  owner_id: [u8; 16],
  /// Durable incarnation generation of the node.
  generation: u64,
  /// Oldest active snapshot reported by the node, or zero when idle.
  oldest: u64,
}

/// Scans every live node lease and its incarnation generation at one snapshot.
async fn collect_ssi_node_proof<B: KvStore>(
  backend: &B,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<SsiNodeProof>> {
  let txn = backend.begin(deadline).await?;
  let res = collect_ssi_node_proof_in_txn(&txn, deadline).await;
  let _ = txn.rollback().await;
  res
}

async fn collect_ssi_node_proof_in_txn<T: KvTxn>(
  txn: &T,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<SsiNodeProof>> {
  let ts = hlc_to_tso_u64(txn.start_ts())?;
  let now_ms = tso_physical_ms(ts);
  let mut lease_li = Vec::new();
  scan_prefix_pages(TxnPageScan(txn), node_lease_prefix(), deadline, |pair_li| {
    for pair in pair_li {
      let lease = NodeLease::decode(&pair.val)?;
      if lease.is_live(now_ms) {
        lease_li.push(lease);
      }
    }
    Ok(())
  })
  .await?;
  if lease_li.is_empty() {
    return Ok(Vec::new());
  }
  let key_li: Vec<Vec<u8>> = lease_li
    .iter()
    .map(|lease| GcLease::node_generation_key(lease.node_id.get()))
    .collect();
  let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let generation_li = txn.batch_get(&key_ref_li, deadline).await?;
  let mut proof_li = Vec::with_capacity(lease_li.len());
  for (lease, raw) in lease_li.into_iter().zip(generation_li) {
    let generation = raw
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()?
      .unwrap_or_default();
    proof_li.push(SsiNodeProof {
      node_id: lease.node_id.get(),
      owner_id: lease.owner_id.get(),
      generation,
      oldest: lease.oldest_active_start_ts,
    });
  }
  proof_li.sort_unstable_by_key(|proof| proof.node_id);
  Ok(proof_li)
}
