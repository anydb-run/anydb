//! Safe-point advancement, GC lease coordination and SSI bound proofs.

use std::time::Instant;

use anydb_base::{LeaseOwnerId, TimeoutBudget, next_key, strinc, tso_physical_ms};
use anydb_catalog::{Catalog, GcLease, NodeLease, node_lease_prefix};
use anydb_kv::{GcCoordinator, GcLeaseStamp, GcPd, GetReq, KvClient, ReadMode, ScanReq};
use anydb_tuple::TABLE_PREFIX;

use super::{GC_TASK_PAGE, GcDrain, GcQueue, GcRoute, GcRun, GcTarget};
use crate::error::Result;

impl GcQueue {
  /// Oldest active transaction start timestamp across live nodes.
  ///
  /// PD derives the transaction safe point from this watermark together with
  /// `gc_life_time`; a zero candidate handed to [`Self::advance_and_drain`] is
  /// replaced by this value.
  pub async fn oldest_active_start_ts<B: KvClient>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let ts = backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let begin = node_lease_prefix();
    let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
    let mut cursor = begin;
    let mut oldest: Option<u64> = None;
    loop {
      let pair_li = backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: GC_TASK_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == GC_TASK_PAGE as usize;
      for (_, raw) in pair_li {
        let lease = NodeLease::decode(&raw)?;
        // An idle node reports zero; treating it as a lower bound would pin
        // the cluster safe point at zero forever.
        if lease.is_live(now_ms) && lease.oldest_active_start_ts != 0 {
          oldest = Some(oldest.map_or(lease.oldest_active_start_ts, |cur| {
            cur.min(lease.oldest_active_start_ts)
          }));
        }
      }
      if !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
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
  pub async fn ssi_gc_bound<B: KvClient>(
    &self,
    catalog: &Catalog<B>,
    backend: &B,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let keyspace_id = stamp.keyspace_id;
    let round_ts = backend.tso().await?;
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let scan_ts = backend.tso().await?;
    let proof_li = collect_ssi_node_proof(backend, scan_ts, budget).await?;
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
      .publish_ssi_safe_point(
        keyspace_id,
        owner_id,
        stamp.lease_epoch,
        watermark,
        budget,
      )
      .await?
      .is_none()
    {
      return Ok(None);
    }
    let verify_ts = backend.tso().await?;
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let after_li = collect_ssi_node_proof(backend, verify_ts, budget).await?;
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
  /// The owner is a 128-bit globally unique nonce and expiry is a PD TSO
  /// physical millisecond, so a fast local clock cannot steal a live lease.
  /// `Catalog` owns the zero-TTL rejection, so this path returns the same
  /// unified error instead of duplicating the check.
  pub async fn acquire_lease<B: KvClient>(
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

  /// Whether `owner_id` currently holds a live lease at a PD TSO physical
  /// millisecond.
  pub async fn lease_held<B: KvClient>(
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

  /// Advances the safe points through `pd` and then drains eligible tasks.
  pub async fn advance_and_drain<P: GcPd, B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    self
      .advance_and_drain_routed(&[], coordinator, pd, backend, run)
      .await
  }

  /// Advances the safe point of one keyspace and drains through routed targets.
  ///
  /// The scan still runs on `backend` because that is where the caller pages
  /// its durable rows, but every task that carries a routing identity is
  /// destroyed through the backend and coordinator of its own keyspace.
  pub async fn advance_and_drain_routed<P: GcPd, B: KvClient>(
    &mut self,
    target_li: &[GcTarget<'_, B>],
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    let GcRun {
      policy,
      budget,
      abort,
    } = run;
    // Only the caller holding the verified `SYS_GC_LEASE` stamp may advance
    // the safe point or destroy ranges. Checking before `advance_txn` rejects
    // a stale holder that lost the lease to a newer epoch.
    let stamp = policy.stamp;
    let keyspace_id = coordinator.keyspace().id().get();
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let now_ts = backend.tso().await?;
    let oldest = self.oldest_active_start_ts(backend, budget).await?;
    let candidate = policy.safe_point(now_ts, oldest);
    // Early in the cluster lifetime the lifetime horizon is still zero; there
    // is nothing safe to advance to and nothing eligible to drain.
    if candidate == 0 {
      return Ok(0);
    }
    let adv = coordinator
      .advance_txn(pd, candidate, policy.ttl, budget, Some(abort))
      .await?;
    self.last_txn_safe_point = self.last_txn_safe_point.max(adv.new_txn_safe_point);
    let drain_run = GcDrain {
      stamp,
      budget,
      abort,
    };
    let safe_point = self
      .resolve_and_advance_gc(coordinator, pd, backend, adv.new_txn_safe_point, drain_run)
      .await?;
    self
      .drain_routed(
        GcRoute { target_li, pd },
        coordinator,
        backend,
        safe_point,
        drain_run,
      )
      .await
  }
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
async fn collect_ssi_node_proof<B: KvClient>(
  backend: &B,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<SsiNodeProof>> {
  let now_ms = tso_physical_ms(ts);
  let begin = node_lease_prefix();
  let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
  let mut cursor = begin;
  let mut lease_li = Vec::new();
  loop {
    let pair_li = backend
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: GC_TASK_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: crate::INTERNAL_SCHEMA_SOURCE,
        budget,
        now: Instant::now(),
      })
      .await?;
    let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == GC_TASK_PAGE as usize;
    for (_, raw) in pair_li {
      let lease = NodeLease::decode(&raw)?;
      if lease.is_live(now_ms) {
        lease_li.push(lease);
      }
    }
    if !full_page {
      break;
    }
    cursor = next_key(&last);
    if cursor >= end {
      break;
    }
  }
  if lease_li.is_empty() {
    return Ok(Vec::new());
  }
  let key_li: Vec<Vec<u8>> = lease_li
    .iter()
    .map(|lease| GcLease::node_generation_key(lease.node_id.get()))
    .collect();
  let generation_li = backend
    .get(GetReq {
      key_li,
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(crate::INTERNAL_SCHEMA_SOURCE),
    })
    .await?;
  let mut proof_li = Vec::with_capacity(lease_li.len());
  for (lease, raw) in lease_li.into_iter().zip(generation_li) {
    let generation = raw
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()?
      .unwrap_or(0);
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

