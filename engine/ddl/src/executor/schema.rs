//! Schema version fence, node lease observation and convergence waits.

use std::time::{Duration, Instant};

use anydb_base::{TimeoutBudget, TimeoutKind, strinc, tso_physical_ms};
use anydb_catalog::{
  NodeLease, SchemaDiff, SchemaDiffKind, SchemaVer, TableMeta, node_lease_prefix, schema_diff_key,
  schema_ver_key,
};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio::{Either, maybe_yield, select, time::sleep};
use hio_sync::AbortToken;
use log::warn;

use super::DdlExecutor;
use crate::{
  error::{Error, Result},
  job::commit_mutation_li_at,
};

/// Upper bound on convergence polling rounds.
const SCHEMA_WAIT_ROUNDS: u32 = 1_024;
/// First backoff between two convergence observations.
const SCHEMA_WAIT_INITIAL_MS: u64 = 10;
/// Largest backoff between two convergence observations.
const SCHEMA_WAIT_MAX_MS: u64 = 1_000;
/// Fixed page size of a `SYS_NODE_LEASE` convergence scan.
const NODE_LEASE_PAGE: u32 = 256;
/// Retries a schema-version CAS transaction before surfacing the conflict.
const SCHEMA_CAS_RETRY_CNT: u32 = 8;

impl<B: KvClient> DdlExecutor<B> {
  /// Publishes a schema version bump and its incremental diff atomically.
  pub(super) async fn schema_mutation_li(
    &self,
    meta: &TableMeta,
    start_ts: u64,
    kind: SchemaDiffKind,
    budget: TimeoutBudget,
  ) -> Result<(u64, Vec<MutationEntry>)> {
    let tenant_id = meta.tenant_id;
    let db_id = meta.db_id;
    let ver_key = schema_ver_key(tenant_id.get(), db_id.get());
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![ver_key.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    let current = raw.as_deref().map(SchemaVer::decode).transpose()?;
    let next_ver = current.map_or(1, |ver| ver.version.saturating_add(1));
    let assertion = if current.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let ver_value = SchemaVer {
      version: next_ver,
      updated_ts_ms: tso_physical_ms(start_ts),
    };
    let diff = SchemaDiff {
      version: next_ver,
      kind,
      tenant_id,
      db_id,
      schema_id: meta.schema_id,
      old_schema_id: None,
      table_id: meta.table_id,
      old_table_id: None,
      payload: Vec::new(),
    };
    Ok((
      next_ver,
      vec![
        MutationEntry::put(&ver_key, &ver_value.encode()).with_assertion(assertion),
        MutationEntry::put(
          &schema_diff_key(tenant_id.get(), db_id.get(), next_ver),
          &diff.encode()?,
        )
        .with_assertion(Assertion::NotExist),
      ],
    ))
  }

  /// Waits until every live node applied `ver`, or its lease expired.
  pub async fn schema_barrier(
    &self,
    ver: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self.wait_schema_convergence(ver, budget, abort).await
  }

  /// Waits until every live node applied `ver`, backing off between probes.
  pub(super) async fn wait_schema_convergence(
    &self,
    ver: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let mut wait_ms = SCHEMA_WAIT_INITIAL_MS;
    for _ in 0..SCHEMA_WAIT_ROUNDS {
      abort
        .check()
        .map_err(|_| Error::Timeout(TimeoutKind::Statement))?;
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(ts);
      let mut observed = ver;
      for lease in self.node_lease_li(ts, budget).await? {
        if lease.is_live(now_ms) && lease.applied_schema_ver < observed {
          observed = lease.applied_schema_ver;
        }
      }
      if observed >= ver {
        return Ok(());
      }
      // Back off exponentially instead of hammering the lease table every
      // 20 ms; a lagging node usually catches up on the CDC stream long before
      // the next probe.
      let wait = Duration::from_millis(wait_ms);
      match select(abort.aborted(), sleep(wait)).await {
        Either::Left(()) => return Err(Error::Timeout(TimeoutKind::Statement)),
        Either::Right(()) => {}
      }
      wait_ms = wait_ms.saturating_mul(2).min(SCHEMA_WAIT_MAX_MS);
    }
    Err(Error::SchemaNotConverged {
      need: ver,
      observed: self.oldest_applied_ver(budget).await?,
    })
  }

  /// Retries one transaction whose snapshot read included `SYS_SCHEMA_VER`.
  ///
  /// The schema-version row is keyspace-global, so every concurrent catalog
  /// mutation contends on the same key. A CAS loss is transient: the caller
  /// re-reads the current descriptor at a fresh `start_ts` and rebuilds the
  /// whole mutation batch instead of surfacing a serialization failure.
  pub(super) async fn retry_schema_cas<T, F, Fut>(
    &self,
    budget: TimeoutBudget,
    mut attempt: F,
  ) -> Result<T>
  where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<T>>,
  {
    let mut retry = 0_u32;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let start_ts = self.backend.tso().await?;
      match attempt(start_ts).await {
        Ok(value) => return Ok(value),
        Err(err) if super::types::is_retryable_write(&err) && retry < SCHEMA_CAS_RETRY_CNT => {
          retry = retry.saturating_add(1);
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Pages through the durable node leases.
  pub(super) async fn node_lease_li(
    &self,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = strinc(&begin).unwrap_or_else(|| vec![b'u']);
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: NODE_LEASE_PAGE,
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
      let full_page = pair_li.len() == NODE_LEASE_PAGE as usize;
      for (_, raw) in pair_li {
        match NodeLease::decode(&raw) {
          Ok(lease) => out.push(lease),
          Err(err) => warn!("skipping malformed SYS_NODE_LEASE row: {err}"),
        }
      }
      if !full_page {
        break;
      }
      let mut next = last;
      next.push(0);
      if next >= end {
        break;
      }
      cursor = next;
    }
    Ok(out)
  }

  /// Oldest applied schema version among live nodes, for diagnostics.
  async fn oldest_applied_ver(&self, budget: TimeoutBudget) -> Result<u64> {
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    Ok(
      self
        .node_lease_li(ts, budget)
        .await?
        .into_iter()
        .filter(|lease| lease.is_live(now_ms))
        .map(|lease| lease.applied_schema_ver)
        .min()
        .unwrap_or(0),
    )
  }

  /// Commits one schema-fenced batch at `start_ts`.
  pub(super) async fn commit_schema_li(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await
  }
}
