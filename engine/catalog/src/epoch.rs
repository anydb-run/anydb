//! Cluster-global schema epoch sequence and its single write entry point.
//!
//! Every descriptor change of the cluster is stamped with one monotonically
//! increasing epoch stored in a single `SYS_SCHEMA_VER` row. The row carries no
//! tenant or database dimension, so two writers acting on different databases
//! or different tenants can never publish the same epoch number. Each
//! per-database `SYS_SCHEMA_VER` row receives that same number, which keeps
//! per-database readers monotonic and lets the node watermark
//! (`SYS_NODE_LEASE.applied_schema_ver`) be compared byte for byte with the
//! epoch a convergence barrier waits for.
//!
//! A schema change must be published through [`schema_publish_li`]: the batch it
//! returns writes the per-database version, the cluster epoch and the diff
//! journal in one transaction. Writing a per-database version without the epoch
//! CAS would let two unrelated changes share one epoch and break the barrier,
//! so no production writer bypasses this function.

use std::time::Instant;

use anydb_base::{
  DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget, next_key, strinc, tso_physical_ms,
};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use hipstr::LocalHipStr;

use crate::{
  error::Result,
  key::{
    parse_schema_ver_key, schema_diff_key, schema_epoch_key, schema_ver_key,
    schema_ver_table_prefix,
  },
  model::{SchemaDiff, SchemaDiffKind, SchemaVer},
};

/// Fixed page size of the upgrade seeding scan.
const SCHEMA_VER_PAGE: u32 = 256;
/// Upper bound used when a table prefix has no finite successor.
const SCAN_FALLBACK_END: u8 = b'u';

/// Rows observed for one schema change at a single snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchemaVerState {
  /// Per-database row of the database being changed.
  pub db_ver: Option<SchemaVer>,
  /// Cluster-global epoch row.
  pub epoch: Option<SchemaVer>,
}

impl SchemaVerState {
  /// Decodes the two version rows read at one snapshot.
  ///
  /// # Errors
  ///
  /// Returns [`crate::Error::CorruptValue`] for a malformed row.
  pub fn decode(db_raw: Option<&[u8]>, epoch_raw: Option<&[u8]>) -> Result<Self> {
    Ok(Self {
      db_ver: db_raw.map(SchemaVer::decode).transpose()?,
      epoch: epoch_raw.map(SchemaVer::decode).transpose()?,
    })
  }
}

/// One planned publish of the cluster-global schema epoch.
#[derive(Debug, Clone)]
pub struct SchemaPublish {
  /// Epoch the change installs.
  pub version: u64,
  /// Mutations that publish the per-database version, the epoch and the diff.
  pub mutation_li: Vec<MutationEntry>,
}

/// Inputs of one schema-version publish.
#[derive(Debug, Clone, Copy)]
pub struct SchemaPublishReq {
  /// Tenant owning the changed descriptor.
  pub tenant_id: TenantId,
  /// Database owning the changed descriptor.
  pub db_id: DatabaseId,
  /// Schema owning the changed object.
  pub schema_id: SchemaId,
  /// Changed logical table.
  pub table_id: TableId,
  /// Kind of the change recorded in the diff journal.
  pub kind: SchemaDiffKind,
  /// Snapshot timestamp the caller read `state` at.
  pub start_ts: u64,
  /// Highest version published before the epoch row existed.
  ///
  /// Only an upgraded cluster needs it; the steady state observes the epoch row
  /// and passes zero.
  pub floor: u64,
  /// Version rows observed at `start_ts`.
  pub state: SchemaVerState,
}

/// Plans the single atomic publish of one schema change.
///
/// The next epoch is strictly greater than the per-database row, the cluster
/// epoch row and the upgrade floor, and both version rows receive it. Their
/// writes carry the `Exist`/`NotExist` assertion derived from `state`, so two
/// writers that read the same epoch conflict instead of publishing the same
/// number; the diff row is published with `NotExist`, so a duplicated epoch is
/// rejected even when a writer skipped the assertion.
///
/// # Errors
///
/// Returns the diff encoding failure.
pub fn schema_publish_li(req: SchemaPublishReq) -> Result<SchemaPublish> {
  let SchemaPublishReq {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    kind,
    start_ts,
    floor,
    state,
  } = req;
  let version = floor
    .max(state.db_ver.map_or(0, |ver| ver.version))
    .max(state.epoch.map_or(0, |ver| ver.version))
    .saturating_add(1);
  let value = SchemaVer {
    version,
    updated_ts_ms: tso_physical_ms(start_ts),
  };
  let diff = SchemaDiff {
    version,
    kind,
    tenant_id,
    db_id,
    schema_id,
    old_schema_id: None,
    table_id,
    old_table_id: None,
    payload: Vec::new(),
  };
  let mutation_li = vec![
    MutationEntry::put(
      &schema_ver_key(tenant_id.get(), db_id.get()),
      &value.encode(),
    )
    .with_assertion(presence(state.db_ver.is_some())),
    MutationEntry::put(&schema_epoch_key(), &value.encode())
      .with_assertion(presence(state.epoch.is_some())),
    MutationEntry::put(
      &schema_diff_key(tenant_id.get(), db_id.get(), version),
      &diff.encode()?,
    )
    .with_assertion(Assertion::NotExist),
  ];
  Ok(SchemaPublish {
    version,
    mutation_li,
  })
}

/// Highest schema version already published anywhere in the cluster.
///
/// Only the absence of the cluster epoch row needs this scan: that happens once
/// when a cluster is upgraded from a build whose sequences were per tenant. The
/// scan covers every per-database row of every tenant and skips the epoch row,
/// so the first global epoch starts above every legacy number.
///
/// # Errors
///
/// Returns the scan or decode failure.
pub async fn schema_epoch_floor<B: KvClient>(
  backend: &B,
  ts: u64,
  budget: TimeoutBudget,
  request_source: LocalHipStr<'static>,
) -> Result<u64> {
  let begin = schema_ver_table_prefix();
  let end = strinc(&begin).unwrap_or_else(|| vec![SCAN_FALLBACK_END]);
  let mut cursor = begin;
  let mut max = 0_u64;
  loop {
    let pair_li = backend
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: SCHEMA_VER_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: request_source.clone(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == SCHEMA_VER_PAGE as usize;
    for (key, raw) in pair_li {
      // The epoch row itself has a one-byte tail and is not a database row.
      if parse_schema_ver_key(&key).is_none() {
        continue;
      }
      max = max.max(SchemaVer::decode(&raw)?.version);
    }
    if !full_page {
      break;
    }
    cursor = next_key(&last);
    if cursor >= end {
      break;
    }
  }
  Ok(max)
}

/// Assertion requiring a version row to exist or to be absent.
#[inline]
const fn presence(exists: bool) -> Assertion {
  if exists {
    Assertion::Exist
  } else {
    Assertion::NotExist
  }
}
