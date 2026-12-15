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

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, tso_physical_ms};
use anydb_kv::MutationEntry;
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::{
  error::{Error, Result},
  key::{schema_diff_key, schema_epoch_key, schema_ver_key},
  model::{SchemaDiff, SchemaDiffKind, SchemaVer},
};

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
  /// Version rows observed at `start_ts`.
  pub state: SchemaVerState,
}

/// Plans the single atomic publish of one schema change.
///
/// When both the cluster epoch row and the per-database row are absent, this
/// initializes the cluster epoch sequence at `1` with `Assertion::NotExist` on
/// both rows, so concurrent initializers are arbitrated by the single global
/// epoch key without any prefix scan. If a per-database `SYS_SCHEMA_VER` row
/// already exists while the cluster epoch row is missing, this returns
/// [`Error::MissingSchemaEpoch`] instead of scanning the keyspace.
///
/// # Errors
///
/// Returns [`Error::MissingSchemaEpoch`] when a per-database version row is
/// present without the cluster epoch row, or the diff encoding failure.
pub fn schema_publish_li(req: SchemaPublishReq) -> Result<SchemaPublish> {
  let SchemaPublishReq {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    kind,
    start_ts,
    state,
  } = req;
  let version = match (state.epoch, state.db_ver) {
    (Some(epoch), db_ver) => epoch
      .version
      .max(db_ver.map_or(0, |ver| ver.version))
      .saturating_add(1),
    (None, None) => 1,
    (None, Some(db_ver)) => {
      return Err(Error::MissingSchemaEpoch {
        tenant_id,
        db_id,
        db_version: db_ver.version,
      });
    }
  };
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

/// Assertion requiring a version row to exist or to be absent.
#[inline]
const fn presence(exists: bool) -> Assertion {
  if exists {
    Assertion::Exist
  } else {
    Assertion::NotExist
  }
}
