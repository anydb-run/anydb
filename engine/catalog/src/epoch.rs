//! Per-database schema version sequence and its single write entry point.
//!
//! Every `(org_id, db_id)` owns an independent monotonically increasing version
//! stored in its own `SYS_SCHEMA_VER` row. Writers touching different databases
//! or orgs therefore never contend on one global key.
//!
//! A schema change must be published through [`schema_publish_li`]: the batch it
//! returns writes the database version and the diff journal in one transaction.
//! The per-database version CAS arbitrates concurrent changes of that same
//! database, while unrelated databases advance independently.

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId};
use anydb_kv::MutationEntry;
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::{
  error::Result,
  key::{schema_diff_key, schema_ver_key},
  model::{SchemaDiff, SchemaDiffKind, SchemaVer},
};

/// Rows observed for one schema change at a single snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchemaVerState {
  /// Per-database row of the database being changed.
  pub db_ver: Option<SchemaVer>,
}

impl SchemaVerState {
  /// Decodes the per-database version row read at one snapshot.
  ///
  /// # Errors
  ///
  /// Returns [`crate::Error::CorruptValue`] for a malformed row.
  pub fn decode(db_raw: Option<&[u8]>) -> Result<Self> {
    Ok(Self {
      db_ver: db_raw.map(SchemaVer::decode).transpose()?,
    })
  }
}

/// One planned publish of one per-database schema version.
#[derive(Debug, Clone)]
pub struct SchemaPublish {
  /// Version the change installs.
  pub version: u64,
  /// Mutations that publish the per-database version and the diff.
  pub mutation_li: Vec<MutationEntry>,
}

/// Inputs of one schema-version publish.
#[derive(Debug, Clone, Copy)]
pub struct SchemaPublishReq {
  /// Org owning the changed descriptor.
  pub org_id: OrgId,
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
/// When the per-database row is absent, this initializes its sequence at `1`
/// with `Assertion::NotExist`, so concurrent initializers of the same database
/// are arbitrated by its own version key without any prefix scan. An existing
/// row advances the version by exactly one.
///
/// # Errors
///
/// Returns the diff encoding failure.
pub fn schema_publish_li(req: SchemaPublishReq) -> Result<SchemaPublish> {
  let SchemaPublishReq {
    org_id,
    db_id,
    schema_id,
    table_id,
    kind,
    start_ts,
    state,
  } = req;
  let version = state
    .db_ver
    .map_or(1, |db_ver| db_ver.version.saturating_add(1));
  // Store the full snapshot TSO: the schema-diff pruner compares it with the
  // node control-plane watermark, and a physical-millisecond truncation could
  // let a same-millisecond commit pass the barrier.
  let value = SchemaVer {
    version,
    updated_ts_ms: start_ts,
  };
  let diff = SchemaDiff {
    version,
    kind,
    org_id,
    db_id,
    schema_id,
    old_schema_id: None,
    table_id,
    old_table_id: None,
    payload: Vec::new(),
  };
  let mutation_li = vec![
    MutationEntry::put(&schema_ver_key(org_id.get(), db_id.get()), &value.encode())
      .with_assertion(presence(state.db_ver.is_some())),
    MutationEntry::put(
      &schema_diff_key(org_id.get(), db_id.get(), version),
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
