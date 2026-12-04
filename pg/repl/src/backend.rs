//! Storage boundary used by the replication engine.
//!
//! The engine never reaches into TiKV or the catalog directly. A deployment
//! supplies one [`ReplBackend`] that owns the keyspace client, the catalog cache
//! and the PD safe-point client. Keeping the boundary narrow is what lets
//! `pg/repl` stay below `pg/server` without a dependency cycle.

use core::future::Future;

use anydb_base::TenantId;
use anydb_catalog::TableMeta;
use anydb_kv::CdcEvent;
use anydb_tuple::{TABLE_PREFIX, decode_i64};

use crate::error::{Error, Result};

/// Record marker shared by every table row key.
const ROW_SEP: [u8; 2] = *b"_r";

/// Mode A scope datum tag.
const SCOPE_TAG: u8 = 0x04;

/// Length of `t<table>_r`.
const KEY_PREFIX_LEN: usize = 1 + 8 + 2;

/// Length of the scope datum `[0x04, u64_be]`.
const SCOPE_LEN: usize = 1 + 8;

/// `IDENTIFY_SYSTEM` identity of this publisher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplIdentity {
  /// Stable hash of PD cluster and keyspace.
  pub system_id: u64,
  /// Timeline advertised to subscribers.
  pub timeline: u32,
  /// Current end position.
  pub xlogpos: u64,
  /// Database name reported in the fourth column.
  pub dbname: String,
}

/// One metadata change merged into the data stream order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaEvent {
  /// Mode A `TRUNCATE` moved the table to `new_scope_id`.
  Truncate {
    /// Commit timestamp that owns the truncate record.
    commit_ts: u64,
    /// Physical table template.
    phys_table_id: i64,
    /// PostgreSQL OID shipped in the `Truncate` message.
    pg_oid: u32,
    /// Scope retired by the truncate.
    old_scope_id: Option<u64>,
    /// Scope installed by the truncate.
    new_scope_id: Option<u64>,
    /// Whether the statement requested `CASCADE`.
    cascade: bool,
    /// Whether the statement requested `RESTART IDENTITY`.
    restart_identity: bool,
  },
  /// A DDL statement changed the table descriptor at `commit_ts`.
  Relation {
    /// Commit timestamp.
    commit_ts: u64,
    /// Physical table template.
    phys_table_id: i64,
    /// Scope the descriptor belongs to.
    scope_id: Option<u64>,
  },
}

impl MetaEvent {
  /// Commit timestamp of the metadata change.
  #[inline]
  pub const fn commit_ts(&self) -> u64 {
    match self {
      Self::Truncate { commit_ts, .. } | Self::Relation { commit_ts, .. } => *commit_ts,
    }
  }
}

/// One poll result: committed DML plus metadata changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChangeBatch {
  /// Data rows ordered by `(commit_ts, start_ts)`.
  pub event_li: Vec<CdcEvent>,
  /// Metadata changes sharing the same keyspace.
  pub meta_li: Vec<MetaEvent>,
  /// Resolved watermark that releases buffered events.
  pub resolved_ts: u64,
}

/// Position inside a logical row key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventKey<'a> {
  /// Physical table template.
  pub phys_table_id: i64,
  /// Mode A scope, or `None` for a Mode B dedicated table.
  pub scope_id: Option<u64>,
  /// Handle bytes after the scope datum.
  pub handle: &'a [u8],
}

/// Splits a logical CDC key into its table, scope and handle.
pub fn parse_event_key(key: &[u8]) -> Result<EventKey<'_>> {
  if key.first() != Some(&TABLE_PREFIX) {
    return Err(Error::Protocol(
      "event key does not start with a table".into(),
    ));
  }
  let raw_id = key
    .get(1..1 + 8)
    .ok_or_else(|| Error::Protocol("event key is shorter than a table id".into()))?;
  let phys_table_id = decode_i64(raw_id).map_err(|err| Error::Protocol(err.to_string()))?;
  if key.get(1 + 8..KEY_PREFIX_LEN) != Some(ROW_SEP.as_slice()) {
    return Err(Error::Protocol("event key has a bad row marker".into()));
  }
  let tail = key
    .get(KEY_PREFIX_LEN..)
    .ok_or_else(|| Error::Protocol("event key has no handle".into()))?;
  if tail.first() == Some(&SCOPE_TAG) {
    let raw_scope = tail
      .get(1..SCOPE_LEN)
      .ok_or_else(|| Error::Protocol("event key has a partial scope".into()))?;
    let scope_id = u64::from_be_bytes(
      raw_scope
        .try_into()
        .map_err(|_| Error::Protocol("event key has a bad scope".into()))?,
    );
    let handle = tail
      .get(SCOPE_LEN..)
      .ok_or_else(|| Error::Protocol("event key has no handle".into()))?;
    return Ok(EventKey {
      phys_table_id,
      scope_id: Some(scope_id),
      handle,
    });
  }
  Ok(EventKey {
    phys_table_id,
    scope_id: None,
    handle: tail,
  })
}

/// Storage and catalog operations the replication engine requires.
///
/// Every method is scoped to the keyspace and database of the owning session;
/// the implementation must enforce that scope rather than trusting the engine.
pub trait ReplBackend: Clone {
  /// Keyspace identifier used by the PD safe-point service name.
  fn keyspace_id(&self) -> u32;

  /// PD cluster identifier used to derive `IDENTIFY_SYSTEM.systemid`.
  fn cluster_id(&self) -> u64;

  /// Current TiKV timestamp, used as an exported snapshot position.
  fn current_tso(&self) -> u64;

  /// Current replication end position.
  fn current_lsn(&self) -> u64;

  /// Reads one catalog row.
  fn get(&self, key: &[u8]) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Writes one catalog row.
  fn put(&self, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>>;

  /// Writes `new` only when the row still equals `expected`.
  ///
  /// `expected == None` means "insert only if absent". Lease acquisition and
  /// status persistence use this compare-and-put so two workers can never both
  /// bump the same epoch.
  fn compare_and_put(
    &self,
    key: &[u8],
    expected: Option<&[u8]>,
    new: &[u8],
  ) -> impl Future<Output = Result<bool>>;

  /// Deletes one catalog row.
  fn delete(&self, key: &[u8]) -> impl Future<Output = Result<()>>;

  /// Polls the next ordered batch, or `None` to end the stream.
  ///
  /// A production feed blocks until a resolved update arrives and never returns
  /// `None` while idle; `None` is reserved for a finite replay (tests and
  /// offline export), because the publisher answers it by finishing the
  /// `CopyBoth` stream.
  ///
  /// A production implementation drives the shared `anydb_cdc` pipeline, which
  /// requests `extra_op_old_value` and `filter_loop = true`; it only has to
  /// merge `SYS_META_OBJ` / `SYS_DDL_JOB` invalidation into `meta_li`.
  fn poll(&mut self, checkpoint_ts: u64) -> impl Future<Output = Result<Option<ChangeBatch>>>;

  /// Reads a row value at `ts`, used by historical snapshot and diagnostic paths.
  ///
  /// The outbound publisher no longer recovers a cold `OldValue` here: the
  /// shared `engine/cdc` pipeline completes every mutation before the sink
  /// encodes it.
  fn read_at(&self, key: &[u8], ts: u64) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Resolves the table descriptor of one physical template and scope.
  fn table(
    &self,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> impl Future<Output = Result<Option<TableMeta>>>;

  /// Resolves the schema name advertised in `Relation`.
  fn schema_name(&self, schema_id: u64) -> impl Future<Output = Result<String>>;

  /// Publishes a PD API v2 service safe point.
  fn update_service_safe_point(
    &self,
    service_id: &[u8],
    safe_point: u64,
    ttl: i64,
  ) -> impl Future<Output = Result<()>>;

  /// Resolves publication names to table OIDs; `None` means every table.
  fn publication_oid_li(
    &self,
    name_li: &[String],
  ) -> impl Future<Output = Result<Option<Vec<u32>>>>;
}

/// Engine tuning shared by every replication stream of one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplConfig {
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Database owning the session.
  pub db_id: anydb_base::DatabaseId,
  /// Database name reported by `IDENTIFY_SYSTEM`.
  pub db_name: String,
  /// Stable worker identifier used by the slot lease.
  pub owner_id: u64,
  /// Slot lease duration in microseconds.
  pub lease_ttl_us: u64,
  /// Exported snapshot lifetime in microseconds.
  pub snapshot_ttl_us: u64,
  /// PD service safe point TTL in seconds.
  pub safe_point_ttl_s: i64,
  /// WAL timeline advertised to subscribers.
  pub timeline: u32,
  /// Maximum bytes buffered for one stream.
  pub max_buffer_len: usize,
}

/// 64 MiB ceiling required by the single-slot flow-control contract.
pub const MAX_SLOT_BUFFER_LEN: usize = 64 * 1024 * 1024;

impl ReplConfig {
  /// Builds a configuration with the standard 64 MiB buffer bound.
  #[must_use]
  pub fn new(tenant_id: TenantId, db_id: anydb_base::DatabaseId, db_name: &str) -> Self {
    Self {
      tenant_id,
      db_id,
      db_name: db_name.to_owned(),
      owner_id: 1,
      lease_ttl_us: 30_000_000,
      snapshot_ttl_us: 3_600_000_000,
      safe_point_ttl_s: 60,
      timeline: 1,
      max_buffer_len: MAX_SLOT_BUFFER_LEN,
    }
  }
}

/// Whether a table descriptor belongs to the configured session scope.
#[inline]
pub fn in_scope(meta: &TableMeta, tenant_id: TenantId, db_id: anydb_base::DatabaseId) -> bool {
  meta.tenant_id == tenant_id && meta.db_id == db_id
}
