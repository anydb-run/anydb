//! Per-core sequence value state shared by `nextval` and implicit identity
//! allocation.
//!
//! A serial column owns one sequence (`<table>_<column>_seq`). Both the
//! explicit `nextval` call River uses for extended-protocol inserts and the
//! implicit auto-increment path of `INSERT`/`COPY` allocate from this state so
//! generated identifiers never collide.
//!
//! Counters live on the owning engine core. The mock engine runs one core, and
//! the embedded executor reaches the same state through `SysContext`, so the
//! synchronous `nextval` path and the DML path stay consistent.

use core::fmt;

use anydb_base::{DatabaseId, SchemaId, TenantId};
use ihash::HashMap;

/// One `(tenant, database, schema, sequence)` counter key.
type SequenceKey = (TenantId, DatabaseId, SchemaId, String);

/// Sequence counters owned by one engine core.
#[derive(Default)]
pub struct SequenceState {
  value_map: HashMap<SequenceKey, i64>,
}

impl fmt::Debug for SequenceState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SequenceState")
      .field("sequence_cnt", &self.value_map.len())
      .finish()
  }
}

impl SequenceState {
  /// Builds an empty state with no allocated values.
  pub fn new() -> Self {
    Self::default()
  }

  /// Advances one sequence by one and returns the new value.
  pub fn nextval(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> i64 {
    let key = (tenant_id, db_id, schema_id, name.to_owned());
    let value = self.value_map.entry(key).or_insert(0);
    *value = value.saturating_add(1);
    *value
  }
}
