//! Bounded chunk scanning over an owned virtual-dictionary snapshot.
//!
//! A listener renders `information_schema`, `mysql` and `performance_schema`
//! rows on demand. Copying every rendered row into one vector before the
//! executor sees it defeats that design, so a scan advances in bounded phases:
//! the static relation prefix once, then one batch of tables or stored programs
//! at a time. Each phase renders at most the rows of its batch, which keeps the
//! resident row set proportional to the batch rather than to the catalog.

use std::rc::Rc;

use anydb_base::{DatabaseId, PrivFlag, RoleId, TenantId};
use anydb_catalog::{DatabaseMeta, TableMeta};

use super::{
  DictCatalog, DictDatabase, DictGrant, DictProgram, DictRow, DictSession, DictUsage, DictUser,
  DictVar,
};
use crate::{
  INFORMATION_SCHEMA, Result,
  relation::{VirtualRelation, relation_by_id},
};

/// Tables rendered in one chunk.
const TABLE_BATCH_CNT: usize = 1;
/// Stored programs rendered in one chunk.
const PROGRAM_BATCH_CNT: usize = 16;

/// Owned metadata snapshot backing chunked virtual scans.
///
/// The snapshot is immutable after construction, so every cursor over it can
/// share the same `Rc` without copying descriptors.
#[derive(Debug, Clone, Default)]
pub struct DictSnapshot {
  /// Databases of every resident tenant.
  pub database_li: Vec<(TenantId, DatabaseMeta)>,
  /// Tables of every resident database.
  pub table_li: Vec<TableMeta>,
  /// Accounts of every resident tenant.
  pub user_li: Vec<DictUser>,
  /// Privilege grants of every resident tenant.
  pub grant_li: Vec<DictGrant>,
  /// Billing counters of the session database.
  pub usage_li: Vec<DictUsage>,
  /// Stored routines and triggers of every resident tenant.
  pub program_li: Vec<DictProgram>,
}

impl DictSnapshot {
  /// Binds one owned snapshot.
  #[must_use]
  pub const fn new(
    database_li: Vec<(TenantId, DatabaseMeta)>,
    table_li: Vec<TableMeta>,
    user_li: Vec<DictUser>,
    grant_li: Vec<DictGrant>,
    usage_li: Vec<DictUsage>,
    program_li: Vec<DictProgram>,
  ) -> Self {
    Self {
      database_li,
      table_li,
      user_li,
      grant_li,
      usage_li,
      program_li,
    }
  }

  /// Opens a chunk cursor over one relation.
  #[must_use]
  pub fn cursor(self: &Rc<Self>, session: DictScanSession, view_id: u32) -> Option<DictCursor> {
    let view = relation_by_id(view_id)?;
    let phase = if view.schema == INFORMATION_SCHEMA {
      match view.name {
        "tables" | "columns" => Phase::Static,
        "statistics" | "key_column_usage" | "table_constraints" | "partitions" => Phase::Table(0),
        "routines" | "triggers" | "parameters" => Phase::Program(0),
        _ => Phase::Single,
      }
    } else {
      Phase::Single
    };
    Some(DictCursor {
      snapshot: Rc::clone(self),
      session,
      view,
      phase,
    })
  }
}

/// Authenticated caller of one chunked virtual scan.
///
/// Unlike [`DictSession`] this owns its text so the cursor can outlive the
/// statement borrow that produced it.
#[derive(Debug, Clone, Default)]
pub struct DictScanSession {
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Current database identifier.
  pub db_id: DatabaseId,
  /// Current database name.
  pub db_name: String,
  /// Authenticated account name.
  pub user: String,
  /// Peer host.
  pub host: String,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Implicit privileges of the account on its own database.
  pub priv_flag: PrivFlag,
  /// Whether the caller may inspect every database of the tenant.
  pub is_admin: bool,
  /// Connection identifier.
  pub connection_id: u64,
  /// Session variables.
  pub var_li: Vec<DictVar>,
}

impl DictScanSession {
  /// Borrows this owned session as the renderer input.
  #[must_use]
  pub fn as_dict(&self) -> DictSession<'_> {
    DictSession {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      db_name: &self.db_name,
      user: &self.user,
      host: &self.host,
      role_id: self.role_id,
      priv_flag: self.priv_flag,
      is_admin: self.is_admin,
      connection_id: self.connection_id,
      var_li: &self.var_li,
    }
  }
}

/// Current phase of one chunk cursor.
enum Phase {
  /// Relation rows that do not depend on a table, rendered once.
  Static,
  /// Next table batch offset.
  Table(usize),
  /// Next stored-program batch offset.
  Program(usize),
  /// Whole relation rendered once because its row source is small.
  Single,
  /// No rows remain.
  Done,
}

/// Pull cursor over one virtual relation.
pub struct DictCursor {
  snapshot: Rc<DictSnapshot>,
  session: DictScanSession,
  view: &'static VirtualRelation,
  phase: Phase,
}

impl DictCursor {
  /// Renders the next bounded chunk, or `None` when the scan is exhausted.
  ///
  /// # Errors
  ///
  /// Returns [`crate::Error::UnknownView`] only if the relation was resolved
  /// with a schema the renderer does not serve.
  pub fn next_chunk(&mut self) -> Result<Option<Vec<DictRow>>> {
    loop {
      let rows = match self.phase {
        Phase::Done => return Ok(None),
        Phase::Single => {
          self.phase = Phase::Done;
          self.render(&self.snapshot.table_li, &self.snapshot.program_li)
        }
        Phase::Static => {
          self.phase = Phase::Table(0);
          self.render(&[], &[])
        }
        Phase::Table(start) => {
          let end = start
            .saturating_add(TABLE_BATCH_CNT)
            .min(self.snapshot.table_li.len());
          if start >= end {
            self.phase = Phase::Done;
            continue;
          }
          self.phase = Phase::Table(end);
          self.render_table_batch(&self.snapshot.table_li[start..end])
        }
        Phase::Program(start) => {
          let end = start
            .saturating_add(PROGRAM_BATCH_CNT)
            .min(self.snapshot.program_li.len());
          if start >= end {
            self.phase = Phase::Done;
            continue;
          }
          self.phase = Phase::Program(end);
          self.render(&[], &self.snapshot.program_li[start..end])
        }
      };
      if !rows.is_empty() {
        return Ok(Some(rows));
      }
    }
  }

  /// Renders the stored-object rows of one table batch.
  fn render_table_batch(&self, table_li: &[TableMeta]) -> Vec<DictRow> {
    let database_li: Vec<DictDatabase<'_>> = self
      .snapshot
      .database_li
      .iter()
      .map(|(tenant_id, meta)| DictDatabase::new(*tenant_id, meta))
      .collect();
    let session = self.session.as_dict();
    let catalog = DictCatalog::new(
      &database_li,
      table_li,
      &self.snapshot.user_li,
      &self.snapshot.grant_li,
      &self.snapshot.usage_li,
      &[],
    );
    catalog.render_table_batch(self.view, &session)
  }

  /// Renders one phase against the given table and program slices.
  fn render(&self, table_li: &[TableMeta], program_li: &[DictProgram]) -> Vec<DictRow> {
    let database_li: Vec<DictDatabase<'_>> = self
      .snapshot
      .database_li
      .iter()
      .map(|(tenant_id, meta)| DictDatabase::new(*tenant_id, meta))
      .collect();
    let session = self.session.as_dict();
    let catalog = DictCatalog::new(
      &database_li,
      table_li,
      &self.snapshot.user_li,
      &self.snapshot.grant_li,
      &self.snapshot.usage_li,
      program_li,
    );
    catalog.render(self.view, &session)
  }
}
