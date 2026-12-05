//! Streaming virtual system table scanner.
//!
//! [`VirtualSysTableScan`] resolves an OID or `(relnamespace, relname)`
//! predicate to a single catalog point read before producing any row. Without
//! such a predicate it walks scopes one object at a time, emitting bounded
//! chunks, so memory stays constant while a schema with millions of tables is
//! enumerated.

use core::{cell::RefCell, fmt::Write as _, mem::replace};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, IndexId, OwnedDatum, RoleScope, SchemaId, SqlType, TenantId, TimeoutCeiling,
};
use anydb_catalog::{
  ConstraintKind, ConstraintMeta, EnumTypeMeta, GeneratedKind, IndexMeta, RoleMeta, TableMeta,
  oid_key,
};
use anydb_parser::PolicyCommand;
use anydb_pg_err::OidMap;
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use hio::sync::Notify;

use crate::{
  advisory::AdvisoryLockState,
  dict::{self, DictRowList, PROC_LI, type_by_oid},
  error::{Error, Result},
  oid::{DerivedOidMap, snapshot_oid_map},
  relation::{
    BillingKind, CatalogKind, DictKind, InfoKind, PG_CATALOG, RELATION_LI, RelKind, RelSource,
    RelationSpec, relation, relation_by_oid, relation_in,
  },
  source::{
    ExtensionMeta, MetaSource, RoutineMeta, SessionAuth, TriggerMeta, UsageBucket, UsageCounter,
    UsageSnapshot, schema_pg_oid,
  },
  usage,
  value::{Row, Value},
};

/// Session-local metadata the scanner needs beyond the catalog.
#[derive(Debug, Clone)]
pub struct SysContext {
  /// Immutable authenticated identity and its physical clamp.
  pub session: SessionAuth,
  /// Current wall clock in seconds since the Unix epoch.
  pub now_ts: i64,
  /// Backend process id.
  pub backend_pid: i32,
  /// Current GUC values.
  pub setting_li: Vec<(String, String)>,
  /// Metering counters.
  pub usage: UsageSnapshot,
  /// Advisory lock table of the owning engine core.
  pub advisory: Option<Rc<RefCell<AdvisoryLockState>>>,
  /// Sequence counters of the owning engine core.
  pub sequence: Option<Rc<RefCell<crate::SequenceState>>>,
  /// Contended advisory lock notifier stashed for the async executor.
  pub advisory_wait: Rc<RefCell<Option<Rc<Notify>>>>,
}

impl SysContext {
  /// Builds a context with the default settings a fresh session sees.
  pub fn new(session: SessionAuth, now_ts: i64, backend_pid: i32) -> Self {
    Self {
      session,
      now_ts,
      backend_pid,
      setting_li: vec![
        (String::from("server_version"), String::from("19.0")),
        (String::from("server_version_num"), String::from("190000")),
        (String::from("server_encoding"), String::from("UTF8")),
        (String::from("client_encoding"), String::from("UTF8")),
        (String::from("DateStyle"), String::from("ISO, MDY")),
        (String::from("TimeZone"), String::from("UTC")),
        (String::from("search_path"), String::from("public")),
        (
          String::from("standard_conforming_strings"),
          String::from("on"),
        ),
        (String::from("integer_datetimes"), String::from("on")),
        (String::from("max_identifier_length"), String::from("63")),
        (
          String::from("transaction_isolation"),
          String::from("read committed"),
        ),
        (
          String::from("default_transaction_isolation"),
          String::from("read committed"),
        ),
        (String::from("transaction_read_only"), String::from("off")),
        (
          String::from("default_transaction_read_only"),
          String::from("off"),
        ),
        (
          String::from("session_replication_role"),
          String::from("origin"),
        ),
        (String::from("max_connections"), String::from("100")),
        (String::from("application_name"), String::new()),
      ],
      usage: UsageSnapshot::default(),
      advisory: None,
      sequence: None,
      advisory_wait: Rc::new(RefCell::new(None)),
    }
  }

  /// Attaches the per-core advisory lock table.
  #[must_use]
  pub fn with_advisory(mut self, advisory: Rc<RefCell<AdvisoryLockState>>) -> Self {
    self.advisory = Some(advisory);
    self
  }

  /// Attaches the per-core sequence counters.
  #[must_use]
  pub fn with_sequence(mut self, sequence: Rc<RefCell<crate::SequenceState>>) -> Self {
    self.sequence = Some(sequence);
    self
  }

  /// Replaces the GUC list.
  pub fn with_setting_li(mut self, setting_li: Vec<(String, String)>) -> Self {
    self.setting_li = setting_li;
    self
  }

  /// Attaches metering counters.
  pub fn with_usage(mut self, usage: UsageSnapshot) -> Self {
    self.usage = usage;
    self
  }

  /// One visible `(tenant, database)` pair.
  pub(crate) fn scope_li<S: MetaSource>(&self, source: &S) -> Vec<(TenantId, DatabaseId)> {
    let clamp = self.session.clamp();
    let mut scope_li = Vec::new();
    match self.session.scope {
      RoleScope::ClusterSuperuser => {
        let mut tenant_index = 0;
        while let Some(tenant) = source.tenant_at(tenant_index) {
          let mut db_index = 0;
          while let Some(db) = source.database_at(tenant, db_index) {
            scope_li.push((tenant, db.db_id));
            db_index += 1;
          }
          tenant_index += 1;
        }
      }
      RoleScope::TenantAdmin => {
        let mut db_index = 0;
        while let Some(db) = source.database_at(self.session.tenant_id, db_index) {
          scope_li.push((self.session.tenant_id, db.db_id));
          db_index += 1;
        }
        if scope_li.is_empty() {
          scope_li.push((self.session.tenant_id, self.session.db_id));
        }
      }
      RoleScope::DatabaseScoped => {
        if clamp.admits(self.session.tenant_id, self.session.db_id) {
          scope_li.push((self.session.tenant_id, self.session.db_id));
        }
      }
    }
    scope_li
  }
}

/// Predicate facts pushed into the scanner before any row is produced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Lookup {
  /// `WHERE oid = $1`.
  pub oid: Option<u32>,
  /// `WHERE attrelid = $1`.
  pub attrelid: Option<u32>,
  /// `WHERE relname = $1`.
  pub relname: Option<String>,
  /// `WHERE relnamespace = $1`.
  pub relnamespace: Option<u32>,
}

impl Lookup {
  /// No predicate pushed down.
  pub const fn none() -> Self {
    Self {
      oid: None,
      attrelid: None,
      relname: None,
      relnamespace: None,
    }
  }

  /// `WHERE oid = oid`.
  pub const fn by_oid(oid: u32) -> Self {
    let mut lookup = Self::none();
    lookup.oid = Some(oid);
    lookup
  }

  /// `WHERE attrelid = attrelid`.
  pub const fn by_attrelid(attrelid: u32) -> Self {
    let mut lookup = Self::none();
    lookup.attrelid = Some(attrelid);
    lookup
  }

  /// `WHERE relname = name AND relnamespace = oid`.
  pub fn by_name(name: impl Into<String>, relnamespace: u32) -> Self {
    Self {
      oid: None,
      attrelid: None,
      relname: Some(name.into()),
      relnamespace: Some(relnamespace),
    }
  }

  /// Whether this lookup can resolve one object without enumeration.
  pub const fn is_point(&self) -> bool {
    self.oid.is_some()
      || self.attrelid.is_some()
      || (self.relname.is_some() && self.relnamespace.is_some())
  }

  /// Physical `SYS_META_OID` key that the point lookup must read.
  pub fn sys_meta_oid_key(&self, tenant: TenantId, db: DatabaseId) -> Option<Vec<u8>> {
    self
      .oid
      .or(self.attrelid)
      .map(|oid| oid_key(tenant.get(), db.get(), oid))
  }
}

/// Predicate expression the binder can hand to the scanner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SysPredicate {
  /// Always true.
  True,
  /// `oid = value`.
  OidEq(u32),
  /// `attrelid = value`.
  AttrelidEq(u32),
  /// `relname = name`.
  RelnameEq(String),
  /// `relnamespace = oid`.
  RelnamespaceEq(u32),
  /// Conjunction.
  And(Vec<SysPredicate>),
  /// Disjunction; never used for point pruning by itself.
  Or(Vec<SysPredicate>),
}

impl SysPredicate {
  /// Extracts the facts a scan may use for point pruning.
  pub fn lookup(&self) -> Lookup {
    let mut lookup = Lookup::none();
    self.accumulate(&mut lookup);
    lookup
  }

  fn accumulate(&self, lookup: &mut Lookup) {
    match self {
      Self::True | Self::Or(_) => {}
      Self::OidEq(oid) => lookup.oid = Some(*oid),
      Self::AttrelidEq(oid) => lookup.attrelid = Some(*oid),
      Self::RelnameEq(name) => lookup.relname = Some(name.clone()),
      Self::RelnamespaceEq(oid) => lookup.relnamespace = Some(*oid),
      Self::And(item_li) => {
        for item in item_li {
          item.accumulate(lookup);
        }
      }
    }
  }
}

/// One resolved `(tenant, database)` scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Scope {
  tenant: TenantId,
  db: DatabaseId,
}

/// Cursor over one relation.
#[derive(Debug, Clone)]
enum State {
  /// Pre-materialized small row set (point lookups and single-row views).
  Buffer { row_li: Vec<Row>, next: usize },
  /// Static dictionary slice.
  Dict { row_li: DictRowList, index: usize },
  /// `pg_database`.
  Database {
    tenant_index: usize,
    db_index: usize,
  },
  /// Schema enumeration.
  Schema { scope: usize, index: usize },
  /// Table enumeration with an inner row index.
  Table {
    kind: CatalogKind,
    scope: usize,
    index: usize,
    table: Option<TableSnapshot>,
    inner: usize,
  },
  /// View enumeration.
  View {
    kind: CatalogKind,
    scope: usize,
    index: usize,
  },
  /// Sequence enumeration.
  Sequence {
    kind: CatalogKind,
    scope: usize,
    index: usize,
  },
  /// `information_schema` table enumeration.
  Info {
    kind: InfoKind,
    scope: usize,
    index: usize,
    table: Option<TableSnapshot>,
    inner: usize,
  },
  /// `information_schema.schemata`.
  InfoSchema { scope: usize, index: usize },
  /// `information_schema.views`.
  InfoView { scope: usize, index: usize },
  /// Settings view enumeration.
  Setting { index: usize },
  /// `pg_stat_database` enumeration, one row per visible database.
  StatDatabase { scope: usize },
  /// Nothing to emit.
  Done,
}

impl State {
  /// Rewrites the scope cursor of a per-scope state.
  fn with_scope(self, scope: usize) -> Self {
    match self {
      Self::Schema { index, .. } => Self::Schema { scope, index },
      Self::View { kind, index, .. } => Self::View { kind, scope, index },
      Self::Sequence { kind, index, .. } => Self::Sequence { kind, scope, index },
      Self::InfoSchema { index, .. } => Self::InfoSchema { scope, index },
      Self::InfoView { index, .. } => Self::InfoView { scope, index },
      Self::Table {
        kind,
        index,
        table,
        inner,
        ..
      } => Self::Table {
        kind,
        scope,
        index,
        table,
        inner,
      },
      Self::Info {
        kind,
        index,
        table,
        inner,
        ..
      } => Self::Info {
        kind,
        scope,
        index,
        table,
        inner,
      },
      other => other,
    }
  }
}

/// Streaming scan over one virtual relation.
pub struct VirtualSysTableScan<'s, S: MetaSource> {
  source: &'s S,
  ctx: &'s SysContext,
  spec: &'static RelationSpec,
  scope_li: Vec<Scope>,
  lookup: Lookup,
  state: State,
  point: bool,
  oid_map: DerivedOidMap,
}

impl<'s, S: MetaSource> VirtualSysTableScan<'s, S> {
  /// Builds a scan for `spec`.
  pub fn new(
    spec: &'static RelationSpec,
    source: &'s S,
    ctx: &'s SysContext,
    lookup: Lookup,
  ) -> Self {
    // `information_schema` reflects one database, like PostgreSQL; catalog
    // and billing views follow the full session clamp.
    let scope_li = if matches!(spec.source, RelSource::Information(_)) {
      let scope = Scope {
        tenant: ctx.session.tenant_id,
        db: ctx.session.db_id,
      };
      if ctx.session.admits(scope.tenant, scope.db) {
        vec![scope]
      } else {
        Vec::new()
      }
    } else {
      ctx
        .scope_li(source)
        .into_iter()
        .map(|(tenant, db)| Scope { tenant, db })
        .collect::<Vec<Scope>>()
    };
    let point = lookup.is_point();
    let state = resolve_state(spec, source, ctx, &scope_li, &lookup);
    let oid_map = match spec.source {
      RelSource::Catalog(kind) if needs_derived_oid(kind) => snapshot_oid_map(source, ctx),
      _ => DerivedOidMap::default(),
    };
    Self {
      source,
      ctx,
      spec,
      scope_li,
      lookup,
      state,
      point,
      oid_map,
    }
  }

  /// Builds a scan by schema and relation name.
  pub fn for_relation(
    schema: &str,
    name: &str,
    source: &'s S,
    ctx: &'s SysContext,
    lookup: Lookup,
  ) -> Result<Self> {
    let spec = relation_in(schema, name)
      .or_else(|| {
        if schema.eq_ignore_ascii_case("public") || schema.is_empty() {
          relation(name)
        } else {
          None
        }
      })
      .ok_or_else(|| Error::UnknownRelation(String::from(name)))?;
    Ok(Self::new(spec, source, ctx, lookup))
  }

  /// Scanned relation.
  pub const fn spec(&self) -> &'static RelationSpec {
    self.spec
  }

  /// Facts that were pushed into the scan.
  pub const fn lookup(&self) -> &Lookup {
    &self.lookup
  }

  /// Whether this scan resolved a single object without enumeration.
  pub const fn is_point_lookup(&self) -> bool {
    self.point
  }

  /// Yields the next row, performing at most one point read.
  pub fn next_row(&mut self) -> Option<Row> {
    loop {
      let state = replace(&mut self.state, State::Done);
      let (row, next_state) = match state {
        State::Done => (None, State::Done),
        State::Buffer { row_li, next } => {
          let row = row_li.get(next).cloned();
          let next = next + 1;
          let state = if next < row_li.len() {
            State::Buffer { row_li, next }
          } else {
            State::Done
          };
          (row, state)
        }
        State::Dict { row_li, index } => {
          let row = dict_row(row_li, index);
          let state = if row.is_some() {
            State::Dict {
              row_li,
              index: index + 1,
            }
          } else {
            State::Done
          };
          (row, state)
        }
        State::Setting { index } => {
          let row = self
            .ctx
            .setting_li
            .get(index)
            .map(|(name, value)| setting_row(name, value));
          let next = index + 1;
          let state = if next < self.ctx.setting_li.len() {
            State::Setting { index: next }
          } else {
            State::Done
          };
          (row, state)
        }
        State::Database {
          tenant_index,
          db_index,
        } => {
          let tenant = self
            .source
            .tenant_at(tenant_index)
            .or(if tenant_index == 0 {
              Some(self.ctx.session.tenant_id)
            } else {
              None
            });
          let tenant = tenant?;
          match self.source.database_at(tenant, db_index) {
            Some(db) => {
              // `pg_database` names every database in the caller's tenant even
              // when the role is database-scoped; the clamp protects row data,
              // not the catalog listing PostgreSQL exposes to all roles.
              let tenant_visible = match self.ctx.session.scope {
                RoleScope::ClusterSuperuser => true,
                RoleScope::TenantAdmin | RoleScope::DatabaseScoped => {
                  tenant == self.ctx.session.tenant_id
                }
              };
              let row = tenant_visible.then(|| {
                database_row(
                  self.source,
                  Scope {
                    tenant,
                    db: db.db_id,
                  },
                  &db,
                )
              });
              (
                row,
                State::Database {
                  tenant_index,
                  db_index: db_index + 1,
                },
              )
            }
            None => {
              let next_tenant = tenant_index + 1;
              if self.source.tenant_at(next_tenant).is_none() {
                (None, State::Done)
              } else {
                (
                  None,
                  State::Database {
                    tenant_index: next_tenant,
                    db_index: 0,
                  },
                )
              }
            }
          }
        }
        State::Schema { scope, index } => {
          let pos = self.scope_li.get(scope).copied()?;
          match self.source.schema_at(pos.tenant, pos.db, index) {
            Some(schema) => (
              Some(namespace_row(self.source, pos, &schema)),
              State::Schema {
                scope,
                index: index + 1,
              },
            ),
            None => self.advance_scope(scope, State::Schema { scope, index: 0 }),
          }
        }
        State::Table {
          kind,
          scope,
          index,
          table,
          inner,
        } => self.step_table(kind, scope, index, table, inner),
        State::View { kind, scope, index } => {
          let pos = self.scope_li.get(scope).copied()?;
          match self.source.view_at(pos.tenant, pos.db, index) {
            Some(view) => (
              Some(self.view_row(kind, pos, &view)),
              State::View {
                kind,
                scope,
                index: index + 1,
              },
            ),
            None => self.advance_scope(
              scope,
              State::View {
                kind,
                scope,
                index: 0,
              },
            ),
          }
        }
        State::Sequence { kind, scope, index } => {
          let pos = self.scope_li.get(scope).copied()?;
          match self.source.sequence_at(pos.tenant, pos.db, index) {
            Some(sequence) => (
              Some(self.sequence_row(kind, pos, &sequence, index, &self.oid_map)),
              State::Sequence {
                kind,
                scope,
                index: index + 1,
              },
            ),
            None => self.advance_scope(
              scope,
              State::Sequence {
                kind,
                scope,
                index: 0,
              },
            ),
          }
        }
        State::Info {
          kind,
          scope,
          index,
          table,
          inner,
        } => self.step_info(kind, scope, index, table, inner),
        State::InfoSchema { scope, index } => {
          let pos = self.scope_li.get(scope).copied()?;
          match self.source.schema_at(pos.tenant, pos.db, index) {
            Some(schema) => (
              Some(vec![
                Value::text(self.ctx.session.db_name.clone()),
                Value::text(schema.name.as_str()),
                Value::text(self.ctx.session.user_name.clone()),
                Value::NULL,
                Value::NULL,
                Value::NULL,
                Value::NULL,
              ]),
              State::InfoSchema {
                scope,
                index: index + 1,
              },
            ),
            None => self.advance_scope(scope, State::InfoSchema { scope, index: 0 }),
          }
        }
        State::InfoView { scope, index } => {
          let pos = self.scope_li.get(scope).copied()?;
          match self.source.view_at(pos.tenant, pos.db, index) {
            Some(view) => {
              let schema = self.schema_name(pos, view.schema_id);
              (
                Some(vec![
                  Value::text(self.ctx.session.db_name.clone()),
                  Value::text(schema),
                  Value::text(view.name.as_str()),
                  Value::text(
                    self
                      .source
                      .view_definition(pos.tenant, pos.db, view.view_id)
                      .unwrap_or_default(),
                  ),
                  Value::text("NONE"),
                  Value::text("YES"),
                  Value::text("YES"),
                  Value::text("NO"),
                  Value::text("NO"),
                  Value::text("NO"),
                ]),
                State::InfoView {
                  scope,
                  index: index + 1,
                },
              )
            }
            None => self.advance_scope(scope, State::InfoView { scope, index: 0 }),
          }
        }
        State::StatDatabase { scope } => {
          let pos = self.scope_li.get(scope).copied()?;
          let counter = self
            .ctx
            .usage
            .current_for(&self.ctx.session, pos.tenant, pos.db);
          (
            Some(stat_database_row(self, pos, &counter)),
            State::StatDatabase { scope: scope + 1 },
          )
        }
      };
      let finished = row.is_none() && matches!(next_state, State::Done);
      let beyond = match &next_state {
        State::StatDatabase { scope } => *scope >= self.scope_li.len(),
        _ => false,
      };
      self.state = if beyond { State::Done } else { next_state };
      if let Some(row) = row {
        return Some(row);
      }
      if finished {
        return None;
      }
    }
  }

  fn advance_scope(&self, scope: usize, reset: State) -> (Option<Row>, State) {
    if scope + 1 < self.scope_li.len() {
      (None, reset.with_scope(scope + 1))
    } else {
      (None, State::Done)
    }
  }

  fn step_table(
    &self,
    kind: CatalogKind,
    scope: usize,
    index: usize,
    table: Option<TableSnapshot>,
    inner: usize,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    let Some(table) = table else {
      return match self.source.table_at(pos.tenant, pos.db, index) {
        Some(table) => (
          None,
          State::Table {
            kind,
            scope,
            index,
            table: Some(table),
            inner: 0,
          },
        ),
        None => {
          if scope + 1 < self.scope_li.len() {
            (
              None,
              State::Table {
                kind,
                scope: scope + 1,
                index: 0,
                table: None,
                inner: 0,
              },
            )
          } else {
            (None, State::Done)
          }
        }
      };
    };
    match table_row(self, kind, pos, &table, inner) {
      Some((row, next_inner)) => (
        Some(row),
        State::Table {
          kind,
          scope,
          index,
          table: Some(table),
          inner: next_inner,
        },
      ),
      None => (
        None,
        State::Table {
          kind,
          scope,
          index: index + 1,
          table: None,
          inner: 0,
        },
      ),
    }
  }

  fn step_info(
    &self,
    kind: InfoKind,
    scope: usize,
    index: usize,
    table: Option<TableSnapshot>,
    inner: usize,
  ) -> (Option<Row>, State) {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return (None, State::Done);
    };
    let Some(table) = table else {
      return match self.source.table_at(pos.tenant, pos.db, index) {
        Some(table) => (
          None,
          State::Info {
            kind,
            scope,
            index,
            table: Some(table),
            inner: 0,
          },
        ),
        None => {
          if scope + 1 < self.scope_li.len() {
            (
              None,
              State::Info {
                kind,
                scope: scope + 1,
                index: 0,
                table: None,
                inner: 0,
              },
            )
          } else {
            (None, State::Done)
          }
        }
      };
    };
    match info_table_row(self, kind, pos, &table, inner) {
      Some((row, next_inner)) => (
        Some(row),
        State::Info {
          kind,
          scope,
          index,
          table: Some(table),
          inner: next_inner,
        },
      ),
      None => (
        None,
        State::Info {
          kind,
          scope,
          index: index + 1,
          table: None,
          inner: 0,
        },
      ),
    }
  }

  /// Yields up to `chunk_size` rows.
  pub fn next_chunk(&mut self, chunk_size: usize) -> Option<Vec<Row>> {
    let cap = chunk_size.max(1);
    let mut chunk = Vec::with_capacity(cap);
    while chunk.len() < cap {
      match self.next_row() {
        Some(row) => chunk.push(row),
        None => break,
      }
    }
    if chunk.is_empty() { None } else { Some(chunk) }
  }

  /// Materializes the whole scan; intended for tests and small snapshots.
  pub fn collect(&mut self) -> Vec<Row> {
    let mut row_li = Vec::new();
    while let Some(row) = self.next_row() {
      row_li.push(row);
    }
    row_li
  }

  fn schema_name(&self, scope: Scope, schema_id: SchemaId) -> String {
    schema_name_for(self.source, scope, schema_id)
  }

  fn view_row(&self, kind: CatalogKind, scope: Scope, view: &ViewMeta) -> Row {
    view_row_for(kind, self.source, self.ctx, scope, view)
  }

  fn sequence_row(
    &self,
    kind: CatalogKind,
    scope: Scope,
    sequence: &SequenceMeta,
    index: usize,
    oid_map: &DerivedOidMap,
  ) -> Row {
    let oid = sequence_oid(sequence, scope, index, oid_map);
    sequence_row_for(kind, self.source, self.ctx, scope, sequence, oid)
  }
}

/// Builds every billing row the caller is allowed to see.
///
/// The tenant view collapses every visible database of one tenant into a
/// single aggregate row; the per-database and bucket views emit one row per
/// visible scope or bucket.
fn billing_row_li<S: MetaSource>(
  kind: BillingKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  match kind {
    BillingKind::TenantUsage => {
      let mut row_li = Vec::new();
      let mut seen_tenant_li: Vec<TenantId> = Vec::new();
      for scope in scope_li {
        if !ctx.session.admits(scope.tenant, scope.db) || seen_tenant_li.contains(&scope.tenant) {
          continue;
        }
        seen_tenant_li.push(scope.tenant);
        row_li.push(tenant_usage_row(source, ctx, scope.tenant, scope_li));
      }
      row_li
    }
    BillingKind::DatabaseUsage => scope_li
      .iter()
      .filter(|scope| ctx.session.admits(scope.tenant, scope.db))
      .map(|scope| database_usage_row(source, ctx, *scope))
      .collect(),
    BillingKind::UsageHourly => {
      let mut row_li = Vec::new();
      for scope in scope_li {
        if !ctx.session.admits(scope.tenant, scope.db) {
          continue;
        }
        let counter = ctx.usage.current_for(&ctx.session, scope.tenant, scope.db);
        let mut emitted = false;
        for bucket in ctx
          .usage
          .bucket_li_for(&ctx.session, scope.tenant, scope.db, None)
        {
          emitted = true;
          row_li.push(hourly_row(bucket));
        }
        if !emitted {
          row_li.push(billing_fallback_row(ctx, *scope, &counter, true));
        }
      }
      row_li
    }
    BillingKind::UsageDaily => {
      let mut row_li = Vec::new();
      for scope in scope_li {
        if !ctx.session.admits(scope.tenant, scope.db) {
          continue;
        }
        let counter = ctx.usage.current_for(&ctx.session, scope.tenant, scope.db);
        let mut day_bucket_li: Vec<UsageBucket> = Vec::new();
        for bucket in ctx
          .usage
          .bucket_li_for(&ctx.session, scope.tenant, scope.db, None)
        {
          let day = bucket.bucket_start.div_euclid(86_400) * 86_400;
          if let Some(acc) = day_bucket_li.iter_mut().find(|acc| acc.bucket_start == day) {
            accumulate_bucket(acc, bucket);
          } else {
            let mut acc = bucket.clone();
            acc.bucket_start = day;
            day_bucket_li.push(acc);
          }
        }
        if day_bucket_li.is_empty() {
          row_li.push(billing_fallback_row(ctx, *scope, &counter, false));
        } else {
          for bucket in &day_bucket_li {
            row_li.push(daily_row(bucket));
          }
        }
      }
      row_li
    }
    BillingKind::Current => scope_li
      .iter()
      .filter(|scope| ctx.session.admits(scope.tenant, scope.db))
      .map(|scope| current_row(ctx, *scope))
      .collect(),
  }
}

/// Aggregates every visible database of `tenant` into one usage row.
fn tenant_usage_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  tenant: TenantId,
  scope_li: &[Scope],
) -> Row {
  let now_ts = ctx.now_ts;
  let period_start = period_start_ts(now_ts);
  let mut db_cnt = 0_i64;
  let mut table_cnt = 0_u64;
  let mut storage_byte = 0_u64;
  let mut index_byte = 0_u64;
  let mut byte_sec = 0_u128;
  let mut cpu_ms = 0.0_f64;
  let mut active_ms = 0_u64;
  let mut query_cnt = 0_u64;
  let mut txn_commit_cnt = 0_u64;
  let mut txn_rollback_cnt = 0_u64;
  let mut row_read_cnt = 0_u64;
  let mut row_write_cnt = 0_u64;
  let mut kv_read_byte = 0_u64;
  let mut kv_write_byte = 0_u64;
  for scope in scope_li {
    if scope.tenant != tenant || !ctx.session.admits(scope.tenant, scope.db) {
      continue;
    }
    let counter = ctx.usage.current_for(&ctx.session, scope.tenant, scope.db);
    db_cnt += 1;
    table_cnt = table_cnt.saturating_add(table_count(source, scope.tenant, scope.db));
    storage_byte = storage_byte.saturating_add(counter.storage_byte);
    index_byte = index_byte.saturating_add(counter.index_byte);
    byte_sec = byte_sec.saturating_add(counter.carried_byte_sec(now_ts));
    cpu_ms += counter.cpu_ms;
    active_ms = active_ms.saturating_add(counter.active_ms);
    query_cnt = query_cnt.saturating_add(counter.query_cnt);
    txn_commit_cnt = txn_commit_cnt.saturating_add(counter.txn_commit_cnt);
    txn_rollback_cnt = txn_rollback_cnt.saturating_add(counter.txn_rollback_cnt);
    row_read_cnt = row_read_cnt.saturating_add(counter.row_read_cnt);
    row_write_cnt = row_write_cnt.saturating_add(counter.row_write_cnt);
    kv_read_byte = kv_read_byte.saturating_add(counter.kv_read_byte);
    kv_write_byte = kv_write_byte.saturating_add(counter.kv_write_byte);
  }
  vec![
    Value::int(tenant.get() as i64),
    Value::text(tenant_name(source, &ctx.session, tenant)),
    Value::int(db_cnt),
    Value::int(table_cnt as i64),
    Value::int(0),
    Value::int(storage_byte as i64),
    Value::int(index_byte as i64),
    Value::numeric_u128(byte_sec),
    Value::Float(cpu_ms),
    Value::Float(usage::cpu_hour(cpu_ms)),
    Value::int(active_ms as i64),
    Value::int(query_cnt as i64),
    Value::int(txn_commit_cnt as i64),
    Value::int(txn_rollback_cnt as i64),
    Value::int(row_read_cnt as i64),
    Value::int(row_write_cnt as i64),
    Value::int(kv_read_byte as i64),
    Value::int(kv_write_byte as i64),
    Value::int(period_start),
    Value::int(now_ts),
  ]
}

/// Builds one per-database usage row with that database's own name.
fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx.usage.current_for(&ctx.session, scope.tenant, scope.db);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    Value::int(scope.tenant.get() as i64),
    Value::int(scope.db.get() as i64),
    Value::text(database_name(source, &ctx.session, scope)),
    Value::int(table_count(source, scope.tenant, scope.db) as i64),
    Value::int(0),
    Value::int(counter.storage_byte as i64),
    Value::int(counter.index_byte as i64),
    Value::numeric_u128(byte_sec),
    Value::Float(counter.cpu_ms),
    Value::Float(usage::cpu_hour(counter.cpu_ms)),
    Value::int(counter.active_ms as i64),
    Value::int(counter.query_cnt as i64),
    Value::int(counter.txn_commit_cnt as i64),
    Value::int(counter.txn_rollback_cnt as i64),
    Value::int(counter.kv_read_byte as i64),
    Value::int(counter.kv_write_byte as i64),
    Value::int(period_start_ts(ctx.now_ts)),
    Value::int(ctx.now_ts),
  ]
}

/// Builds one current-billing row using the lazy carry-forward byte-seconds.
fn current_row(ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx.usage.current_for(&ctx.session, scope.tenant, scope.db);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    Value::int(scope.tenant.get() as i64),
    Value::int(scope.db.get() as i64),
    Value::int(period_start_ts(ctx.now_ts)),
    Value::int(counter.storage_byte as i64),
    Value::int(counter.index_byte as i64),
    Value::Float(byte_sec as f64 / usage::BYTE_SEC_PER_GB_MONTH),
    Value::Float(byte_sec as f64 / usage::BYTE_SEC_PER_GIB_MONTH),
    Value::Float(counter.cpu_ms),
    Value::Float(usage::cpu_hour(counter.cpu_ms)),
    Value::int(counter.row_write_cnt as i64),
    Value::int(counter.query_cnt as i64),
  ]
}

fn hourly_row(bucket: &UsageBucket) -> Row {
  vec![
    Value::int(bucket.tenant_id.get() as i64),
    Value::int(bucket.db_id.get() as i64),
    Value::int(bucket.bucket_start),
    Value::numeric_u128(bucket.storage_byte_sec),
    Value::Float(bucket.cpu_ms),
    Value::Float(usage::cpu_hour(bucket.cpu_ms)),
    Value::int(bucket.row_read_cnt as i64),
    Value::int(bucket.row_write_cnt as i64),
    Value::int(bucket.kv_read_byte as i64),
    Value::int(bucket.kv_write_byte as i64),
    Value::int(bucket.query_cnt as i64),
    Value::int(bucket.txn_commit_cnt as i64),
    Value::int(bucket.txn_rollback_cnt as i64),
  ]
}

fn daily_row(bucket: &UsageBucket) -> Row {
  vec![
    Value::int(bucket.tenant_id.get() as i64),
    Value::int(bucket.db_id.get() as i64),
    Value::int(bucket.bucket_start),
    Value::numeric_u128(bucket.storage_byte_sec),
    Value::Float(bucket.cpu_ms),
    Value::Float(usage::cpu_hour(bucket.cpu_ms)),
    Value::int(bucket.row_read_cnt as i64),
    Value::int(bucket.row_write_cnt as i64),
    Value::int(bucket.kv_read_byte as i64),
    Value::int(bucket.kv_write_byte as i64),
    Value::int(bucket.query_cnt as i64),
    Value::int(bucket.txn_commit_cnt as i64),
    Value::int(bucket.txn_rollback_cnt as i64),
  ]
}

/// Emits the current counter once no historical bucket is available.
fn billing_fallback_row(
  ctx: &SysContext,
  scope: Scope,
  counter: &UsageCounter,
  hourly: bool,
) -> Row {
  vec![
    Value::int(scope.tenant.get() as i64),
    Value::int(scope.db.get() as i64),
    Value::int(if hourly {
      ctx.now_ts.div_euclid(3_600) * 3_600
    } else {
      ctx.now_ts.div_euclid(86_400) * 86_400
    }),
    Value::numeric_u128(counter.carried_byte_sec(ctx.now_ts)),
    Value::Float(counter.cpu_ms),
    Value::Float(usage::cpu_hour(counter.cpu_ms)),
    Value::int(counter.row_read_cnt as i64),
    Value::int(counter.row_write_cnt as i64),
    Value::int(counter.kv_read_byte as i64),
    Value::int(counter.kv_write_byte as i64),
    Value::int(counter.query_cnt as i64),
    Value::int(counter.txn_commit_cnt as i64),
    Value::int(counter.txn_rollback_cnt as i64),
  ]
}

fn accumulate_bucket(acc: &mut UsageBucket, bucket: &UsageBucket) {
  acc.storage_byte_sec = acc.storage_byte_sec.saturating_add(bucket.storage_byte_sec);
  acc.cpu_ms += bucket.cpu_ms;
  acc.row_read_cnt = acc.row_read_cnt.saturating_add(bucket.row_read_cnt);
  acc.row_write_cnt = acc.row_write_cnt.saturating_add(bucket.row_write_cnt);
  acc.kv_read_byte = acc.kv_read_byte.saturating_add(bucket.kv_read_byte);
  acc.kv_write_byte = acc.kv_write_byte.saturating_add(bucket.kv_write_byte);
  acc.query_cnt = acc.query_cnt.saturating_add(bucket.query_cnt);
  acc.txn_commit_cnt = acc.txn_commit_cnt.saturating_add(bucket.txn_commit_cnt);
  acc.txn_rollback_cnt = acc.txn_rollback_cnt.saturating_add(bucket.txn_rollback_cnt);
}

fn database_name<S: MetaSource>(source: &S, session: &SessionAuth, scope: Scope) -> String {
  database_meta(source, scope).map_or_else(
    || fallback_database_name(session, scope),
    |db| db.name.to_string(),
  )
}

fn database_oid<S: MetaSource>(source: &S, scope: Scope) -> u32 {
  database_meta(source, scope).map_or(scope.db.get() as u32, |db| db.pg_oid)
}

fn database_meta<S: MetaSource>(source: &S, scope: Scope) -> Option<anydb_catalog::DatabaseMeta> {
  let mut index = 0;
  while let Some(db) = source.database_at(scope.tenant, index) {
    if db.db_id == scope.db {
      return Some(db);
    }
    index += 1;
  }
  None
}

fn fallback_database_name(session: &SessionAuth, scope: Scope) -> String {
  if scope.tenant == session.tenant_id && scope.db == session.db_id {
    session.db_name.clone()
  } else {
    scope.db.get().to_string()
  }
}

fn tenant_name<S: MetaSource>(source: &S, session: &SessionAuth, tenant: TenantId) -> String {
  source.tenant_name(tenant).unwrap_or_else(|| {
    if tenant == session.tenant_id {
      session.tenant_name.clone()
    } else {
      tenant.get().to_string()
    }
  })
}

/// Returns the first month-to-date boundary in seconds.
fn period_start_ts(now_ts: i64) -> i64 {
  let day = now_ts.div_euclid(86_400);
  day
    .saturating_mul(86_400)
    .saturating_sub(day.rem_euclid(30) * 86_400)
}

fn table_count<S: MetaSource>(source: &S, tenant: TenantId, db: DatabaseId) -> u64 {
  let mut count = 0_u64;
  while source.table_at(tenant, db, count as usize).is_some() {
    count = count.saturating_add(1);
    if count > 1_000_000 {
      break;
    }
  }
  count
}

fn resolve_state<S: MetaSource>(
  spec: &'static RelationSpec,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> State {
  let first_scope = scope_li.first().copied().unwrap_or(Scope {
    tenant: ctx.session.tenant_id,
    db: ctx.session.db_id,
  });
  match spec.source {
    RelSource::Dictionary(kind) => {
      if kind == DictKind::Type {
        let mut row_li = static_type_row_li();
        row_li.extend(enum_type_row_li(source, scope_li));
        if let Some(oid) = lookup.oid {
          row_li
            .retain(|row| matches!(row.first(), Some(Value::Int(val)) if *val == i64::from(oid)));
        }
        return State::Buffer { row_li, next: 0 };
      }
      if kind == DictKind::Proc {
        let mut row_li: Vec<Row> = PROC_LI.iter().map(proc_row).collect();
        row_li.extend(source.routine_li().iter().map(routine_row));
        if let Some(oid) = lookup.oid {
          row_li
            .retain(|row| matches!(row.first(), Some(Value::Int(val)) if *val == i64::from(oid)));
        }
        return State::Buffer { row_li, next: 0 };
      }
      let row_li = dict::dict_row_li(kind);
      match lookup.oid {
        Some(oid) => match row_li.index_of(oid) {
          Some(index) => match dict_row(row_li, index) {
            Some(row) => State::Buffer {
              row_li: vec![row],
              next: 0,
            },
            None => State::Done,
          },
          None => State::Done,
        },
        None => State::Dict { row_li, index: 0 },
      }
    }
    RelSource::Catalog(CatalogKind::DbRoleSetting) => State::Buffer {
      row_li: db_role_setting_row_li(source, ctx, scope_li),
      next: 0,
    },
    RelSource::Catalog(kind)
      if matches!(
        kind,
        CatalogKind::Role | CatalogKind::AuthId | CatalogKind::AuthMember
      ) =>
    {
      State::Buffer {
        row_li: role_row_li(kind, spec.name, ctx, lookup, source, scope_li),
        next: 0,
      }
    }
    RelSource::Catalog(kind) => resolve_catalog_state(kind, source, ctx, scope_li, lookup),
    RelSource::Information(kind) => match kind {
      InfoKind::Schema => State::InfoSchema { scope: 0, index: 0 },
      InfoKind::View => State::InfoView { scope: 0, index: 0 },
      InfoKind::Trigger => State::Buffer {
        row_li: info_trigger_row_li(source, ctx, scope_li),
        next: 0,
      },
      InfoKind::Sequence => State::Buffer {
        row_li: info_sequence_row_li(source, ctx, scope_li),
        next: 0,
      },
      InfoKind::Routine | InfoKind::Parameter | InfoKind::RoleTableGrant => State::Buffer {
        row_li: info_static_row_li(kind, source, ctx, first_scope),
        next: 0,
      },
      _ => State::Info {
        kind,
        scope: 0,
        index: 0,
        table: None,
        inner: 0,
      },
    },
    RelSource::Billing(kind) => State::Buffer {
      row_li: billing_row_li(kind, source, ctx, scope_li),
      next: 0,
    },
  }
}

/// Resolves a catalog point lookup across every visible scope.
fn resolve_catalog_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> State {
  if let Some(oid) = lookup.oid {
    return catalog_oid_state(kind, source, ctx, scope_li, oid);
  }
  if let Some(attrelid) = lookup.attrelid {
    for scope in scope_li {
      if let Some(table) = source.table_by_oid(scope.tenant, scope.db, attrelid) {
        return point_table_state(kind, table, source, ctx);
      }
    }
    if kind == CatalogKind::Attribute
      && let Some(spec) = relation_by_oid(attrelid)
    {
      return State::Buffer {
        row_li: spec_attribute_row_li(spec),
        next: 0,
      };
    }
    return State::Done;
  }
  if let (Some(name), Some(namespace)) = (&lookup.relname, lookup.relnamespace) {
    let schema_id = schema_id_from_pg_oid(namespace);
    for scope in scope_li {
      if let Some(table) = source.table_by_name(scope.tenant, scope.db, schema_id, name) {
        return point_table_state(kind, table, source, ctx);
      }
    }
    if kind == CatalogKind::Class
      && let Some(row) = lookup_non_table_class_by_name(source, ctx, scope_li, schema_id, name)
    {
      return State::Buffer {
        row_li: vec![row],
        next: 0,
      };
    }
    return State::Done;
  }
  enumeration_state(kind, source, ctx, scope_li)
}

/// Dispatches one `WHERE oid = ...` lookup by the catalog it targets.
fn extension_row(ext: ExtensionMeta) -> Vec<Value> {
  vec![
    Value::oid(ext.oid),
    Value::text(ext.name),
    Value::oid(ext.owner),
    Value::oid(ext.schema_oid),
    Value::bool(ext.relocatable),
    Value::text(ext.version),
    Value::NULL,
    Value::NULL,
  ]
}

fn catalog_oid_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => {
      for scope in scope_li {
        if let Some(table) = source.table_by_oid(scope.tenant, scope.db, oid) {
          return State::Buffer {
            row_li: vec![class_row(&table)],
            next: 0,
          };
        }
      }
      if let Some(row) = lookup_non_table_class_by_oid(source, ctx, scope_li, oid) {
        return State::Buffer {
          row_li: vec![row],
          next: 0,
        };
      }
      State::Done
    }
    CatalogKind::Namespace => {
      let schema_id = schema_id_from_pg_oid(oid);
      for scope in scope_li {
        if let Some(schema) = source.schema_by_id(scope.tenant, scope.db, schema_id) {
          return State::Buffer {
            row_li: vec![namespace_row(source, *scope, &schema)],
            next: 0,
          };
        }
      }
      State::Done
    }
    CatalogKind::Database => {
      for scope in scope_li {
        let mut index = 0;
        while let Some(db) = source.database_at(scope.tenant, index) {
          if db.pg_oid == oid && ctx.session.admits(scope.tenant, db.db_id) {
            return State::Buffer {
              row_li: vec![database_row(source, *scope, &db)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    CatalogKind::View | CatalogKind::MatView => {
      for scope in scope_li {
        if let Some(view) = source.view_by_oid(scope.tenant, scope.db, oid) {
          return State::Buffer {
            row_li: vec![view_row_for(kind, source, ctx, *scope, &view)],
            next: 0,
          };
        }
      }
      State::Done
    }
    CatalogKind::Sequence | CatalogKind::SequenceView => {
      let oid_map = snapshot_oid_map(source, ctx);
      for scope in scope_li {
        let mut index = 0;
        while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
          if sequence_oid(&sequence, *scope, index, &oid_map) == oid {
            return State::Buffer {
              row_li: vec![sequence_row_for(kind, source, ctx, *scope, &sequence, oid)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    kind if is_table_catalog(kind) => {
      for scope in scope_li {
        if let Some(table) = source.table_by_oid(scope.tenant, scope.db, oid) {
          return point_table_state(kind, table, source, ctx);
        }
      }
      State::Done
    }
    CatalogKind::Enum => {
      for scope in scope_li {
        let mut index = 0;
        while let Some(item) = source.enum_at(scope.tenant, scope.db, index) {
          if let Some(label) = item.label_li.iter().find(|label| label.pg_oid == oid) {
            return State::Buffer {
              row_li: vec![enum_label_row(label, &item)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    CatalogKind::Extension => State::Buffer {
      row_li: source
        .extension_li()
        .into_iter()
        .filter(|ext| ext.oid == oid)
        .map(extension_row)
        .collect(),
      next: 0,
    },
    CatalogKind::Publication => State::Buffer {
      row_li: publication_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(Value::Int(value)) if *value == i64::from(oid)))
        .collect(),
      next: 0,
    },
    CatalogKind::PublicationTable | CatalogKind::PublicationRel => State::Buffer {
      row_li: publication_rel_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(Value::Int(value)) if *value == i64::from(oid)))
        .collect(),
      next: 0,
    },
    CatalogKind::Subscription => State::Buffer {
      row_li: subscription_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(Value::Int(value)) if *value == i64::from(oid)))
        .collect(),
      next: 0,
    },
    CatalogKind::Trigger => {
      let row_li = scope_li
        .iter()
        .flat_map(|scope| source.trigger_li(scope.tenant, scope.db))
        .find(|trigger| trigger.oid == oid)
        .map(|trigger| vec![user_trigger_row(&trigger)])
        .unwrap_or_default();
      State::Buffer { row_li, next: 0 }
    }
    _ => State::Done,
  }
}

fn enumeration_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => State::Buffer {
      row_li: class_row_li(source, ctx, scope_li),
      next: 0,
    },
    CatalogKind::Database => State::Database {
      tenant_index: 0,
      db_index: 0,
    },
    CatalogKind::Depend => State::Buffer {
      // Constraint-backed indexes carry an internal dependency row, which
      // pgAdmin joins to classify a relation as a primary-key or unique
      // constraint rather than a plain index.
      row_li: depend_row_li(source, ctx, scope_li),
      next: 0,
    },
    CatalogKind::Enum => State::Buffer {
      row_li: enum_label_row_li(source, scope_li),
      next: 0,
    },
    CatalogKind::Namespace => State::Schema { scope: 0, index: 0 },
    CatalogKind::View | CatalogKind::MatView => State::View {
      kind,
      scope: 0,
      index: 0,
    },
    CatalogKind::Sequence | CatalogKind::SequenceView => State::Sequence {
      kind,
      scope: 0,
      index: 0,
    },
    CatalogKind::SettingView => State::Setting { index: 0 },
    CatalogKind::StatDatabase => State::StatDatabase { scope: 0 },
    CatalogKind::Activity => State::Buffer {
      row_li: vec![activity_row(source, ctx)],
      next: 0,
    },
    CatalogKind::StatGssapi => State::Buffer {
      row_li: vec![gssapi_row(ctx)],
      next: 0,
    },
    CatalogKind::StatSsl => State::Buffer {
      row_li: vec![ssl_row(ctx)],
      next: 0,
    },
    CatalogKind::Publication => State::Buffer {
      row_li: publication_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationTable => State::Buffer {
      row_li: publication_table_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationRel => State::Buffer {
      row_li: publication_rel_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationNamespace => State::Done,
    CatalogKind::Subscription => State::Buffer {
      row_li: subscription_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::SubscriptionRel => State::Buffer {
      row_li: subscription_rel_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::ReplicationSlot => State::Buffer {
      row_li: replication_slot_row_li(source, ctx, &local_scope_li),
      next: 0,
    },
    CatalogKind::StatSubscription => State::Buffer {
      row_li: stat_subscription_row_li(source, ctx, &local_scope_li),
      next: 0,
    },
    CatalogKind::StatSubscriptionStats => State::Buffer {
      row_li: subscription_stats_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::StatioAllSequence => State::Buffer {
      row_li: statio_sequence_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::StatReplication => State::Buffer {
      row_li: vec![replication_row(ctx)],
      next: 0,
    },
    CatalogKind::Extension => State::Buffer {
      row_li: source
        .extension_li()
        .into_iter()
        .map(extension_row)
        .collect(),
      next: 0,
    },
    CatalogKind::AvailableExtensionView => State::Buffer {
      row_li: source
        .available_extension_li()
        .into_iter()
        .map(|ext| {
          vec![
            Value::text(ext.name),
            Value::text(ext.default_version),
            ext.installed_version.map_or(Value::NULL, Value::text),
            Value::text(ext.comment),
          ]
        })
        .collect(),
      next: 0,
    },
    kind if is_table_catalog(kind) => State::Table {
      kind,
      scope: 0,
      index: 0,
      table: None,
      inner: 0,
    },
    _ => State::Done,
  }
}

/// Whether a catalog derives OIDs for its rows instead of reading stored ones.
const fn needs_derived_oid(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::Index
      | CatalogKind::Constraint
      | CatalogKind::AttrDef
      | CatalogKind::Policy
      | CatalogKind::PolicyView
      | CatalogKind::Trigger
      | CatalogKind::Sequence
      | CatalogKind::SequenceView
  )
}

fn is_table_catalog(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::Attribute
      | CatalogKind::Index
      | CatalogKind::IndexView
      | CatalogKind::Constraint
      | CatalogKind::AttrDef
      | CatalogKind::TableView
      | CatalogKind::Policy
      | CatalogKind::PolicyView
      | CatalogKind::Trigger
      | CatalogKind::StatView
      | CatalogKind::StatAllTable
      | CatalogKind::StatUserTable
      | CatalogKind::StatioAllTable
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
  )
}

fn point_table_state<S: MetaSource>(
  kind: CatalogKind,
  table: TableSnapshot,
  source: &S,
  ctx: &SysContext,
) -> State {
  let scope = Scope {
    tenant: table.meta.tenant_id,
    db: table.meta.db_id,
  };
  let schema = source
    .schema_by_id(scope.tenant, scope.db, table.meta.schema_id)
    .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
  let oid_map = if needs_derived_oid(kind) {
    snapshot_oid_map(source, ctx)
  } else {
    DerivedOidMap::default()
  };
  let row_ctx = TableRowCtx {
    kind,
    source,
    scope,
    ctx,
    oid_map: &oid_map,
  };
  let mut row_li = Vec::new();
  let mut inner = 0;
  while let Some((row, next_inner)) = table_row_as(&row_ctx, &table, inner, &schema) {
    row_li.push(row);
    inner = next_inner;
  }
  State::Buffer { row_li, next: 0 }
}

fn schema_id_from_pg_oid(oid: u32) -> SchemaId {
  match oid {
    11 => SchemaId::new(0),
    2_200 => SchemaId::new(1),
    13_207 => SchemaId::new(u64::MAX),
    other => SchemaId::new(u64::from(other.saturating_sub(16_384))),
  }
}

// --- row builders ----------------------------------------------------------

fn schema_name_for<S: MetaSource>(source: &S, scope: Scope, schema_id: SchemaId) -> String {
  source
    .schema_by_id(scope.tenant, scope.db, schema_id)
    .map(|schema| schema.name.to_string())
    .unwrap_or_else(|| {
      String::from(if schema_id.get() == 0 {
        PG_CATALOG
      } else {
        "public"
      })
    })
}

fn view_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  view: &ViewMeta,
) -> Row {
  let schema = schema_name_for(source, scope, view.schema_id);
  let definition = source
    .view_definition(scope.tenant, scope.db, view.view_id)
    .unwrap_or_default();
  match kind {
    CatalogKind::View => vec![
      Value::text(schema),
      Value::text(view.name.as_str()),
      Value::text(ctx.session.user_name.clone()),
      Value::text(definition),
    ],
    CatalogKind::MatView => vec![
      Value::text(schema),
      Value::text(view.name.as_str()),
      Value::text(ctx.session.user_name.clone()),
      Value::NULL,
      Value::bool(false),
      Value::bool(true),
      Value::text(definition),
    ],
    _ => Vec::new(),
  }
}

fn sequence_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  sequence: &SequenceMeta,
  oid: u32,
) -> Row {
  let schema = schema_name_for(source, scope, sequence.schema_id);
  match kind {
    CatalogKind::Sequence => vec![
      Value::oid(oid),
      Value::oid(OidMap::INT8),
      Value::int(1),
      Value::int(1),
      Value::int(i64::MAX),
      Value::int(1),
      Value::int(1),
      Value::bool(false),
    ],
    CatalogKind::SequenceView => vec![
      Value::text(schema),
      Value::text(sequence.name.as_str()),
      Value::text(ctx.session.user_name.clone()),
      Value::text("bigint"),
      Value::int(1),
      Value::int(1),
      Value::int(i64::MAX),
      Value::int(1),
      Value::bool(false),
      Value::int(1),
      Value::NULL,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes role rows from the tenant role catalog.
///
/// When the source carries no role metadata the scanner falls back to the
/// session's own role, which keeps offline snapshots and existing tests
/// working unchanged.
fn role_row_li<S: MetaSource>(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
  source: &S,
  scope_li: &[Scope],
) -> Vec<Row> {
  if matches!(kind, CatalogKind::AuthMember) {
    return Vec::new();
  }
  // `pg_user` exposes login roles only; `pg_roles` and `pg_authid` list every
  // role of the tenant.
  let login_only = kind == CatalogKind::Role && rel_name == "pg_user";
  let mut row_li = Vec::new();
  let mut has_meta = false;
  for tenant in role_tenant_li(ctx, source, scope_li) {
    if source.role_at(tenant, 0).is_none() {
      continue;
    }
    has_meta = true;
    if let Some(oid) = lookup.oid {
      if let Some(role) = source.role_by_oid(tenant, oid)
        && (!login_only || role.can_login)
      {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      continue;
    }
    let mut index = 0;
    while let Some(role) = source.role_at(tenant, index) {
      if !login_only || role.can_login {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      index += 1;
    }
  }
  // Fall back to the session role only when the source carries no role
  // metadata at all; a missing OID must stay empty rather than fabricate one.
  if has_meta {
    row_li
  } else {
    session_role_row_li(kind, rel_name, ctx, lookup)
  }
}

/// Tenants whose roles this session may list.
///
/// A cluster superuser enumerates every tenant even when it has no database
/// row yet; other scopes only see their own tenant.
fn role_tenant_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope_li: &[Scope],
) -> Vec<TenantId> {
  if !matches!(ctx.session.scope, RoleScope::ClusterSuperuser) {
    return vec![ctx.session.tenant_id];
  }
  let mut tenant_li = Vec::new();
  let mut index = 0;
  while let Some(tenant) = source.tenant_at(index) {
    tenant_li.push(tenant);
    index += 1;
  }
  for scope in scope_li {
    if !tenant_li.contains(&scope.tenant) {
      tenant_li.push(scope.tenant);
    }
  }
  tenant_li
}

/// Builds one `pg_roles`, `pg_user` or `pg_authid` row from role metadata.
fn role_row_for(kind: CatalogKind, rel_name: &str, role: &RoleMeta) -> Row {
  let is_super = matches!(role.scope, RoleScope::ClusterSuperuser);
  let conn_limit = i64::from(role.conn_limit);
  let valid_until = role.valid_until_us.map_or(Value::NULL, Value::int);
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![
      Value::text(role.name.as_str()),
      Value::oid(role.pg_oid),
      Value::bool(role.can_create_db),
      Value::bool(is_super),
      Value::bool(role.can_replicate),
      Value::bool(role.bypass_rls),
      Value::NULL,
      valid_until,
      Value::NULL,
    ],
    (CatalogKind::Role, _) => vec![
      Value::oid(role.pg_oid),
      Value::text(role.name.as_str()),
      Value::bool(is_super),
      Value::bool(true),
      Value::bool(role.can_create_role),
      Value::bool(role.can_create_db),
      Value::bool(role.can_login),
      Value::bool(role.can_replicate),
      Value::int(conn_limit),
      Value::NULL,
      valid_until,
      Value::bool(role.bypass_rls),
      Value::NULL,
    ],
    (CatalogKind::AuthId, _) => vec![
      Value::oid(role.pg_oid),
      Value::text(role.name.as_str()),
      Value::bool(is_super),
      Value::bool(true),
      Value::bool(role.can_create_role),
      Value::bool(role.can_create_db),
      Value::bool(role.can_login),
      Value::bool(role.can_replicate),
      Value::bool(role.bypass_rls),
      Value::int(conn_limit),
      Value::NULL,
      valid_until,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes the one role row the session is allowed to see when the source
/// carries no role metadata.
fn session_role_row_li(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
) -> Vec<Row> {
  let role_id = ctx.session.role_id.get() as u32;
  if let Some(oid) = lookup.oid
    && oid != role_id
  {
    return Vec::new();
  }
  let user = ctx.session.user_name.clone();
  let is_super = ctx.session.is_superuser;
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![vec![
      Value::text(user),
      Value::oid(role_id),
      Value::bool(false),
      Value::bool(is_super),
      Value::bool(false),
      Value::bool(is_super || ctx.session.bypass_rls),
      Value::NULL,
      Value::NULL,
      Value::NULL,
    ]],
    (CatalogKind::Role, _) => vec![vec![
      Value::oid(role_id),
      Value::text(user),
      Value::bool(is_super),
      Value::bool(true),
      Value::bool(false),
      Value::bool(false),
      Value::bool(true),
      Value::bool(false),
      Value::int(-1),
      Value::NULL,
      Value::NULL,
      Value::bool(is_super || ctx.session.bypass_rls),
      Value::NULL,
    ]],
    (CatalogKind::AuthId, _) => vec![vec![
      Value::oid(role_id),
      Value::text(user),
      Value::bool(is_super),
      Value::bool(true),
      Value::bool(false),
      Value::bool(false),
      Value::bool(true),
      Value::bool(false),
      Value::bool(is_super || ctx.session.bypass_rls),
      Value::int(-1),
      Value::NULL,
      Value::NULL,
    ]],
    _ => Vec::new(),
  }
}

/// Projects the timeout ceilings of each visible database and role into
/// `pg_db_role_setting` rows.
///
/// A database-level setting carries the database OID with `setrole = 0`; a
/// role-level setting carries the role OID with `setdatabase = 0`. A reset
/// field (zero) produces no entry, matching "inherit the parent limit".
fn db_role_setting_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  let mut tenant_li = Vec::new();
  for scope in scope_li {
    if tenant_li.contains(&scope.tenant) {
      continue;
    }
    tenant_li.push(scope.tenant);
    let mut db_index = 0;
    while let Some(db) = source.database_at(scope.tenant, db_index) {
      if ctx.session.admits(scope.tenant, db.db_id)
        && let Some(config) = ceiling_config(&db.timeout_ceiling)
      {
        row_li.push(vec![
          Value::oid(db.pg_oid),
          Value::oid(0),
          Value::text(config),
        ]);
      }
      db_index += 1;
    }
  }
  for tenant in role_tenant_li(ctx, source, scope_li) {
    let mut role_index = 0;
    while let Some(role) = source.role_at(tenant, role_index) {
      if let Some(config) = ceiling_config(&role.timeout_ceiling) {
        row_li.push(vec![
          Value::oid(0),
          Value::oid(role.pg_oid),
          Value::text(config),
        ]);
      }
      role_index += 1;
    }
  }
  row_li
}

/// Renders the non-zero fields of one ceiling as a `pg_db_role_setting`
/// configuration list.
fn ceiling_config(ceiling: &TimeoutCeiling) -> Option<String> {
  let mut config = String::new();
  for (name, value) in [
    ("statement_timeout", ceiling.statement_ms),
    ("transaction_timeout", ceiling.transaction_ms),
    (
      "idle_in_transaction_session_timeout",
      ceiling.idle_in_txn_ms,
    ),
    ("lock_timeout", ceiling.lock_ms),
    ("idle_session_timeout", ceiling.idle_session_ms),
  ] {
    if value > 0 {
      if !config.is_empty() {
        config.push_str(", ");
      }
      let _ = write!(config, "{name}={value}");
    }
  }
  (!config.is_empty()).then_some(config)
}

/// PostgreSQL OID of one catalog role, falling back to the role identifier.
fn role_pg_oid<S: MetaSource>(source: &S, tenant: TenantId, role_id: anydb_base::RoleId) -> u32 {
  let mut index = 0;
  while let Some(role) = source.role_at(tenant, index) {
    if role.role_id == role_id {
      return role.pg_oid;
    }
    index += 1;
  }
  role_id.get() as u32
}

fn database_row<S: MetaSource>(source: &S, scope: Scope, db: &anydb_catalog::DatabaseMeta) -> Row {
  vec![
    Value::oid(db.pg_oid),
    Value::text(db.name.as_str()),
    Value::oid(role_pg_oid(source, scope.tenant, db.owner_role_id)),
    Value::int(i64::from(db.encoding)),
    Value::text(String::from(db.datlocprovider)),
    Value::bool(false),
    Value::bool(true),
    Value::bool(false),
    Value::int(if db.max_conn == 0 {
      -1
    } else {
      i64::from(db.max_conn)
    }),
    Value::int(0),
    Value::int(0),
    Value::oid(1_663),
    Value::text(db.collate.as_str()),
    Value::text(db.ctype.as_str()),
    Value::text(db.datlocale.as_str()),
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

fn namespace_row<S: MetaSource>(source: &S, scope: Scope, schema: &SchemaMeta) -> Row {
  vec![
    Value::oid(schema_pg_oid(schema.schema_id)),
    Value::text(schema.name.as_str()),
    Value::oid(role_pg_oid(source, scope.tenant, schema.owner_role_id)),
    Value::NULL,
  ]
}

fn setting_row(name: &str, value: &str) -> Row {
  vec![
    Value::text(name),
    Value::text(value),
    Value::NULL,
    Value::text("Client Connection Defaults"),
    Value::text(name),
    Value::NULL,
    Value::text("user"),
    Value::text("string"),
    Value::text("default"),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::text(value),
    Value::text(value),
    Value::NULL,
    Value::NULL,
    Value::bool(false),
  ]
}

fn dict_row(row_li: DictRowList, index: usize) -> Option<Row> {
  match row_li {
    DictRowList::Type(row_li) => row_li.get(index).map(type_row),
    DictRowList::Operator(row_li) => row_li.get(index).map(operator_row),
    DictRowList::Proc(row_li) => row_li.get(index).map(proc_row),
    DictRowList::Am(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::text(row.name),
        Value::oid(row.handler),
        Value::text(String::from(row.kind)),
      ]
    }),
    DictRowList::Cast(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::oid(row.source),
        Value::oid(row.target),
        Value::oid(row.func),
        Value::text(String::from(row.context)),
        Value::text(String::from(row.method)),
      ]
    }),
    DictRowList::Language(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::text(row.name),
        Value::int(10),
        Value::bool(row.is_pl),
        Value::bool(row.trusted),
        Value::oid(row.call),
        Value::oid(0),
        Value::oid(0),
        Value::NULL,
      ]
    }),
    DictRowList::Collation(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::text(row.name),
        Value::oid(11),
        Value::int(10),
        Value::text(String::from(row.provider)),
        Value::bool(true),
        Value::int(i64::from(row.encoding)),
        Value::text(row.collate),
        Value::text(row.ctype),
        Value::text(row.collate),
        Value::NULL,
        Value::NULL,
      ]
    }),
    DictRowList::TableSpace(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::text(row.name),
        Value::int(10),
        Value::NULL,
        Value::NULL,
      ]
    }),
    DictRowList::Aggregate(row_li) => row_li.get(index).map(|row| {
      let mut out = vec![
        Value::oid(row.func),
        Value::text(String::from(row.kind)),
        Value::int(i64::from(row.direct_arg_cnt)),
        Value::oid(row.transfn),
        Value::oid(row.finalfn),
        Value::oid(0),
        Value::oid(0),
        Value::oid(0),
        Value::oid(0),
        Value::oid(0),
        Value::oid(0),
        Value::bool(false),
        Value::bool(false),
        Value::text("r"),
        Value::text("r"),
        Value::oid(0),
        Value::oid(row.transtype),
        Value::int(0),
        Value::oid(0),
        Value::int(0),
        Value::NULL,
        Value::NULL,
      ];
      out.truncate(22);
      out
    }),
    DictRowList::Opclass(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::oid(row.method),
        Value::text(row.name),
        Value::oid(11),
        Value::int(10),
        Value::oid(0),
        Value::oid(row.intype),
        Value::bool(row.is_default),
        Value::oid(0),
      ]
    }),
    DictRowList::Opfamily(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::oid(row.method),
        Value::text(row.name),
        Value::oid(11),
        Value::int(10),
      ]
    }),
    DictRowList::Amop(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::oid(row.family),
        Value::oid(row.left),
        Value::oid(row.right),
        Value::int(i64::from(row.strategy)),
        Value::text(String::from(row.purpose)),
        Value::oid(row.operator),
        Value::oid(row.method),
        Value::oid(0),
      ]
    }),
    DictRowList::Amproc(row_li) => row_li.get(index).map(|row| {
      vec![
        Value::oid(row.oid),
        Value::oid(row.family),
        Value::oid(row.left),
        Value::oid(row.right),
        Value::int(i64::from(row.num)),
        Value::oid(row.func),
      ]
    }),
  }
}

fn type_row(row: &dict::PgTypeRow) -> Row {
  let nsp_oid = if row.oid >= OidMap::EXT_BASE {
    2_200
  } else {
    11
  };
  vec![
    Value::oid(row.oid),
    Value::text(row.name),
    Value::oid(nsp_oid),
    Value::int(10),
    Value::int(i64::from(row.len)),
    Value::bool(row.byval),
    Value::text(String::from(row.typtype)),
    Value::text(String::from(row.category)),
    Value::bool(false),
    Value::bool(true),
    Value::text(","),
    Value::oid(row.relid),
    Value::oid(row.elem),
    Value::oid(row.array),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::text(String::from(row.align)),
    Value::text(if row.storage < 0 { "x" } else { "p" }),
    Value::bool(row.notnull),
    Value::oid(row.basetype),
    Value::int(-1),
    Value::int(0),
    Value::oid(0),
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

/// Static `pg_type` dictionary rows materialized into generic rows.
fn static_type_row_li() -> Vec<Row> {
  let list = dict::dict_row_li(DictKind::Type);
  let mut out = Vec::with_capacity(list.len());
  for index in 0..list.len() {
    if let Some(row) = dict_row(list, index) {
      out.push(row);
    }
  }
  out
}

/// One user-defined enum type, and optionally its array type, as `pg_type` rows.
fn enum_type_row(item: &EnumTypeMeta, array: bool) -> Row {
  let oid = if array { item.array_oid } else { item.pg_oid };
  let typname = if array {
    format!("_{}", item.name.as_str())
  } else {
    item.name.as_str().to_owned()
  };
  vec![
    Value::oid(oid),
    Value::text(typname),
    Value::oid(schema_pg_oid(item.schema_id)),
    Value::int(10),
    Value::int(-1),
    Value::bool(false),
    Value::text(if array { "b" } else { "e" }),
    Value::text(if array { "A" } else { "E" }),
    Value::bool(false),
    Value::bool(true),
    Value::text(","),
    Value::oid(0),
    Value::oid(if array { item.pg_oid } else { 0 }),
    Value::oid(if array { 0 } else { item.array_oid }),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::text("i"),
    Value::text("p"),
    Value::bool(false),
    Value::oid(0),
    Value::int(-1),
    Value::int(0),
    Value::oid(0),
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

/// Appends user-defined enum rows to the static `pg_type` dictionary.
fn enum_type_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut out = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(item) = source.enum_at(scope.tenant, scope.db, index) {
      out.push(enum_type_row(&item, false));
      out.push(enum_type_row(&item, true));
      index += 1;
    }
  }
  out
}

/// One `pg_enum` row.
fn enum_label_row(label: &anydb_catalog::EnumLabelMeta, item: &EnumTypeMeta) -> Row {
  vec![
    Value::oid(label.pg_oid),
    Value::oid(item.pg_oid),
    Value::Float(f64::from(label.sort_order)),
    Value::text(label.name.as_str()),
  ]
}

/// Every visible `pg_enum` row.
fn enum_label_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut out = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(item) = source.enum_at(scope.tenant, scope.db, index) {
      out.extend(
        item
          .label_li
          .iter()
          .map(|label| enum_label_row(label, &item)),
      );
      index += 1;
    }
  }
  out
}

fn operator_row(row: &dict::PgOperatorRow) -> Row {
  vec![
    Value::oid(row.oid),
    Value::text(row.name),
    Value::oid(11),
    Value::int(10),
    Value::text("b"),
    Value::bool(row.can_merge),
    Value::bool(row.can_hash),
    Value::oid(row.left),
    Value::oid(row.right),
    Value::oid(row.result),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
  ]
}

fn proc_row(row: &dict::PgProcRow) -> Row {
  let mut arg_text = String::new();
  for (slot, oid) in row.arg_li.iter().enumerate() {
    if slot != 0 {
      arg_text.push(' ');
    }
    let _ = write!(arg_text, "{oid}");
  }
  vec![
    Value::oid(row.oid),
    Value::text(row.name),
    Value::oid(11),
    Value::int(10),
    Value::oid(row.lang),
    Value::Float(1.0),
    Value::Float(0.0),
    Value::oid(0),
    Value::oid(0),
    Value::text(String::from(row.kind)),
    Value::bool(row.secdef),
    Value::bool(false),
    Value::bool(true),
    Value::bool(row.retset()),
    Value::text(String::from(row.volatile)),
    Value::text("s"),
    Value::int(row.arg_li.len() as i64),
    Value::int(0),
    Value::oid(row.rettype),
    Value::text(arg_text),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::text(row.src),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

fn format_pg_text_array(item_li: &[String]) -> Value {
  if item_li.is_empty() || item_li.iter().all(String::is_empty) {
    return Value::NULL;
  }
  let mut out = String::from("{");
  for (slot, item) in item_li.iter().enumerate() {
    if slot != 0 {
      out.push(',');
    }
    let needs_quote = item.is_empty()
      || item
        .chars()
        .any(|ch| ch.is_ascii_whitespace() || matches!(ch, ',' | '{' | '}' | '"' | '\\'));
    if needs_quote {
      out.push('"');
      for ch in item.chars() {
        if ch == '"' || ch == '\\' {
          out.push('\\');
        }
        out.push(ch);
      }
      out.push('"');
    } else {
      out.push_str(item);
    }
  }
  out.push('}');
  Value::text(out)
}

fn routine_row(row: &RoutineMeta) -> Row {
  let mut arg_text = String::new();
  for (slot, oid) in row.arg_ty_li.iter().enumerate() {
    if slot != 0 {
      arg_text.push(' ');
    }
    let _ = write!(arg_text, "{oid}");
  }
  let namespace_oid = if row.namespace_oid == 0 {
    2_200
  } else {
    row.namespace_oid
  };
  let arg_names = format_pg_text_array(&row.arg_name_li);
  vec![
    Value::oid(row.oid),
    Value::text(row.name.as_str()),
    Value::oid(namespace_oid),
    Value::oid(10),
    Value::oid(row.lang),
    Value::Float(1.0),
    Value::Float(0.0),
    Value::oid(0),
    Value::oid(0),
    Value::text(String::from(row.kind)),
    Value::bool(false),
    Value::bool(false),
    Value::bool(row.strict),
    Value::bool(row.retset),
    Value::text(String::from(row.volatile)),
    Value::text("s"),
    Value::int(row.arg_ty_li.len() as i64),
    Value::int(0),
    Value::oid(row.rettype),
    Value::text(arg_text),
    Value::NULL,
    Value::NULL,
    arg_names,
    Value::NULL,
    Value::NULL,
    Value::text(row.src.as_str()),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

struct TableRowCtx<'a, S: MetaSource> {
  kind: CatalogKind,
  source: &'a S,
  scope: Scope,
  ctx: &'a SysContext,
  oid_map: &'a DerivedOidMap,
}

/// Dispatches one table-derived row and its next inner cursor.
fn table_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  kind: CatalogKind,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let schema = scan.schema_name(scope, table.meta.schema_id);
  let row_ctx = TableRowCtx {
    kind,
    source: scan.source,
    scope,
    ctx: scan.ctx,
    oid_map: &scan.oid_map,
  };
  table_row_as(&row_ctx, table, inner, &schema)
}

fn table_row_as<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
  schema: &str,
) -> Option<(Row, usize)> {
  match row_ctx.kind {
    CatalogKind::Class => (inner == 0).then(|| (class_row(table), 1)),
    CatalogKind::Attribute => attribute_row(row_ctx.source, row_ctx.scope, table, inner),
    CatalogKind::Index => index_row(table, inner, row_ctx.oid_map),
    CatalogKind::IndexView => {
      let idx_li = effective_index_li(table, row_ctx.oid_map);
      idx_li.get(inner).map(|(index, _)| {
        let mut def = String::from(if index.unique {
          "CREATE UNIQUE INDEX "
        } else {
          "CREATE INDEX "
        });
        def.push_str(index.name.as_str());
        def.push_str(" ON ");
        def.push_str(schema);
        def.push('.');
        def.push_str(table.meta.name.as_str());
        (
          vec![
            Value::text(schema),
            Value::text(table.meta.name.as_str()),
            Value::text(index.name.as_str()),
            Value::NULL,
            Value::text(def),
          ],
          inner + 1,
        )
      })
    }
    CatalogKind::Constraint => {
      constraint_row(row_ctx.source, row_ctx.scope, table, inner, row_ctx.oid_map)
    }
    CatalogKind::AttrDef => attrdef_row(table, inner, row_ctx.oid_map),
    CatalogKind::TableView => (inner == 0).then(|| {
      (
        vec![
          Value::text(schema),
          Value::text(table.meta.name.as_str()),
          Value::text(row_ctx.ctx.session.user_name.clone()),
          Value::NULL,
          Value::bool(!table.meta.index_li.is_empty()),
          Value::bool(false),
          Value::bool(false),
          Value::bool(table.rls),
        ],
        1,
      )
    }),
    CatalogKind::Policy => policy_row(table, inner, row_ctx.oid_map),
    CatalogKind::PolicyView => policy_view_row(table, inner, schema),
    CatalogKind::Trigger => trigger_row(row_ctx, table, inner),
    CatalogKind::StatAllTable | CatalogKind::StatUserTable => {
      (inner == 0).then(|| (stat_table_row(schema, &table.meta), 1))
    }
    CatalogKind::StatioAllTable => (inner == 0).then(|| (statio_table_row(schema, &table.meta), 1)),
    CatalogKind::StatAllIndex => {
      effective_index_li(table, row_ctx.oid_map)
        .get(inner)
        .map(|(index, _)| {
          (
            vec![
              Value::oid(table.meta.pg_oid),
              Value::oid(index.pg_oid),
              Value::text(schema),
              Value::text(table.meta.name.as_str()),
              Value::text(index.name.as_str()),
              Value::int(0),
              Value::NULL,
              Value::int(0),
              Value::int(0),
            ],
            inner + 1,
          )
        })
    }
    CatalogKind::StatioAllIndex => {
      effective_index_li(table, row_ctx.oid_map)
        .get(inner)
        .map(|(index, _)| {
          (
            vec![
              Value::oid(table.meta.pg_oid),
              Value::oid(index.pg_oid),
              Value::text(schema),
              Value::text(table.meta.name.as_str()),
              Value::text(index.name.as_str()),
              Value::int(0),
              Value::int(0),
            ],
            inner + 1,
          )
        })
    }
    CatalogKind::StatioAllSequence | CatalogKind::StatView => None,
    _ => None,
  }
}

struct ClassEntry<'a> {
  oid: u32,
  name: &'a str,
  schema_id: SchemaId,
  relam: u32,
  relfilenode: i64,
  relallfrozen: i64,
  relhasindex: bool,
  relpersistence: &'static str,
  relkind: &'static str,
  relnatts: usize,
  relchecks: usize,
  relrowsecurity: bool,
  relforcerowsecurity: bool,
  relreplident: char,
}

fn build_class_row(entry: ClassEntry<'_>) -> Row {
  vec![
    Value::oid(entry.oid),
    Value::text(entry.name),
    Value::oid(schema_pg_oid(entry.schema_id)),
    Value::oid(0),
    Value::oid(0),
    Value::int(10),
    Value::oid(entry.relam),
    Value::int(entry.relfilenode),
    Value::oid(0),
    Value::int(0),
    Value::Float(-1.0),
    Value::int(0),
    Value::int(entry.relallfrozen),
    Value::oid(0),
    Value::bool(entry.relhasindex),
    Value::bool(false),
    Value::text(entry.relpersistence),
    Value::text(entry.relkind),
    Value::int(entry.relnatts as i64),
    Value::int(entry.relchecks as i64),
    Value::bool(false),
    Value::bool(false),
    Value::bool(false),
    Value::bool(entry.relrowsecurity),
    Value::bool(entry.relforcerowsecurity),
    Value::bool(true),
    Value::text(String::from(entry.relreplident)),
    Value::bool(false),
    Value::oid(0),
    Value::int(0),
    Value::int(0),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::oid(1_259),
    Value::int(0),
  ]
}

fn class_row(table: &TableSnapshot) -> Row {
  let meta = &table.meta;
  let live_col_cnt = meta.column_li.iter().filter(|col| !col.dropped).count();
  let check_cnt = meta
    .constraint_li
    .iter()
    .filter(|constraint| matches!(constraint.kind, ConstraintKind::Check))
    .count();
  build_class_row(ClassEntry {
    oid: meta.pg_oid,
    name: meta.name.as_str(),
    schema_id: meta.schema_id,
    relam: 0,
    relfilenode: meta.phys_table_id,
    relallfrozen: meta.relallfrozen,
    relhasindex: !meta.index_li.is_empty(),
    relpersistence: if meta.temporary {
      "t"
    } else if meta.unlogged {
      "u"
    } else {
      "p"
    },
    relkind: "r",
    relnatts: live_col_cnt,
    relchecks: check_cnt,
    relrowsecurity: table.rls || table.meta.rls,
    relforcerowsecurity: table.meta.force_rls,
    relreplident: meta.replica_identity.as_char(),
  })
}

fn index_class_row(table: &TableMeta, index: &IndexMeta) -> Row {
  build_class_row(ClassEntry {
    oid: index.pg_oid,
    name: index.name.as_str(),
    schema_id: table.schema_id,
    relam: 403,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "i",
    relnatts: index.key_col_li.len() + index.include_col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

fn view_class_row(view: &ViewMeta) -> Row {
  build_class_row(ClassEntry {
    oid: view.view_id,
    name: view.name.as_str(),
    schema_id: view.schema_id,
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "v",
    relnatts: view.col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

fn sequence_class_row(sequence: &SequenceMeta, oid: u32) -> Row {
  build_class_row(ClassEntry {
    oid,
    name: sequence.name.as_str(),
    schema_id: sequence.schema_id,
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "S",
    relnatts: 3,
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

fn sequence_oid(
  sequence: &SequenceMeta,
  scope: Scope,
  index: usize,
  oid_map: &DerivedOidMap,
) -> u32 {
  if sequence.pg_oid > 0 {
    sequence.pg_oid
  } else {
    oid_map
      .sequence(scope.db, sequence.schema_id, index as u32)
      .unwrap_or(0)
  }
}

fn lookup_non_table_class_by_oid<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> Option<Row> {
  for scope in scope_li {
    if let Some(view) = source.view_by_oid(scope.tenant, scope.db, oid) {
      return Some(view_class_row(&view));
    }
  }
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      if let Some((idx, _)) = effective_index_li(&table, &oid_map)
        .into_iter()
        .find(|(idx, _)| idx.pg_oid == oid)
      {
        return Some(index_class_row(&table.meta, &idx));
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
      if sequence_oid(&sequence, *scope, index, &oid_map) == oid {
        return Some(sequence_class_row(&sequence, oid));
      }
      index += 1;
    }
  }
  None
}

fn lookup_non_table_class_by_name<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  schema_id: SchemaId,
  name: &str,
) -> Option<Row> {
  for scope in scope_li {
    let mut index = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, index) {
      if view.schema_id == schema_id && view.name.as_str() == name {
        return Some(view_class_row(&view));
      }
      index += 1;
    }
  }
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      if table.meta.schema_id == schema_id
        && let Some((idx, _)) = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(idx, _)| idx.name.as_str() == name)
      {
        return Some(index_class_row(&table.meta, &idx));
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == name {
        let oid = sequence_oid(&sequence, *scope, index, &oid_map);
        return Some(sequence_class_row(&sequence, oid));
      }
      index += 1;
    }
  }
  None
}

fn class_row_li<S: MetaSource>(source: &S, ctx: &SysContext, scope_li: &[Scope]) -> Vec<Row> {
  let oid_map = snapshot_oid_map(source, ctx);
  let mut out = Vec::new();
  for scope in scope_li {
    let mut table_idx = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_idx) {
      out.push(class_row(&table));
      for (idx, _) in effective_index_li(&table, &oid_map) {
        out.push(index_class_row(&table.meta, &idx));
      }
      table_idx += 1;
    }
    let mut view_idx = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, view_idx) {
      out.push(view_class_row(&view));
      view_idx += 1;
    }
    let mut seq_idx = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, seq_idx) {
      let oid = sequence_oid(&sequence, *scope, seq_idx, &oid_map);
      out.push(sequence_class_row(&sequence, oid));
      seq_idx += 1;
    }
  }
  // PostgreSQL exposes the system catalogs themselves through `pg_class`;
  // introspection queries (including pgAdmin's constraint joins) look up
  // `pg_catalog.pg_constraint` and friends by name.
  for spec in RELATION_LI {
    if spec.schema != PG_CATALOG {
      continue;
    }
    out.push(build_class_row(ClassEntry {
      oid: spec.oid,
      name: spec.name,
      schema_id: SchemaId::new(0),
      relam: 0,
      relfilenode: 0,
      relallfrozen: 0,
      relhasindex: false,
      relpersistence: "p",
      relkind: match spec.kind {
        RelKind::Table => "r",
        RelKind::View => "v",
      },
      relnatts: spec.col_li.len(),
      relchecks: 0,
      relrowsecurity: false,
      relforcerowsecurity: false,
      relreplident: 'd',
    }));
  }
  out
}

fn active_col_from(
  table: &TableSnapshot,
  start: usize,
) -> Option<(&anydb_catalog::ColumnMeta, usize)> {
  let mut slot = start;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if !column.dropped {
      return Some((column, slot));
    }
  }
  None
}

fn attribute_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let (column, next_inner) = active_col_from(table, inner)?;
  let generated = match column.attgenerated {
    GeneratedKind::None => String::new(),
    other => String::from(other.as_char()),
  };
  let array_oid = column.enum_type_oid.and_then(|oid| {
    source
      .enum_by_oid(scope.tenant, scope.db, oid)
      .map(|item| item.array_oid)
  });
  let wire_oid = column.catalog_type_oid(array_oid).0;
  let type_row = type_by_oid(wire_oid);
  let attlen = type_row.map_or(-1, |row| row.len);
  let attbyval = type_row.is_some_and(|row| row.byval);
  let attalign = type_row.map_or('i', |row| row.align);
  Some((
    vec![
      Value::oid(table.meta.pg_oid),
      Value::text(column.name.as_str()),
      Value::oid(wire_oid),
      Value::int(-1),
      Value::int(i64::from(attlen)),
      Value::int(i64::from(column.col_id.get())),
      Value::int(0),
      Value::int(-1),
      Value::int(i64::from(column.typmod)),
      Value::bool(attbyval),
      Value::text(String::from(attalign)),
      Value::text("p"),
      Value::text(""),
      Value::bool(column.not_null),
      Value::bool(column.default_val.is_some()),
      Value::bool(false),
      Value::text(""),
      Value::text(generated),
      Value::bool(column.dropped),
      Value::bool(true),
      Value::int(0),
      Value::oid(100),
      Value::NULL,
      Value::NULL,
      Value::NULL,
      Value::NULL,
      Value::oid(1_249),
      Value::int(0),
    ],
    next_inner,
  ))
}

fn spec_attribute_row_li(spec: &RelationSpec) -> Vec<Row> {
  spec
    .col_li
    .iter()
    .enumerate()
    .map(|(idx, column)| {
      let wire_oid = column.sql_type.oid().0;
      let type_row = type_by_oid(wire_oid);
      let attlen = type_row.map_or(-1, |row| row.len);
      let attbyval = type_row.is_some_and(|row| row.byval);
      let attalign = type_row.map_or('i', |row| row.align);
      vec![
        Value::oid(spec.oid),
        Value::text(column.name),
        Value::oid(wire_oid),
        Value::int(-1),
        Value::int(i64::from(attlen)),
        Value::int((idx + 1) as i64),
        Value::int(0),
        Value::int(-1),
        Value::int(-1),
        Value::bool(attbyval),
        Value::text(String::from(attalign)),
        Value::text("p"),
        Value::text(""),
        Value::bool(column.not_null),
        Value::bool(false),
        Value::bool(false),
        Value::text(""),
        Value::text(""),
        Value::bool(false),
        Value::bool(true),
        Value::int(0),
        Value::oid(100),
        Value::NULL,
        Value::NULL,
        Value::NULL,
        Value::NULL,
        Value::oid(1_249),
        Value::int(0),
      ]
    })
    .collect()
}

/// Indexes exposed for a table, synthesizing a virtual PK index entry if `index_li` omits it.
pub(crate) fn effective_index_li(
  table: &TableSnapshot,
  oid_map: &DerivedOidMap,
) -> Vec<(IndexMeta, bool)> {
  let pk = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey);
  let matches_pk = |idx: &IndexMeta| {
    pk.is_some_and(|pk| {
      idx.name.as_str() == pk.name.as_str()
        || (idx.unique && !pk.col_li.is_empty() && idx.key_col_li == pk.col_li)
    })
  };
  let mut out: Vec<(IndexMeta, bool)> = table
    .meta
    .index_li
    .iter()
    .map(|idx| (idx.clone(), matches_pk(idx)))
    .collect();
  if let Some(pk) = pk
    && !out.iter().any(|(_, is_pk)| *is_pk)
  {
    let pk_oid = oid_map.pk_index(table.meta.pg_oid).unwrap_or(0);
    let mut idx = IndexMeta::new(
      IndexId::new(u64::from(pk_oid)),
      pk.name.as_str(),
      pk_oid,
      pk.col_li.clone(),
    );
    idx.unique = true;
    out.push((idx, true));
  }
  out
}

fn index_row(table: &TableSnapshot, inner: usize, oid_map: &DerivedOidMap) -> Option<(Row, usize)> {
  let idx_li = effective_index_li(table, oid_map);
  let (index, is_primary) = idx_li.get(inner)?;
  let mut key_text = String::new();
  for (slot, col) in index.key_col_li.iter().enumerate() {
    if slot != 0 {
      key_text.push(' ');
    }
    let _ = write!(key_text, "{}", col.get());
  }
  Some((
    vec![
      Value::oid(index.pg_oid),
      Value::oid(table.meta.pg_oid),
      Value::int((index.key_col_li.len() + index.include_col_li.len()) as i64),
      Value::int(index.key_col_li.len() as i64),
      Value::bool(index.unique),
      Value::bool(index.nulls_not_distinct),
      Value::bool(*is_primary),
      Value::bool(false),
      Value::bool(true),
      Value::bool(false),
      Value::bool(index.state.is_public()),
      Value::bool(false),
      Value::bool(true),
      Value::bool(true),
      Value::bool(false),
      Value::text(key_text),
      Value::text("0"),
      Value::text("0"),
      Value::text("0"),
      Value::NULL,
      Value::NULL,
    ],
    inner + 1,
  ))
}

fn constraint_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let constraint = table.meta.constraint_li.get(inner)?;
  let mut col_text = String::new();
  for (slot, col) in constraint.col_li.iter().enumerate() {
    if slot != 0 {
      col_text.push(' ');
    }
    let _ = write!(col_text, "{}", col.get());
  }
  let conindid = if matches!(
    constraint.kind,
    ConstraintKind::PrimaryKey | ConstraintKind::Unique
  ) {
    table
      .meta
      .index_li
      .iter()
      .find(|idx| {
        idx.name.as_str() == constraint.name.as_str()
          || (idx.unique && !constraint.col_li.is_empty() && idx.key_col_li == constraint.col_li)
      })
      .map(|idx| idx.pg_oid)
      .or_else(|| {
        (constraint.kind == ConstraintKind::PrimaryKey)
          .then(|| oid_map.pk_index(table.meta.pg_oid))
          .flatten()
      })
      .unwrap_or(0)
  } else {
    0
  };
  let (confrelid, confkey_text) = if constraint.kind == ConstraintKind::ForeignKey {
    resolve_fk_target(source, scope, table, constraint)
  } else {
    (0, String::new())
  };
  let expr = constraint
    .expr_raw
    .as_deref()
    .map(|raw| String::from_utf8_lossy(raw).into_owned());
  Some((
    vec![
      Value::oid(
        oid_map
          .constraint(table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      Value::text(constraint.name.as_str()),
      Value::oid(schema_pg_oid(table.meta.schema_id)),
      Value::text(String::from(constraint.kind.as_char())),
      Value::bool(false),
      Value::bool(false),
      Value::bool(true),
      Value::oid(table.meta.pg_oid),
      Value::oid(0),
      Value::oid(conindid),
      Value::oid(0),
      Value::oid(confrelid),
      Value::text(" "),
      Value::text(" "),
      Value::text(" "),
      Value::bool(true),
      Value::int(0),
      Value::bool(false),
      Value::text(col_text),
      Value::text(confkey_text),
      Value::text(""),
      Value::text(""),
      Value::text(""),
      Value::text(""),
      Value::text(""),
      expr.map_or(Value::NULL, Value::Text),
      Value::bool(constraint.conenforced),
      Value::bool(constraint.conperiod),
      Value::oid(2_606),
      Value::int(0),
    ],
    inner + 1,
  ))
}

fn resolve_fk_target<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  constraint: &ConstraintMeta,
) -> (u32, String) {
  let Some(fk) = table.fk_li.iter().find(|fk| {
    fk.name.as_str() == constraint.name.as_str()
      || (!constraint.col_li.is_empty() && fk.col_li == constraint.col_li)
  }) else {
    return (0, String::new());
  };
  let ref_schema_id = match &fk.ref_schema {
    Some(name) => {
      let mut found = None;
      let mut idx = 0;
      while let Some(schema) = source.schema_at(scope.tenant, scope.db, idx) {
        if schema.name.as_str().eq_ignore_ascii_case(name.as_str()) {
          found = Some(schema.schema_id);
          break;
        }
        idx += 1;
      }
      found.unwrap_or(table.meta.schema_id)
    }
    None => table.meta.schema_id,
  };
  let Some(ref_table) =
    source.table_by_name(scope.tenant, scope.db, ref_schema_id, fk.ref_table.as_str())
  else {
    return (0, String::new());
  };
  let mut confkey_text = String::new();
  for col_name in &fk.ref_col_name_li {
    if let Some(col) = ref_table
      .meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str() == col_name.as_str())
    {
      if !confkey_text.is_empty() {
        confkey_text.push(' ');
      }
      let _ = write!(confkey_text, "{}", col.col_id.get());
    }
  }
  (ref_table.meta.pg_oid, confkey_text)
}

fn attrdef_row(
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let mut slot = inner;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if column.dropped {
      continue;
    }
    let Some(default_val) = &column.default_val else {
      continue;
    };
    return Some((
      vec![
        Value::oid(
          oid_map
            .attr(table.meta.pg_oid, column.col_id.get())
            .unwrap_or(0),
        ),
        Value::oid(table.meta.pg_oid),
        Value::int(i64::from(column.col_id.get())),
        Value::text(attrdef_sql_text(default_val, column.attgenerated)),
      ],
      slot,
    ));
  }
  None
}

fn attrdef_sql_text(value: &OwnedDatum, generated: GeneratedKind) -> String {
  match (value, generated) {
    (OwnedDatum::Text(expr), GeneratedKind::Stored | GeneratedKind::Virtual) => {
      expr.as_str().to_owned()
    }
    (OwnedDatum::Text(raw), GeneratedKind::None) => {
      format!("'{}'", raw.as_str().replace('\'', "''"))
    }
    (OwnedDatum::Bool(v), _) => v.to_string(),
    (OwnedDatum::Int1(v), _) => v.to_string(),
    (OwnedDatum::Int2(v), _) => v.to_string(),
    (OwnedDatum::Int4(v), _) => v.to_string(),
    (OwnedDatum::Int8(v), _) => v.to_string(),
    (OwnedDatum::Int128(v), _) => v.to_string(),
    (OwnedDatum::Uint1(v), _) => v.to_string(),
    (OwnedDatum::Uint2(v), _) => v.to_string(),
    (OwnedDatum::Uint4(v), _) => v.to_string(),
    (OwnedDatum::Uint8(v), _) => v.to_string(),
    (OwnedDatum::Uint128(v), _) => v.to_string(),
    (OwnedDatum::Oid(v), _) => v.to_string(),
    (OwnedDatum::Float4(v), _) => v.to_string(),
    (OwnedDatum::Float8(v), _) => v.to_string(),
    (OwnedDatum::Numeric(v), _) => v.to_string(),
    (OwnedDatum::Null, _) => String::from("NULL"),
    _ => format!("{value:?}"),
  }
}

fn policy_cmd_char(command: anydb_parser::PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "*",
    PolicyCommand::Select => "r",
    PolicyCommand::Insert => "a",
    PolicyCommand::Update => "w",
    PolicyCommand::Delete => "d",
  }
}

fn policy_cmd_name(command: anydb_parser::PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "ALL",
    PolicyCommand::Select => "SELECT",
    PolicyCommand::Insert => "INSERT",
    PolicyCommand::Update => "UPDATE",
    PolicyCommand::Delete => "DELETE",
  }
}

fn policy_role_text(policy: &anydb_plan::PolicyMeta) -> String {
  if policy.role_li.is_empty() {
    return String::from("0");
  }
  let mut out = String::new();
  for role in &policy.role_li {
    if !out.is_empty() {
      out.push(',');
    }
    out.push_str(role.as_str());
  }
  out
}

/// PostgreSQL array notation used by `pg_policies.roles`.
fn policy_view_role_text(policy: &anydb_plan::PolicyMeta) -> String {
  let mut out = String::from("{");
  if policy.role_li.is_empty() {
    out.push_str("public");
  } else {
    for (index, role) in policy.role_li.iter().enumerate() {
      if index != 0 {
        out.push(',');
      }
      out.push_str(role.as_str());
    }
  }
  out.push('}');
  out
}

fn policy_row(
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      Value::oid(oid_map.policy(table.meta.pg_oid, inner as u32).unwrap_or(0)),
      Value::text(policy.name.as_str()),
      Value::oid(table.meta.pg_oid),
      Value::text(policy_cmd_char(policy.command)),
      Value::bool(policy.permissive),
      Value::text(policy_role_text(policy)),
      policy
        .using_expr
        .as_ref()
        .map_or(Value::NULL, |text| Value::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(Value::NULL, |text| Value::text(text.as_str())),
    ],
    inner + 1,
  ))
}

fn policy_view_row(table: &TableSnapshot, inner: usize, schema: &str) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      Value::text(schema),
      Value::text(table.meta.name.as_str()),
      Value::text(policy.name.as_str()),
      Value::text(if policy.permissive {
        "PERMISSIVE"
      } else {
        "RESTRICTIVE"
      }),
      Value::text(policy_view_role_text(policy)),
      Value::text(policy_cmd_name(policy.command)),
      policy
        .using_expr
        .as_ref()
        .map_or(Value::NULL, |text| Value::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(Value::NULL, |text| Value::text(text.as_str())),
    ],
    inner + 1,
  ))
}

/// `pg_trigger` rows for one table: internal foreign-key triggers first, then
/// user-defined triggers in definition order.
fn trigger_row<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let fk_cnt = table.fk_li.len();
  if inner < fk_cnt {
    let fk = &table.fk_li[inner];
    return Some((
      vec![
        Value::oid(
          row_ctx
            .oid_map
            .trigger(table.meta.pg_oid, inner as u32)
            .unwrap_or(0),
        ),
        Value::oid(table.meta.pg_oid),
        Value::oid(0),
        Value::text(format!("RI_ConstraintTrigger_{}", fk.name.as_str())),
        Value::oid(0),
        Value::int(29),
        Value::text("O"),
        Value::bool(true),
        Value::oid(0),
        Value::oid(0),
        Value::oid(0),
        Value::bool(false),
        Value::bool(false),
        Value::int(0),
        Value::text("0"),
        Value::text(String::new()),
        Value::NULL,
        Value::NULL,
        Value::NULL,
      ],
      inner + 1,
    ));
  }
  let slot = inner - fk_cnt;
  let trigger = row_ctx
    .source
    .trigger_li(row_ctx.scope.tenant, row_ctx.scope.db)
    .into_iter()
    .filter(|trigger| trigger.table_oid == table.meta.pg_oid)
    .nth(slot)?;
  Some((user_trigger_row(&trigger), inner + 1))
}

/// One user-defined `pg_trigger` row.
fn user_trigger_row(trigger: &TriggerMeta) -> Row {
  vec![
    Value::oid(trigger.oid),
    Value::oid(trigger.table_oid),
    Value::oid(0),
    Value::text(trigger.name.as_str()),
    Value::oid(trigger.function_oid),
    Value::int(i64::from(trigger.tgtype())),
    Value::text(String::from(trigger.enabled)),
    Value::bool(false),
    Value::oid(0),
    Value::oid(0),
    Value::oid(0),
    Value::bool(false),
    Value::bool(false),
    Value::int(trigger.arg_li.len() as i64),
    Value::text("0"),
    Value::text(trigger.arg_li.join(" ")),
    trigger
      .when_expr
      .as_ref()
      .map_or(Value::NULL, |text| Value::text(text.as_str())),
    Value::NULL,
    Value::NULL,
  ]
}

fn stat_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    Value::oid(meta.pg_oid),
    Value::text(schema),
    Value::text(meta.name.as_str()),
    Value::int(0),
    Value::NULL,
    Value::int(0),
    Value::int(0),
    Value::NULL,
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
  ]
}

fn statio_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    Value::oid(meta.pg_oid),
    Value::text(schema),
    Value::text(meta.name.as_str()),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
  ]
}

fn info_table_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  kind: InfoKind,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let schema = scan.schema_name(scope, table.meta.schema_id);
  match kind {
    InfoKind::Table => (inner == 0).then(|| {
      (
        vec![
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema),
          Value::text(table.meta.name.as_str()),
          Value::text("BASE TABLE"),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text("YES"),
          Value::text("NO"),
          Value::NULL,
        ],
        1,
      )
    }),
    InfoKind::Column => {
      let (column, next_inner) = active_col_from(table, inner)?;
      let ordinal = i64::from(column.col_id.get());
      Some((
        vec![
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema),
          Value::text(table.meta.name.as_str()),
          Value::text(column.name.as_str()),
          Value::int(ordinal),
          Value::NULL,
          Value::text(if column.not_null { "NO" } else { "YES" }),
          Value::text(info_schema_data_type(column.pg_type)),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text("pg_catalog"),
          Value::text(column.pg_type.name()),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text(ordinal.to_string()),
          Value::text("NO"),
          Value::text("NO"),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text(if matches!(column.attgenerated, GeneratedKind::None) {
            "NEVER"
          } else {
            "ALWAYS"
          }),
          Value::NULL,
          Value::text("YES"),
        ],
        next_inner,
      ))
    }
    InfoKind::TableConstraint => {
      let constraint = table.meta.constraint_li.get(inner)?;
      Some((
        vec![
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema.clone()),
          Value::text(constraint.name.as_str()),
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema),
          Value::text(table.meta.name.as_str()),
          Value::text(constraint_kind_name(constraint.kind)),
          Value::text("NO"),
          Value::text("NO"),
          Value::text(if constraint.conenforced { "YES" } else { "NO" }),
        ],
        inner + 1,
      ))
    }
    InfoKind::KeyColumnUsage => {
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate().skip(inner) {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey
            | ConstraintKind::Unique
            | ConstraintKind::ForeignKey
            | ConstraintKind::Exclusion
        ) {
          continue;
        }
        let Some(&col_id) = constraint.col_li.first() else {
          continue;
        };
        let row = vec![
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema.clone()),
          Value::text(constraint.name.as_str()),
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema),
          Value::text(table.meta.name.as_str()),
          Value::text(
            table
              .meta
              .column(col_id)
              .map_or_else(String::new, |col| col.name.to_string()),
          ),
          Value::int(1),
          Value::NULL,
        ];
        return Some((row, slot + 1));
      }
      None
    }
    InfoKind::CheckConstraint => {
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate().skip(inner) {
        if !matches!(constraint.kind, ConstraintKind::Check) {
          continue;
        }
        let clause = constraint
          .expr_raw
          .as_deref()
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
          .unwrap_or_default();
        let row = vec![
          Value::text(scan.ctx.session.db_name.clone()),
          Value::text(schema),
          Value::text(constraint.name.as_str()),
          Value::text(clause),
        ];
        return Some((row, slot + 1));
      }
      None
    }
    InfoKind::View => None,
    _ => None,
  }
}

fn info_static_row_li<S: MetaSource>(
  kind: InfoKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
) -> Vec<Row> {
  match kind {
    InfoKind::Routine => PROC_LI
      .iter()
      .filter(|row| row.kind != 'a')
      .map(|row| {
        vec![
          Value::text(ctx.session.db_name.clone()),
          Value::text(PG_CATALOG),
          Value::text(format!("{}", row.oid)),
          Value::text(ctx.session.db_name.clone()),
          Value::text(PG_CATALOG),
          Value::text(row.name),
          Value::text(if row.kind == 'p' {
            "PROCEDURE"
          } else {
            "FUNCTION"
          }),
          Value::text("text"),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text("EXTERNAL"),
          Value::text(row.src),
          Value::NULL,
          Value::text("internal"),
          Value::NULL,
          Value::text("YES"),
          Value::text("READS"),
          Value::text("YES"),
          Value::NULL,
          Value::text("YES"),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::text("INVOKER"),
          Value::NULL,
        ]
      })
      .collect(),
    InfoKind::Parameter => PROC_LI
      .iter()
      .filter(|row| row.kind != 'a')
      .flat_map(|row| {
        row.arg_li.iter().enumerate().map(move |(index, oid)| {
          vec![
            Value::text(ctx.session.db_name.clone()),
            Value::text(PG_CATALOG),
            Value::text(format!("{}", row.oid)),
            Value::int(index as i64 + 1),
            Value::text("IN"),
            Value::text("NO"),
            Value::text("NO"),
            Value::NULL,
            Value::text(
              type_by_oid(*oid).map_or_else(|| String::from("text"), |ty| String::from(ty.name)),
            ),
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
          ]
        })
      })
      .collect(),
    InfoKind::RoleTableGrant => {
      let mut row_li = Vec::new();
      let mut index = 0;
      while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
        let schema = source
          .schema_by_id(scope.tenant, scope.db, table.meta.schema_id)
          .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
        for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
          row_li.push(vec![
            Value::text("pg_database_owner"),
            Value::text(ctx.session.user_name.clone()),
            Value::text(ctx.session.db_name.clone()),
            Value::text(schema.clone()),
            Value::text(table.meta.name.as_str()),
            Value::text(privilege),
            Value::text("NO"),
            Value::text(if privilege == "SELECT" { "YES" } else { "NO" }),
          ]);
        }
        index += 1;
      }
      row_li
    }
    _ => Vec::new(),
  }
}

fn constraint_kind_name(kind: ConstraintKind) -> &'static str {
  match kind {
    ConstraintKind::Check => "CHECK",
    ConstraintKind::ForeignKey => "FOREIGN KEY",
    ConstraintKind::PrimaryKey => "PRIMARY KEY",
    ConstraintKind::Unique => "UNIQUE",
    ConstraintKind::Trigger => "TRIGGER",
    ConstraintKind::Exclusion => "EXCLUDE",
    ConstraintKind::NotNull => "NOT NULL",
  }
}

/// Number of rows a full scan yields, used by tests.
pub fn count_row<S: MetaSource>(
  spec: &'static RelationSpec,
  source: &S,
  ctx: &SysContext,
) -> usize {
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none())
    .collect()
    .len()
}

/// Builds a billing scan for one OID.
pub fn billing_scan<'s, S: MetaSource>(
  oid: u32,
  source: &'s S,
  ctx: &'s SysContext,
) -> Option<VirtualSysTableScan<'s, S>> {
  let spec = relation_by_oid(oid)?;
  Some(VirtualSysTableScan::new(spec, source, ctx, Lookup::none()))
}

fn activity_row<S: MetaSource>(source: &S, ctx: &SysContext) -> Row {
  let scope = Scope {
    tenant: ctx.session.tenant_id,
    db: ctx.session.db_id,
  };
  vec![
    Value::oid(database_oid(source, scope)),
    Value::text(ctx.session.db_name.clone()),
    Value::int(i64::from(ctx.backend_pid)),
    Value::NULL,
    Value::oid(ctx.session.role_id.get() as u32),
    Value::text(ctx.session.user_name.clone()),
    Value::text(
      ctx
        .setting_li
        .iter()
        .find(|(name, _)| name == "application_name")
        .map_or("", |(_, value)| value.as_str()),
    ),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::int(ctx.now_ts),
    Value::NULL,
    Value::int(ctx.now_ts),
    Value::int(ctx.now_ts),
    Value::NULL,
    Value::NULL,
    Value::text("active"),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::text(""),
    Value::text("client backend"),
  ]
}

fn gssapi_row(ctx: &SysContext) -> Row {
  vec![
    Value::int(i64::from(ctx.backend_pid)),
    Value::bool(false),
    Value::NULL,
    Value::bool(false),
    Value::bool(false),
  ]
}

fn ssl_row(ctx: &SysContext) -> Row {
  vec![
    Value::int(i64::from(ctx.backend_pid)),
    Value::bool(false),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
  ]
}

/// Builds one `pg_stat_replication` row for the calling walsender.
fn replication_row(ctx: &SysContext) -> Row {
  vec![
    Value::int(i64::from(ctx.backend_pid)),
    Value::oid(ctx.session.role_id.get() as u32),
    Value::text(ctx.session.user_name.clone()),
    Value::text(setting_value(ctx, "application_name")),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::int(ctx.now_ts),
    Value::NULL,
    Value::text("streaming"),
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::NULL,
    Value::int(0),
    Value::text("async"),
    Value::int(ctx.now_ts),
  ]
}

fn setting_value(ctx: &SysContext, name: &str) -> String {
  ctx
    .setting_li
    .iter()
    .find(|(key, _)| key == name)
    .map_or_else(String::new, |(_, value)| value.clone())
}

/// `pg_stat_subscription_stats` is empty until a subscription records errors.
fn subscription_stats_row_li<S: MetaSource>(_source: &S, _ctx: &SysContext) -> Vec<Row> {
  Vec::new()
}

/// Renders a PostgreSQL text array literal.
fn text_array_literal(item_li: &[String]) -> String {
  let mut out = String::from("{");
  for (idx, item) in item_li.iter().enumerate() {
    if idx != 0 {
      out.push(',');
    }
    out.push('"');
    out.push_str(&item.replace('\\', "\\\\").replace('"', "\\\""));
    out.push('"');
  }
  out.push('}');
  out
}

/// Resolves one relation OID by schema and table name.
fn table_oid_by_name<S: MetaSource>(source: &S, scope: Scope, schema: &str, name: &str) -> u32 {
  let mut index = 0;
  while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
    if table.meta.name.as_str() == name
      && schema_name_for(source, scope, table.meta.schema_id) == schema
    {
      return table.meta.pg_oid;
    }
    index += 1;
  }
  0
}

/// `pg_publication` rows.
fn publication_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.tenant, scope.db) {
      row_li.push(vec![
        Value::oid(publication.oid),
        Value::text(publication.name),
        Value::oid(publication.owner_oid),
        Value::bool(publication.all_tables),
        Value::bool(true),
        Value::bool(true),
        Value::bool(true),
        Value::bool(true),
        Value::bool(false),
        Value::text("n"),
      ]);
    }
  }
  row_li
}

/// `pg_publication_tables` rows.
fn publication_table_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.tenant, scope.db) {
      if publication.all_tables {
        let mut table_index = 0;
        while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
          row_li.push(vec![
            Value::text(publication.name.as_str()),
            Value::text(schema_name_for(source, scope, table.meta.schema_id)),
            Value::text(table.meta.name.as_str()),
            Value::NULL,
            Value::NULL,
            Value::text("n"),
          ]);
          table_index += 1;
        }
        continue;
      }
      for table in &publication.table_li {
        row_li.push(vec![
          Value::text(publication.name.as_str()),
          Value::text(table.schema.as_str()),
          Value::text(table.name.as_str()),
          table
            .attnames
            .as_ref()
            .map_or(Value::NULL, |value| Value::text(value.as_str())),
          table
            .rowfilter
            .as_ref()
            .map_or(Value::NULL, |value| Value::text(value.as_str())),
          Value::text("n"),
        ]);
      }
    }
  }
  row_li
}

/// `pg_publication_rel` rows.
fn publication_rel_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.tenant, scope.db) {
      for (slot, table) in publication.table_li.iter().enumerate() {
        row_li.push(vec![
          Value::oid(
            publication
              .oid
              .saturating_add(slot as u32)
              .saturating_add(1),
          ),
          Value::oid(publication.oid),
          Value::oid(table_oid_by_name(source, scope, &table.schema, &table.name)),
          Value::NULL,
          Value::NULL,
        ]);
      }
    }
  }
  row_li
}

/// `pg_subscription` rows.
fn subscription_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let datoid = database_oid(source, scope);
    for subscription in source.subscription_li(scope.tenant, scope.db) {
      row_li.push(vec![
        Value::oid(subscription.oid),
        Value::oid(datoid),
        Value::text("0/0"),
        Value::text(subscription.name.as_str()),
        Value::oid(subscription.owner_oid),
        Value::bool(subscription.enabled),
        Value::bool(subscription.binary),
        Value::text("f"),
        Value::text("d"),
        Value::bool(false),
        Value::bool(true),
        Value::bool(false),
        Value::bool(false),
        Value::text(subscription.conninfo.as_str()),
        subscription
          .slot_name
          .as_ref()
          .map_or(Value::NULL, |name| Value::text(name.as_str())),
        Value::text("off"),
        Value::text(text_array_literal(&subscription.pub_li)),
        Value::text("any"),
      ]);
    }
  }
  row_li
}

/// `pg_subscription_rel` rows.
fn subscription_rel_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for subscription in source.subscription_li(scope.tenant, scope.db) {
      for publication in source.publication_li(scope.tenant, scope.db) {
        if !subscription
          .pub_li
          .iter()
          .any(|name| name.eq_ignore_ascii_case(&publication.name))
        {
          continue;
        }
        if publication.all_tables {
          let mut table_index = 0;
          while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
            row_li.push(vec![
              Value::oid(subscription.oid),
              Value::oid(table.meta.pg_oid),
              Value::text("r"),
              Value::text("0/0"),
            ]);
            table_index += 1;
          }
          continue;
        }
        for table in &publication.table_li {
          let relid = table_oid_by_name(source, scope, &table.schema, &table.name);
          if relid == 0 {
            continue;
          }
          row_li.push(vec![
            Value::oid(subscription.oid),
            Value::oid(relid),
            Value::text("r"),
            Value::text("0/0"),
          ]);
        }
      }
    }
  }
  row_li
}

/// `pg_replication_slots` rows.
fn replication_slot_row_li<S: MetaSource>(
  source: &S,
  _ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let datoid = database_oid(source, scope);
    for slot in source.replication_slot_li(scope.tenant, scope.db) {
      row_li.push(vec![
        Value::text(slot.name.as_str()),
        Value::text(slot.plugin.as_str()),
        Value::text(slot.slot_type.as_str()),
        Value::oid(if slot.datoid == 0 {
          datoid
        } else {
          slot.datoid
        }),
        slot
          .database
          .as_ref()
          .map_or(Value::NULL, |name| Value::text(name.as_str())),
        Value::bool(slot.temporary),
        Value::bool(slot.active),
        slot
          .active_pid
          .map_or(Value::NULL, |pid| Value::int(i64::from(pid))),
        Value::NULL,
        Value::NULL,
        Value::text(pg_lsn_text(slot.restart_lsn)),
        Value::text(pg_lsn_text(slot.confirmed_flush_lsn)),
        Value::NULL,
        Value::NULL,
        Value::bool(slot.two_phase),
        Value::NULL,
        slot.inactive_since.map_or(Value::NULL, Value::int),
        Value::bool(false),
        Value::NULL,
        Value::bool(slot.failover),
        Value::bool(false),
        Value::NULL,
      ]);
    }
  }
  row_li
}

/// `pg_stat_subscription` rows.
fn stat_subscription_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for subscription in source.subscription_li(scope.tenant, scope.db) {
      if !subscription.active {
        continue;
      }
      row_li.push(vec![
        Value::oid(subscription.oid),
        Value::text(subscription.name.as_str()),
        Value::text("apply"),
        Value::int(i64::from(subscription.worker_pid)),
        Value::NULL,
        Value::NULL,
        Value::text(pg_lsn_text(subscription.received_lsn)),
        Value::int(ctx.now_ts),
        Value::int(ctx.now_ts),
        Value::text(pg_lsn_text(subscription.latest_end_lsn)),
        Value::int(ctx.now_ts),
      ]);
    }
  }
  row_li
}

/// Renders a replication LSN in PostgreSQL `pg_lsn` text form.
fn pg_lsn_text(lsn: u64) -> String {
  format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// One `pg_depend` row per index that backs a primary-key or unique constraint.
fn depend_row_li<S: MetaSource>(source: &S, ctx: &SysContext, scope_li: &[Scope]) -> Vec<Row> {
  let oid_map = snapshot_oid_map(source, ctx);
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let index_li = effective_index_li(&table, &oid_map);
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate() {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique
        ) {
          continue;
        }
        let Some(con_oid) = oid_map.constraint(table.meta.pg_oid, slot as u32) else {
          continue;
        };
        let index_oid = index_li
          .iter()
          .find(|(index, _)| {
            index.name.as_str() == constraint.name.as_str()
              || (index.unique
                && !constraint.col_li.is_empty()
                && index.key_col_li == constraint.col_li)
          })
          .map(|(index, _)| index.pg_oid);
        let Some(index_oid) = index_oid else {
          continue;
        };
        row_li.push(vec![
          Value::oid(1_259),
          Value::oid(index_oid),
          Value::int(0),
          Value::oid(2_606),
          Value::oid(con_oid),
          Value::int(0),
          Value::text("i"),
        ]);
      }
      table_index += 1;
    }
  }
  row_li
}

/// One `pg_statio_all_sequences` row per visible sequence.
fn statio_sequence_row_li<S: MetaSource>(source: &S, ctx: &SysContext) -> Vec<Row> {
  let mut row_li = Vec::new();
  let oid_map = snapshot_oid_map(source, ctx);
  for (tenant, db) in ctx.scope_li(source) {
    let scope = Scope { tenant, db };
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(tenant, db, index) {
      row_li.push(vec![
        Value::oid(sequence_oid(&sequence, scope, index, &oid_map)),
        Value::text(schema_name_for(source, scope, sequence.schema_id)),
        Value::text(sequence.name.as_str()),
        Value::int(0),
        Value::int(0),
      ]);
      index += 1;
    }
  }
  row_li
}

/// `information_schema.sequences` row per visible sequence.
fn info_sequence_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
      row_li.push(vec![
        Value::text(ctx.session.db_name.clone()),
        Value::text(schema_name_for(source, scope, sequence.schema_id)),
        Value::text(sequence.name.as_str()),
        Value::text("bigint"),
        Value::int(64),
        Value::int(2),
        Value::int(0),
        Value::text("1"),
        Value::text("1"),
        Value::text(i64::MAX.to_string()),
        Value::text("1"),
        Value::text("NO"),
      ]);
      index += 1;
    }
  }
  row_li
}

/// `information_schema.triggers` rows for foreign-key triggers and user triggers.
fn info_trigger_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      let schema = schema_name_for(source, scope, table.meta.schema_id);
      for fk in &table.fk_li {
        for (event, order) in [("INSERT", 1), ("UPDATE", 2), ("DELETE", 3)] {
          row_li.push(vec![
            Value::text(ctx.session.db_name.clone()),
            Value::text(schema.clone()),
            Value::text(format!("RI_ConstraintTrigger_{}_{order}", fk.name.as_str())),
            Value::text(event),
            Value::text(ctx.session.db_name.clone()),
            Value::text(schema.clone()),
            Value::text(table.meta.name.as_str()),
            Value::int(order),
            Value::NULL,
            Value::text("RI_FKey_check()"),
            Value::text("ROW"),
            Value::text("AFTER"),
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::NULL,
            Value::int(ctx.now_ts),
          ]);
        }
      }
      index += 1;
    }
    for trigger in source.trigger_li(scope.tenant, scope.db) {
      let Some(table) = source.table_by_oid(scope.tenant, scope.db, trigger.table_oid) else {
        continue;
      };
      let schema = schema_name_for(source, scope, table.meta.schema_id);
      let timing = match trigger.timing {
        'B' => "BEFORE",
        'I' => "INSTEAD OF",
        _ => "AFTER",
      };
      for event in &trigger.event_li {
        let event_name = match event {
          'I' => "INSERT",
          'U' => "UPDATE",
          'D' => "DELETE",
          'T' => "TRUNCATE",
          _ => continue,
        };
        row_li.push(vec![
          Value::text(ctx.session.db_name.clone()),
          Value::text(schema.as_str()),
          Value::text(trigger.name.as_str()),
          Value::text(event_name),
          Value::text(ctx.session.db_name.clone()),
          Value::text(schema.as_str()),
          Value::text(table.meta.name.as_str()),
          Value::int(1),
          trigger
            .when_expr
            .as_ref()
            .map_or(Value::NULL, |text| Value::text(text.as_str())),
          Value::text(format!("EXECUTE FUNCTION {}()", trigger.function)),
          Value::text(if trigger.for_each_row {
            "ROW"
          } else {
            "STATEMENT"
          }),
          Value::text(timing),
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::NULL,
          Value::int(ctx.now_ts),
        ]);
      }
    }
  }
  row_li
}

fn stat_database_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  scope: Scope,
  counter: &UsageCounter,
) -> Row {
  vec![
    Value::oid(database_oid(scan.source, scope)),
    Value::text(database_name(scan.source, &scan.ctx.session, scope)),
    Value::int(1),
    Value::int(counter.txn_commit_cnt as i64),
    Value::int(counter.txn_rollback_cnt as i64),
    Value::int(counter.kv_read_byte as i64),
    Value::int(counter.kv_read_byte as i64),
    Value::int(counter.row_read_cnt as i64),
    Value::int(counter.row_read_cnt as i64),
    Value::int(counter.row_write_cnt as i64),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::NULL,
    Value::NULL,
    Value::Float(0.0),
    Value::Float(0.0),
    Value::Float(counter.active_ms as f64),
    Value::Float(counter.active_ms as f64),
    Value::Float(0.0),
    Value::int(1),
    Value::int(0),
    Value::int(0),
    Value::int(0),
    Value::NULL,
  ]
}

fn info_schema_data_type(sql_type: SqlType) -> &'static str {
  match sql_type {
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "integer",
    SqlType::Int8 => "bigint",
    SqlType::Bool => "boolean",
    SqlType::Float4 => "real",
    SqlType::Float8 => "double precision",
    SqlType::Varchar => "character varying",
    SqlType::Bpchar => "character",
    SqlType::Timestamp => "timestamp without time zone",
    SqlType::TimestampTz => "timestamp with time zone",
    SqlType::Time => "time without time zone",
    SqlType::TimeTz => "time with time zone",
    SqlType::AnyArray => "ARRAY",
    other => other.name(),
  }
}
