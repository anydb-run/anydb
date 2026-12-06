//! Streaming virtual system table scanner.
//!
//! [`VirtualSysTableScan`] resolves an OID or `(relnamespace, relname)`
//! predicate to a single catalog point read before producing any row. Without
//! such a predicate it walks scopes one object at a time, emitting bounded
//! chunks, so memory stays constant while a schema with millions of tables is
//! enumerated.

use core::{
  cell::RefCell,
  fmt::{self, Write as _},
  future::Future,
  mem::{replace, take},
  pin::Pin,
};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, IndexId, OwnedDatum, RoleScope, SchemaId, SqlType, TenantId, TimeoutCeiling,
};
use anydb_catalog::{
  ConstraintKind, ConstraintMeta, EnumTypeMeta, GeneratedKind, IndexMeta, RoleMeta, TableMeta,
  oid_key,
};
use anydb_pg_err::OidMap;
use anydb_plan::{SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_sql_ir::PolicyCommand;
use hio::sync::Notify;
use ihash::{HashMap, HashSet};

use crate::{
  advisory::AdvisoryLockState,
  datum::{self, Row},
  dict::{self, DictRowList, PROC_LI, type_by_oid},
  error::{Error, Result},
  guc::GucState,
  oid::{DerivedOidMap, snapshot_oid_map},
  relation::{
    BillingKind, CatalogKind, DictKind, INFORMATION_SCHEMA, InfoKind, PG_CATALOG, RELATION_LI,
    RelKind, RelSource, RelationSpec, relation, relation_by_oid, relation_in,
  },
  source::{
    ExtensionMeta, MetaSource, RoutineMeta, SessionAuth, TriggerMeta, UsageBucket, UsageCounter,
    UsageSnapshot, schema_pg_oid,
  },
  usage,
};

/// Future returned by one distributed sequence reservation.
pub type SequenceRefillFuture = Pin<Box<dyn Future<Output = Result<()>>>>;

/// Hook reserving values for queued sequence requests.
#[derive(Clone)]
pub struct SequenceRefillHook(Rc<dyn Fn() -> SequenceRefillFuture>);

impl SequenceRefillHook {
  /// Wraps one reservation callback.
  pub fn new(callback: Rc<dyn Fn() -> SequenceRefillFuture>) -> Self {
    Self(callback)
  }

  /// Runs the wrapped reservation callback.
  pub fn call(&self) -> SequenceRefillFuture {
    (self.0)()
  }
}

impl fmt::Debug for SequenceRefillHook {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("SequenceRefillHook")
  }
}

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
  /// Shared session and transaction-local GUC overlay.
  pub(crate) guc: Rc<RefCell<GucState>>,
  /// Metering counters.
  pub usage: UsageSnapshot,
  /// Advisory lock table of the owning engine core.
  pub advisory: Option<Rc<RefCell<AdvisoryLockState>>>,
  /// Sequence counters of the owning engine core.
  pub sequence: Option<Rc<RefCell<crate::SequenceState>>>,
  /// Contended advisory lock notifier stashed for the async executor.
  pub advisory_wait: Rc<RefCell<Option<Rc<Notify>>>>,
  /// Callback reserving distributed sequence values on demand.
  pub(crate) sequence_refill: Option<SequenceRefillHook>,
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
      guc: Rc::new(RefCell::new(GucState::default())),
      usage: UsageSnapshot::default(),
      advisory: None,
      sequence: None,
      advisory_wait: Rc::new(RefCell::new(None)),
      sequence_refill: None,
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

  /// Attaches the distributed sequence reservation callback.
  #[must_use]
  pub fn with_sequence_refill(mut self, hook: SequenceRefillHook) -> Self {
    self.sequence_refill = Some(hook);
    self
  }

  /// Replaces the GUC list.
  pub fn with_setting_li(mut self, setting_li: Vec<(String, String)>) -> Self {
    self.setting_li = setting_li;
    self.guc = Rc::new(RefCell::new(GucState::default()));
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
    // A point lookup resolves its own derived OIDs on demand; building the
    // whole snapshot map here would cost four full catalog sweeps per query.
    let oid_map = match spec.source {
      RelSource::Catalog(kind) if needs_derived_oid(kind) && !point => {
        snapshot_oid_map(source, ctx)
      }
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
        State::Buffer { mut row_li, next } => {
          let row = row_li.get_mut(next).map(take);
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
                datum::text(self.ctx.session.db_name.clone()),
                datum::text(schema.name.as_str()),
                datum::text(self.ctx.session.user_name.clone()),
                OwnedDatum::Null,
                OwnedDatum::Null,
                OwnedDatum::Null,
                OwnedDatum::Null,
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
                  datum::text(self.ctx.session.db_name.clone()),
                  datum::text(schema),
                  datum::text(view.name.as_str()),
                  datum::text(
                    self
                      .source
                      .view_definition(pos.tenant, pos.db, view.view_id)
                      .unwrap_or_default(),
                  ),
                  datum::text("NONE"),
                  datum::text("YES"),
                  datum::text("YES"),
                  datum::text("NO"),
                  datum::text("NO"),
                  datum::text("NO"),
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
          let counter =
            self
              .ctx
              .usage
              .current_for(&self.ctx.session, pos.tenant, pos.db, self.ctx.now_ts);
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
        return Some(datum::typed_row(self.spec, row));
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
      let mut seen = HashSet::default();
      for scope in scope_li {
        if !ctx.session.admits(scope.tenant, scope.db) || !seen.insert(scope.tenant) {
          continue;
        }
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
        let counter = ctx
          .usage
          .current_for(&ctx.session, scope.tenant, scope.db, ctx.now_ts);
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
        let counter = ctx
          .usage
          .current_for(&ctx.session, scope.tenant, scope.db, ctx.now_ts);
        let mut day_bucket_li: Vec<UsageBucket> = Vec::new();
        let mut day_index = HashMap::default();
        for bucket in ctx
          .usage
          .bucket_li_for(&ctx.session, scope.tenant, scope.db, None)
        {
          let day = bucket.bucket_start.div_euclid(86_400) * 86_400;
          if let Some(slot) = day_index.get(&day).copied() {
            accumulate_bucket(&mut day_bucket_li[slot], bucket);
          } else {
            let mut acc = bucket.clone();
            acc.bucket_start = day;
            day_index.insert(day, day_bucket_li.len());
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
    let counter = ctx
      .usage
      .current_for(&ctx.session, scope.tenant, scope.db, ctx.now_ts);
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
    datum::int(tenant.get() as i64),
    datum::text(tenant_name(source, &ctx.session, tenant)),
    datum::int(db_cnt),
    datum::int(table_cnt as i64),
    datum::int(0),
    datum::int(storage_byte as i64),
    datum::int(index_byte as i64),
    datum::numeric_u128(byte_sec),
    datum::float(cpu_ms),
    datum::float(usage::cpu_hour(cpu_ms)),
    datum::int(active_ms as i64),
    datum::int(query_cnt as i64),
    datum::int(txn_commit_cnt as i64),
    datum::int(txn_rollback_cnt as i64),
    datum::int(row_read_cnt as i64),
    datum::int(row_write_cnt as i64),
    datum::int(kv_read_byte as i64),
    datum::int(kv_write_byte as i64),
    datum::int(period_start),
    datum::int(sec_micros(now_ts)),
  ]
}

/// Builds one per-database usage row with that database's own name.
fn database_usage_row<S: MetaSource>(source: &S, ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.tenant, scope.db, ctx.now_ts);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    datum::int(scope.tenant.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::text(database_name(source, &ctx.session, scope)),
    datum::int(table_count(source, scope.tenant, scope.db) as i64),
    datum::int(0),
    datum::int(counter.storage_byte as i64),
    datum::int(counter.index_byte as i64),
    datum::numeric_u128(byte_sec),
    datum::float(counter.cpu_ms),
    datum::float(usage::cpu_hour(counter.cpu_ms)),
    datum::int(counter.active_ms as i64),
    datum::int(counter.query_cnt as i64),
    datum::int(counter.txn_commit_cnt as i64),
    datum::int(counter.txn_rollback_cnt as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.kv_write_byte as i64),
    datum::int(period_start_ts(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// Builds one current-billing row using the lazy carry-forward byte-seconds.
fn current_row(ctx: &SysContext, scope: Scope) -> Row {
  let counter = ctx
    .usage
    .current_for(&ctx.session, scope.tenant, scope.db, ctx.now_ts);
  let byte_sec = counter.carried_byte_sec(ctx.now_ts);
  vec![
    datum::int(scope.tenant.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(period_start_day(ctx.now_ts)),
    datum::int(counter.storage_byte as i64),
    datum::int(counter.index_byte as i64),
    datum::float(byte_sec as f64 / usage::BYTE_SEC_PER_GB_MONTH),
    datum::float(byte_sec as f64 / usage::BYTE_SEC_PER_GIB_MONTH),
    datum::float(counter.cpu_ms),
    datum::float(usage::cpu_hour(counter.cpu_ms)),
    datum::int(counter.row_write_cnt as i64),
    datum::int(counter.query_cnt as i64),
  ]
}

fn hourly_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.tenant_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_micros(bucket.bucket_start)),
    datum::numeric_u128(bucket.storage_byte_sec),
    datum::float(bucket.cpu_ms),
    datum::float(usage::cpu_hour(bucket.cpu_ms)),
    datum::int(bucket.row_read_cnt as i64),
    datum::int(bucket.row_write_cnt as i64),
    datum::int(bucket.kv_read_byte as i64),
    datum::int(bucket.kv_write_byte as i64),
    datum::int(bucket.query_cnt as i64),
    datum::int(bucket.txn_commit_cnt as i64),
    datum::int(bucket.txn_rollback_cnt as i64),
  ]
}

fn daily_row(bucket: &UsageBucket) -> Row {
  vec![
    datum::int(bucket.tenant_id.get() as i64),
    datum::int(bucket.db_id.get() as i64),
    datum::int(sec_day(bucket.bucket_start)),
    datum::numeric_u128(bucket.storage_byte_sec),
    datum::float(bucket.cpu_ms),
    datum::float(usage::cpu_hour(bucket.cpu_ms)),
    datum::int(bucket.row_read_cnt as i64),
    datum::int(bucket.row_write_cnt as i64),
    datum::int(bucket.kv_read_byte as i64),
    datum::int(bucket.kv_write_byte as i64),
    datum::int(bucket.query_cnt as i64),
    datum::int(bucket.txn_commit_cnt as i64),
    datum::int(bucket.txn_rollback_cnt as i64),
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
    datum::int(scope.tenant.get() as i64),
    datum::int(scope.db.get() as i64),
    datum::int(if hourly {
      sec_micros(ctx.now_ts.div_euclid(3_600) * 3_600)
    } else {
      sec_day(ctx.now_ts)
    }),
    datum::numeric_u128(counter.carried_byte_sec(ctx.now_ts)),
    datum::float(counter.cpu_ms),
    datum::float(usage::cpu_hour(counter.cpu_ms)),
    datum::int(counter.row_read_cnt as i64),
    datum::int(counter.row_write_cnt as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.kv_write_byte as i64),
    datum::int(counter.query_cnt as i64),
    datum::int(counter.txn_commit_cnt as i64),
    datum::int(counter.txn_rollback_cnt as i64),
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

/// Calendar month start of `now_ts`, as Unix days.
fn period_start_day(now_ts: i64) -> i64 {
  month_start_day(now_ts.div_euclid(86_400))
}

/// Calendar month start of `now_ts`, as microseconds since the Unix epoch.
fn period_start_ts(now_ts: i64) -> i64 {
  period_start_day(now_ts)
    .saturating_mul(86_400)
    .saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to microseconds.
const fn sec_micros(second: i64) -> i64 {
  second.saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to Unix days.
const fn sec_day(second: i64) -> i64 {
  second.div_euclid(86_400)
}

/// Start of the Gregorian month containing `day` (Unix days).
fn month_start_day(day: i64) -> i64 {
  let (year, month, _) = civil_from_days(day);
  days_from_civil(year, month, 1)
}

/// Civil date of a Unix day.
fn civil_from_days(day: i64) -> (i64, i64, i64) {
  let z = day.saturating_add(719_468);
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day_of_month = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  (year + i64::from(month <= 2), month, day_of_month)
}

/// Unix day of a civil date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let year = year - i64::from(month <= 2);
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let yoe = year - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

fn table_count<S: MetaSource>(source: &S, tenant: TenantId, db: DatabaseId) -> u64 {
  source.table_count(tenant, db)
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
          row_li.retain(|row| matches!(row.first(), Some(OwnedDatum::Oid(val)) if *val == oid));
        }
        return State::Buffer { row_li, next: 0 };
      }
      if kind == DictKind::Proc {
        let mut row_li: Vec<Row> = PROC_LI.iter().map(proc_row).collect();
        for scope in scope_li {
          row_li.extend(
            source
              .routine_li(scope.tenant, scope.db)
              .iter()
              .map(routine_row),
          );
        }
        if let Some(oid) = lookup.oid {
          row_li.retain(|row| matches!(row.first(), Some(OwnedDatum::Oid(val)) if *val == oid));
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
      InfoKind::Table => State::Buffer {
        row_li: info_table_row_li(source, ctx, scope_li),
        next: 0,
      },
      InfoKind::KeyColumnUsage => State::Buffer {
        row_li: info_key_column_row_li(source, ctx, scope_li),
        next: 0,
      },
      InfoKind::ReferentialConstraint => State::Buffer {
        row_li: info_referential_row_li(source, ctx, scope_li),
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
    let Some(schema_id) = schema_id_from_pg_oid(namespace) else {
      return State::Done;
    };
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
fn extension_row(ext: ExtensionMeta) -> Row {
  vec![
    datum::oid(ext.oid),
    datum::text(ext.name),
    datum::oid(ext.owner),
    datum::oid(ext.schema_oid),
    datum::boolean(ext.relocatable),
    datum::text(ext.version),
    OwnedDatum::Null,
    OwnedDatum::Null,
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
      let Some(schema_id) = schema_id_from_pg_oid(oid) else {
        return State::Done;
      };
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
    CatalogKind::Index => index_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Constraint => constraint_oid_state(source, ctx, scope_li, oid),
    CatalogKind::AttrDef => attrdef_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Policy | CatalogKind::PolicyView => policy_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Trigger => trigger_oid_state(source, ctx, scope_li, oid),
    kind if is_table_oid_catalog(kind) => {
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
    CatalogKind::Extension => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .extension_li(scope.tenant, scope.db)
            .into_iter()
            .filter(|ext| ext.oid == oid)
            .map(extension_row),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::Publication => State::Buffer {
      row_li: publication_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    CatalogKind::PublicationTable => State::Done,
    CatalogKind::PublicationRel => State::Buffer {
      row_li: publication_rel_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    CatalogKind::Subscription => State::Buffer {
      row_li: subscription_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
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
      row_li: Vec::new(),
      next: 0,
    },
    CatalogKind::Extension => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .extension_li(scope.tenant, scope.db)
            .into_iter()
            .map(extension_row),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::AvailableExtensionView => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .available_extension_li(scope.tenant, scope.db)
            .into_iter()
            .map(|ext| {
              vec![
                datum::text(ext.name),
                datum::text(ext.default_version),
                ext
                  .installed_version
                  .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
                datum::text(ext.comment),
              ]
            }),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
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
      | CatalogKind::IndexView
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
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

/// Catalogs whose rows are addressed by their own table OID.
fn is_table_oid_catalog(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::TableView
      | CatalogKind::StatView
      | CatalogKind::StatAllTable
      | CatalogKind::StatUserTable
      | CatalogKind::StatioAllTable
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
  )
}

/// Point lookup of one index by its own `pg_class` OID.
fn index_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      if let Some(slot) = effective_index_li(&table, &oid_map)
        .iter()
        .position(|(index, _)| index.pg_oid == oid)
        && let Some((row, _)) = index_row(&table, slot, &oid_map)
      {
        return State::Buffer {
          row_li: vec![row],
          next: 0,
        };
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one constraint by its own derived or stored OID.
fn constraint_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      for slot in 0..table.meta.constraint_li.len() {
        if oid_map.constraint(scope.tenant, scope.db, table.meta.pg_oid, slot as u32) == Some(oid)
          && let Some((row, _)) = constraint_row(source, *scope, &table, slot, &oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one column default by its own derived OID.
fn attrdef_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      for slot in 0..table.meta.column_li.len() {
        let column = &table.meta.column_li[slot];
        if !column.dropped
          && column.default_val.is_some()
          && oid_map.attr(
            scope.tenant,
            scope.db,
            table.meta.pg_oid,
            column.col_id.get(),
          ) == Some(oid)
          && let Some((row, _)) = attrdef_row(&table, slot, &oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one row-security policy by its own derived OID.
fn policy_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      for slot in 0..table.policy_li.len() {
        if oid_map.policy(scope.tenant, scope.db, table.meta.pg_oid, slot as u32) == Some(oid)
          && let Some((row, _)) = policy_row(source, &table, slot, scope, &oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one user or foreign-key trigger by its own OID.
fn trigger_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    if let Some(trigger) = source
      .trigger_li(scope.tenant, scope.db)
      .into_iter()
      .find(|trigger| trigger.oid == oid)
    {
      return State::Buffer {
        row_li: vec![user_trigger_row(&trigger)],
        next: 0,
      };
    }
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let row_ctx = TableRowCtx {
        kind: CatalogKind::Trigger,
        source,
        scope: *scope,
        ctx,
        oid_map: &oid_map,
      };
      for slot in 0..table.fk_li.len() {
        if oid_map.trigger(scope.tenant, scope.db, table.meta.pg_oid, slot as u32) == Some(oid)
          && let Some((row, _)) = trigger_row(&row_ctx, &table, slot)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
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

fn schema_id_from_pg_oid(oid: u32) -> Option<SchemaId> {
  match oid {
    11 => Some(SchemaId::new(0)),
    2_200 => Some(SchemaId::new(1)),
    13_207 => Some(SchemaId::new(u64::MAX)),
    other if other >= 16_384 => Some(SchemaId::new(2 + u64::from(other.saturating_sub(16_384)))),
    _ => None,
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
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      datum::text(definition),
    ],
    CatalogKind::MatView => vec![
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      OwnedDatum::Null,
      datum::boolean(false),
      datum::boolean(true),
      datum::text(definition),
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
      datum::oid(oid),
      datum::oid(OidMap::INT8),
      datum::int(1),
      datum::int(1),
      datum::int(i64::MAX),
      datum::int(1),
      datum::int(1),
      datum::boolean(false),
    ],
    CatalogKind::SequenceView => vec![
      datum::text(schema),
      datum::text(sequence.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      datum::text("bigint"),
      datum::int(1),
      datum::int(1),
      datum::int(i64::MAX),
      datum::int(1),
      datum::boolean(false),
      datum::int(1),
      OwnedDatum::Null,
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
  let valid_until = role
    .valid_until_us
    .map_or(OwnedDatum::Null, OwnedDatum::Int8);
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![
      datum::text(role.name.as_str()),
      datum::oid(role.pg_oid),
      datum::boolean(role.can_create_db),
      datum::boolean(is_super),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
      valid_until,
      OwnedDatum::Null,
    ],
    (CatalogKind::Role, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
    ],
    (CatalogKind::AuthId, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      datum::int(conn_limit),
      OwnedDatum::Null,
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
      datum::text(user),
      datum::oid(role_id),
      datum::boolean(false),
      datum::boolean(is_super),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]],
    (CatalogKind::Role, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
    ]],
    (CatalogKind::AuthId, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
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
          datum::oid(db.pg_oid),
          datum::oid(0),
          datum::text(config),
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
          datum::oid(0),
          datum::oid(role.pg_oid),
          datum::text(config),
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
    datum::oid(db.pg_oid),
    datum::text(db.name.as_str()),
    datum::oid(role_pg_oid(source, scope.tenant, db.owner_role_id)),
    datum::int(i64::from(db.encoding)),
    datum::text(String::from(db.datlocprovider)),
    datum::boolean(false),
    datum::boolean(true),
    datum::boolean(false),
    datum::int(if db.max_conn == 0 {
      -1
    } else {
      i64::from(db.max_conn)
    }),
    datum::int(0),
    datum::int(0),
    datum::oid(1_663),
    datum::text(db.collate.as_str()),
    datum::text(db.ctype.as_str()),
    datum::text(db.datlocale.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

fn namespace_row<S: MetaSource>(source: &S, scope: Scope, schema: &SchemaMeta) -> Row {
  vec![
    datum::oid(schema_pg_oid(schema.schema_id)),
    datum::text(schema.name.as_str()),
    datum::oid(role_pg_oid(source, scope.tenant, schema.owner_role_id)),
    OwnedDatum::Null,
  ]
}

fn setting_row(name: &str, value: &str) -> Row {
  vec![
    datum::text(name),
    datum::text(value),
    OwnedDatum::Null,
    datum::text("Client Connection Defaults"),
    datum::text(name),
    OwnedDatum::Null,
    datum::text("user"),
    datum::text("string"),
    datum::text("default"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(value),
    datum::text(value),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::boolean(false),
  ]
}

fn dict_row(row_li: DictRowList, index: usize) -> Option<Row> {
  match row_li {
    DictRowList::Type(row_li) => row_li.get(index).map(type_row),
    DictRowList::Operator(row_li) => row_li.get(index).map(operator_row),
    DictRowList::Proc(row_li) => row_li.get(index).map(proc_row),
    DictRowList::Am(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(row.handler),
        datum::text(String::from(row.kind)),
      ]
    }),
    DictRowList::Cast(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.source),
        datum::oid(row.target),
        datum::oid(row.func),
        datum::text(String::from(row.context)),
        datum::text(String::from(row.method)),
      ]
    }),
    DictRowList::Language(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        datum::boolean(row.is_pl),
        datum::boolean(row.trusted),
        datum::oid(row.call),
        datum::oid(0),
        datum::oid(0),
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Collation(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
        datum::text(String::from(row.provider)),
        datum::boolean(true),
        datum::int(i64::from(row.encoding)),
        datum::text(row.collate),
        datum::text(row.ctype),
        datum::text(row.collate),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::TableSpace(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Aggregate(row_li) => row_li.get(index).map(|row| {
      let out = vec![
        datum::oid(row.func),
        datum::text(String::from(row.kind)),
        datum::int(i64::from(row.direct_arg_cnt)),
        datum::oid(row.transfn),
        datum::oid(row.finalfn),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::text("r"),
        datum::text("r"),
        datum::oid(0),
        datum::oid(row.transtype),
        datum::int(0),
        datum::oid(0),
        datum::int(0),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ];
      out
    }),
    DictRowList::Opclass(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
        datum::oid(0),
        datum::oid(row.intype),
        datum::boolean(row.is_default),
        datum::oid(0),
      ]
    }),
    DictRowList::Opfamily(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
      ]
    }),
    DictRowList::Amop(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.strategy)),
        datum::text(String::from(row.purpose)),
        datum::oid(row.operator),
        datum::oid(row.method),
        datum::oid(0),
      ]
    }),
    DictRowList::Amproc(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.num)),
        datum::oid(row.func),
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
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(nsp_oid),
    datum::int(10),
    datum::int(i64::from(row.len)),
    datum::boolean(row.byval),
    datum::text(String::from(row.typtype)),
    datum::text(String::from(row.category)),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(row.relid),
    datum::oid(row.elem),
    datum::oid(row.array),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.align)),
    datum::text(if row.storage < 0 { "x" } else { "p" }),
    datum::boolean(row.notnull),
    datum::oid(row.basetype),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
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
    datum::oid(oid),
    datum::text(typname),
    datum::oid(schema_pg_oid(item.schema_id)),
    datum::int(10),
    datum::int(-1),
    datum::boolean(false),
    datum::text(if array { "b" } else { "e" }),
    datum::text(if array { "A" } else { "E" }),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(0),
    datum::oid(if array { item.pg_oid } else { 0 }),
    datum::oid(if array { 0 } else { item.array_oid }),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text("i"),
    datum::text("p"),
    datum::boolean(false),
    datum::oid(0),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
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
    datum::oid(label.pg_oid),
    datum::oid(item.pg_oid),
    datum::float(f64::from(label.sort_order)),
    datum::text(label.name.as_str()),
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
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(11),
    datum::int(10),
    datum::text("b"),
    datum::boolean(row.can_merge),
    datum::boolean(row.can_hash),
    datum::oid(row.left),
    datum::oid(row.right),
    datum::oid(row.result),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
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
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(11),
    datum::int(10),
    datum::oid(row.lang),
    datum::float(1.0),
    datum::float(0.0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.kind)),
    datum::boolean(row.secdef),
    datum::boolean(false),
    datum::boolean(true),
    datum::boolean(row.retset()),
    datum::text(String::from(row.volatile)),
    datum::text("s"),
    datum::int(row.arg_li.len() as i64),
    datum::int(0),
    datum::oid(row.rettype),
    datum::text(arg_text),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(row.src),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

fn format_pg_text_array(item_li: &[String]) -> OwnedDatum {
  if item_li.is_empty() || item_li.iter().all(String::is_empty) {
    return OwnedDatum::Null;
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
  datum::text(out)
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
  let arg_name_text = format_pg_text_array(&row.arg_name_li);
  vec![
    datum::oid(row.oid),
    datum::text(row.name.as_str()),
    datum::oid(namespace_oid),
    datum::oid(10),
    datum::oid(row.lang),
    datum::float(1.0),
    datum::float(0.0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.kind)),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(row.strict),
    datum::boolean(row.retset),
    datum::text(String::from(row.volatile)),
    datum::text("s"),
    datum::int(row.arg_ty_li.len() as i64),
    datum::int(0),
    datum::oid(row.rettype),
    datum::text(arg_text),
    OwnedDatum::Null,
    OwnedDatum::Null,
    arg_name_text,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(row.src.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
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
        let def =
          anydb_pg_gen::pg_get_indexdef(schema, &table.meta, index, 0, false).unwrap_or_default();
        (
          vec![
            datum::text(schema),
            datum::text(table.meta.name.as_str()),
            datum::text(index.name.as_str()),
            OwnedDatum::Null,
            datum::text(def),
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
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(row_ctx.ctx.session.user_name.clone()),
          OwnedDatum::Null,
          datum::boolean(
            !table.meta.index_li.is_empty()
              || table
                .meta
                .constraint_li
                .iter()
                .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey),
          ),
          datum::boolean(false),
          datum::boolean(false),
          datum::boolean(table.meta.rls),
        ],
        1,
      )
    }),
    CatalogKind::Policy => policy_row(
      row_ctx.source,
      table,
      inner,
      &row_ctx.scope,
      row_ctx.oid_map,
    ),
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
              datum::oid(table.meta.pg_oid),
              datum::oid(index.pg_oid),
              datum::text(schema),
              datum::text(table.meta.name.as_str()),
              datum::text(index.name.as_str()),
              datum::int(0),
              OwnedDatum::Null,
              datum::int(0),
              datum::int(0),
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
              datum::oid(table.meta.pg_oid),
              datum::oid(index.pg_oid),
              datum::text(schema),
              datum::text(table.meta.name.as_str()),
              datum::text(index.name.as_str()),
              datum::int(0),
              datum::int(0),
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
    datum::oid(entry.oid),
    datum::text(entry.name),
    datum::oid(schema_pg_oid(entry.schema_id)),
    datum::oid(0),
    datum::oid(0),
    datum::int(10),
    datum::oid(entry.relam),
    datum::int(entry.relfilenode),
    datum::oid(0),
    datum::int(0),
    datum::float(-1.0),
    datum::int(0),
    datum::int(entry.relallfrozen),
    datum::oid(0),
    datum::boolean(entry.relhasindex),
    datum::boolean(false),
    datum::text(entry.relpersistence),
    datum::text(entry.relkind),
    datum::int(entry.relnatts as i64),
    datum::int(entry.relchecks as i64),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(entry.relrowsecurity),
    datum::boolean(entry.relforcerowsecurity),
    datum::boolean(true),
    datum::text(String::from(entry.relreplident)),
    datum::boolean(false),
    datum::oid(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::oid(1_259),
    datum::int(0),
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
    relam: 2,
    relfilenode: meta.phys_table_id,
    relallfrozen: meta.relallfrozen,
    relhasindex: !meta.index_li.is_empty()
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey),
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
    relrowsecurity: table.meta.rls,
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
      .sequence(scope.tenant, scope.db, sequence.schema_id, index as u32)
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
      relam: if matches!(spec.kind, RelKind::Table) {
        2
      } else {
        0
      },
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
  let wire_oid = OidMap::catalog_type_oid(
    column.pg_type,
    column.elem_type,
    column.enum_type_oid,
    array_oid,
  )
  .0;
  let type_row = type_by_oid(wire_oid);
  let attlen = type_row.map_or(-1, |row| row.len);
  let attbyval = type_row.is_some_and(|row| row.byval);
  let attalign = type_row.map_or('i', |row| row.align);
  Some((
    vec![
      datum::oid(table.meta.pg_oid),
      datum::text(column.name.as_str()),
      datum::oid(wire_oid),
      datum::int(-1),
      datum::int(i64::from(attlen)),
      datum::int(i64::from(column.col_id.get())),
      datum::int(0),
      datum::int(-1),
      datum::int(i64::from(column.typmod)),
      datum::boolean(attbyval),
      datum::text(String::from(attalign)),
      datum::text("p"),
      datum::text(""),
      datum::boolean(column.not_null),
      datum::boolean(column.default_val.is_some()),
      datum::boolean(false),
      datum::text(""),
      datum::text(generated),
      datum::boolean(column.dropped),
      datum::boolean(true),
      datum::int(0),
      datum::oid(collation_oid(column.pg_type)),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      datum::oid(1_249),
      datum::int(0),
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
      let wire_oid = OidMap::oid(column.sql_type).0;
      let type_row = type_by_oid(wire_oid);
      let attlen = type_row.map_or(-1, |row| row.len);
      let attbyval = type_row.is_some_and(|row| row.byval);
      let attalign = type_row.map_or('i', |row| row.align);
      vec![
        datum::oid(spec.oid),
        datum::text(column.name),
        datum::oid(wire_oid),
        datum::int(-1),
        datum::int(i64::from(attlen)),
        datum::int((idx + 1) as i64),
        datum::int(0),
        datum::int(-1),
        datum::int(-1),
        datum::boolean(attbyval),
        datum::text(String::from(attalign)),
        datum::text("p"),
        datum::text(""),
        datum::boolean(column.not_null),
        datum::boolean(false),
        datum::boolean(false),
        datum::text(""),
        datum::text(""),
        datum::boolean(false),
        datum::boolean(true),
        datum::int(0),
        datum::oid(collation_oid(column.sql_type)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::oid(1_249),
        datum::int(0),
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
    let pk_oid = oid_map
      .pk_index(table.meta.tenant_id, table.meta.db_id, table.meta.pg_oid)
      .unwrap_or(0);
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
  for (slot, col) in index
    .key_col_li
    .iter()
    .chain(index.include_col_li.iter())
    .enumerate()
  {
    if slot != 0 {
      key_text.push(' ');
    }
    let _ = write!(key_text, "{}", col.get());
  }
  Some((
    vec![
      datum::oid(index.pg_oid),
      datum::oid(table.meta.pg_oid),
      datum::int((index.key_col_li.len() + index.include_col_li.len()) as i64),
      datum::int(index.key_col_li.len() as i64),
      datum::boolean(index.unique),
      datum::boolean(index.nulls_not_distinct),
      datum::boolean(*is_primary),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(index.state.is_public()),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(true),
      datum::boolean(false),
      datum::text(key_text),
      datum::text("0"),
      datum::text("0"),
      datum::text("0"),
      OwnedDatum::Null,
      OwnedDatum::Null,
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
          .then(|| oid_map.pk_index(table.meta.tenant_id, table.meta.db_id, table.meta.pg_oid))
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
      datum::oid(
        oid_map
          .constraint(scope.tenant, scope.db, table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      datum::text(constraint.name.as_str()),
      datum::oid(schema_pg_oid(table.meta.schema_id)),
      datum::text(String::from(constraint.kind.as_char())),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::oid(table.meta.pg_oid),
      datum::oid(0),
      datum::oid(conindid),
      datum::oid(0),
      datum::oid(confrelid),
      datum::text(" "),
      datum::text(" "),
      datum::text(" "),
      datum::boolean(true),
      datum::int(0),
      datum::boolean(false),
      datum::text(col_text),
      datum::text(confkey_text),
      datum::text(""),
      datum::text(""),
      datum::text(""),
      datum::text(""),
      datum::text(""),
      expr.map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
      datum::boolean(constraint.conenforced),
      datum::boolean(constraint.conperiod),
      datum::oid(2_606),
      datum::int(0),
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
        datum::oid(
          oid_map
            .attr(
              table.meta.tenant_id,
              table.meta.db_id,
              table.meta.pg_oid,
              column.col_id.get(),
            )
            .unwrap_or(0),
        ),
        datum::oid(table.meta.pg_oid),
        datum::int(i64::from(column.col_id.get())),
        datum::text(attrdef_sql_text(default_val, column.attgenerated)),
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
    _ => datum::to_text(value).unwrap_or_else(|| String::from("NULL")),
  }
}

fn policy_cmd_char(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "*",
    PolicyCommand::Select => "r",
    PolicyCommand::Insert => "a",
    PolicyCommand::Update => "w",
    PolicyCommand::Delete => "d",
  }
}

fn policy_cmd_name(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "ALL",
    PolicyCommand::Select => "SELECT",
    PolicyCommand::Insert => "INSERT",
    PolicyCommand::Update => "UPDATE",
    PolicyCommand::Delete => "DELETE",
  }
}

fn policy_role_text<S: MetaSource>(
  source: &S,
  scope: &Scope,
  policy: &anydb_plan::PolicyMeta,
) -> String {
  if policy.role_li.is_empty() {
    return String::from("0");
  }
  let mut out = String::new();
  for role in &policy.role_li {
    let role_oid = role_pg_oid_by_name(source, *scope, role.as_str());
    if !out.is_empty() {
      out.push(' ');
    }
    let _ = write!(out, "{role_oid}");
  }
  out
}

/// OID of one tenant role by name, or `0` for `PUBLIC`.
fn role_pg_oid_by_name<S: MetaSource>(source: &S, scope: Scope, name: &str) -> u32 {
  let mut index = 0;
  while let Some(role) = source.role_at(scope.tenant, index) {
    if role.name.as_str().eq_ignore_ascii_case(name) {
      return role.pg_oid;
    }
    index += 1;
  }
  0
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

fn policy_row<S: MetaSource>(
  source: &S,
  table: &TableSnapshot,
  inner: usize,
  scope: &Scope,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::oid(
        oid_map
          .policy(scope.tenant, scope.db, table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      datum::text(policy.name.as_str()),
      datum::oid(table.meta.pg_oid),
      datum::text(policy_cmd_char(policy.command)),
      datum::boolean(policy.permissive),
      datum::text(policy_role_text(source, scope, policy)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    ],
    inner + 1,
  ))
}

fn policy_view_row(table: &TableSnapshot, inner: usize, schema: &str) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::text(schema),
      datum::text(table.meta.name.as_str()),
      datum::text(policy.name.as_str()),
      datum::text(if policy.permissive {
        "PERMISSIVE"
      } else {
        "RESTRICTIVE"
      }),
      datum::text(policy_view_role_text(policy)),
      datum::text(policy_cmd_name(policy.command)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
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
        datum::oid(
          row_ctx
            .oid_map
            .trigger(
              row_ctx.scope.tenant,
              row_ctx.scope.db,
              table.meta.pg_oid,
              inner as u32,
            )
            .unwrap_or(0),
        ),
        datum::oid(table.meta.pg_oid),
        datum::oid(0),
        datum::text(format!("RI_ConstraintTrigger_{}", fk.name.as_str())),
        datum::oid(0),
        datum::int(29),
        datum::text("O"),
        datum::boolean(true),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::int(0),
        datum::text("0"),
        datum::text(String::new()),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      inner + 1,
    ));
  }
  let slot = inner - fk_cnt;
  let trigger = row_ctx
    .source
    .trigger_li_for_table(row_ctx.scope.tenant, row_ctx.scope.db, table.meta.pg_oid)
    .into_iter()
    .nth(slot)?;
  Some((user_trigger_row(&trigger), inner + 1))
}

/// One user-defined `pg_trigger` row.
fn user_trigger_row(trigger: &TriggerMeta) -> Row {
  vec![
    datum::oid(trigger.oid),
    datum::oid(trigger.table_oid),
    datum::oid(0),
    datum::text(trigger.name.as_str()),
    datum::oid(trigger.function_oid),
    datum::int(i64::from(trigger.tgtype())),
    datum::text(String::from(trigger.enabled)),
    datum::boolean(false),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::boolean(false),
    datum::boolean(false),
    datum::int(trigger.arg_li.len() as i64),
    datum::text("0"),
    datum::text(trigger.arg_li.join(" ")),
    trigger
      .when_expr
      .as_ref()
      .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

fn stat_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    datum::oid(meta.pg_oid),
    datum::text(schema),
    datum::text(meta.name.as_str()),
    datum::int(0),
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
  ]
}

fn statio_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    datum::oid(meta.pg_oid),
    datum::text(schema),
    datum::text(meta.name.as_str()),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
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
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text("BASE TABLE"),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text("YES"),
          datum::text("NO"),
          OwnedDatum::Null,
        ],
        1,
      )
    }),
    InfoKind::Column => {
      let (column, next_inner) = active_col_from(table, inner)?;
      let ordinal = i64::from(column.col_id.get());
      Some((
        vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(column.name.as_str()),
          datum::int(ordinal),
          OwnedDatum::Null,
          datum::text(if column.not_null { "NO" } else { "YES" }),
          datum::text(info_schema_data_type(column.pg_type)),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text("pg_catalog"),
          datum::text(column.pg_type.name()),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(ordinal.to_string()),
          datum::text("NO"),
          datum::text("NO"),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(if matches!(column.attgenerated, GeneratedKind::None) {
            "NEVER"
          } else {
            "ALWAYS"
          }),
          OwnedDatum::Null,
          datum::text("YES"),
        ],
        next_inner,
      ))
    }
    InfoKind::TableConstraint => {
      let constraint = table.meta.constraint_li.get(inner)?;
      Some((
        vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema.clone()),
          datum::text(constraint.name.as_str()),
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(constraint_kind_name(constraint.kind)),
          datum::text("NO"),
          datum::text("NO"),
          datum::text(if constraint.conenforced { "YES" } else { "NO" }),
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
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema.clone()),
          datum::text(constraint.name.as_str()),
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(
            table
              .meta
              .column(col_id)
              .map_or_else(String::new, |col| col.name.to_string()),
          ),
          datum::int(1),
          OwnedDatum::Null,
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
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(constraint.name.as_str()),
          datum::text(clause),
        ];
        return Some((row, slot + 1));
      }
      None
    }
    InfoKind::View => None,
    _ => None,
  }
}

/// Builds one information-schema row by column name, filling unspecified
/// non-null columns with their type default.
fn named_row(schema: &str, name: &str, item_li: &[(&str, OwnedDatum)]) -> Row {
  let Some(spec) = relation_in(schema, name) else {
    return Vec::new();
  };
  spec
    .col_li
    .iter()
    .map(|column| {
      if let Some((_, value)) = item_li.iter().find(|(key, _)| *key == column.name) {
        return value.clone();
      }
      if column.not_null {
        default_datum(column.sql_type)
      } else {
        OwnedDatum::Null
      }
    })
    .collect()
}

fn default_datum(sql_type: SqlType) -> OwnedDatum {
  match sql_type {
    SqlType::Bool => OwnedDatum::Bool(false),
    SqlType::Float4 | SqlType::Float8 => datum::float(0.0),
    SqlType::Numeric => datum::numeric_u128(0),
    SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Xid
    | SqlType::Cid => datum::oid(0),
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => datum::int(0),
    _ => datum::text(""),
  }
}

/// Every base table and view in `information_schema.tables`.
fn info_table_row_li<S: MetaSource>(source: &S, ctx: &SysContext, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let schema = schema_name_for(source, *scope, table.meta.schema_id);
      row_li.push(named_row(
        INFORMATION_SCHEMA,
        "tables",
        &[
          ("table_catalog", datum::text(&ctx.session.db_name)),
          ("table_schema", datum::text(schema)),
          ("table_name", datum::text(table.meta.name.as_str())),
          ("table_type", datum::text("BASE TABLE")),
          ("is_insertable_into", datum::text("YES")),
        ],
      ));
      table_index += 1;
    }
    let mut view_index = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, view_index) {
      let schema = schema_name_for(source, *scope, view.schema_id);
      row_li.push(named_row(
        INFORMATION_SCHEMA,
        "tables",
        &[
          ("table_catalog", datum::text(&ctx.session.db_name)),
          ("table_schema", datum::text(schema)),
          ("table_name", datum::text(view.name.as_str())),
          ("table_type", datum::text("VIEW")),
          ("is_insertable_into", datum::text("NO")),
        ],
      ));
      view_index += 1;
    }
  }
  row_li
}

/// Every column of every primary-key, unique and foreign-key constraint.
fn info_key_column_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let schema = schema_name_for(source, *scope, table.meta.schema_id);
      for constraint in &table.meta.constraint_li {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::ForeignKey
        ) {
          continue;
        }
        for (ordinal, col_id) in constraint.col_li.iter().enumerate() {
          let Some(column) = table.meta.column(*col_id) else {
            continue;
          };
          row_li.push(named_row(
            INFORMATION_SCHEMA,
            "key_column_usage",
            &[
              ("constraint_catalog", datum::text(&ctx.session.db_name)),
              ("constraint_schema", datum::text(schema.as_str())),
              ("constraint_name", datum::text(constraint.name.as_str())),
              ("table_catalog", datum::text(&ctx.session.db_name)),
              ("table_schema", datum::text(schema.as_str())),
              ("table_name", datum::text(table.meta.name.as_str())),
              ("column_name", datum::text(column.name.as_str())),
              ("ordinal_position", datum::int((ordinal + 1) as i64)),
            ],
          ));
        }
      }
      table_index += 1;
    }
  }
  row_li
}

/// Every foreign-key constraint with its referenced unique constraint.
fn info_referential_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let schema = schema_name_for(source, *scope, table.meta.schema_id);
      for fk in &table.fk_li {
        let ref_schema_id = fk
          .ref_schema
          .as_ref()
          .and_then(|name| {
            let mut index = 0;
            while let Some(candidate) = source.schema_at(scope.tenant, scope.db, index) {
              if candidate.name.as_str().eq_ignore_ascii_case(name.as_str()) {
                return Some(candidate.schema_id);
              }
              index += 1;
            }
            None
          })
          .unwrap_or(table.meta.schema_id);
        let Some(ref_table) =
          source.table_by_name(scope.tenant, scope.db, ref_schema_id, fk.ref_table.as_str())
        else {
          continue;
        };
        let ref_schema = schema_name_for(source, *scope, ref_schema_id);
        let unique = ref_table
          .meta
          .constraint_li
          .iter()
          .find(|constraint| {
            matches!(
              constraint.kind,
              ConstraintKind::PrimaryKey | ConstraintKind::Unique
            )
          })
          .map_or_else(String::new, |constraint| constraint.name.to_string());
        row_li.push(named_row(
          INFORMATION_SCHEMA,
          "referential_constraints",
          &[
            ("constraint_catalog", datum::text(&ctx.session.db_name)),
            ("constraint_schema", datum::text(schema.as_str())),
            ("constraint_name", datum::text(fk.name.as_str())),
            (
              "unique_constraint_catalog",
              datum::text(&ctx.session.db_name),
            ),
            ("unique_constraint_schema", datum::text(ref_schema)),
            ("unique_constraint_name", datum::text(unique)),
            ("match_option", datum::text("NONE")),
            ("update_rule", datum::text("NO ACTION")),
            ("delete_rule", datum::text("NO ACTION")),
          ],
        ));
      }
      table_index += 1;
    }
  }
  row_li
}

fn schema_name_by_pg_oid<S: MetaSource>(source: &S, scope: Scope, oid: u32) -> String {
  let mut index = 0;
  while let Some(schema) = source.schema_at(scope.tenant, scope.db, index) {
    if schema_pg_oid(schema.schema_id) == oid {
      return schema.name.to_string();
    }
    index += 1;
  }
  String::from(PG_CATALOG)
}

struct RoutineInfo<'a> {
  db_name: &'a str,
  schema: &'a str,
  oid: u32,
  name: &'a str,
  kind: char,
  data_type: &'a str,
  src: &'a str,
  language: &'a str,
  volatile: char,
  is_null_call: bool,
}

fn routine_info_row(info: RoutineInfo<'_>) -> Row {
  let oid_text = info.oid.to_string();
  named_row(
    INFORMATION_SCHEMA,
    "routines",
    &[
      ("specific_catalog", datum::text(info.db_name)),
      ("specific_schema", datum::text(info.schema)),
      ("specific_name", datum::text(oid_text.as_str())),
      ("routine_catalog", datum::text(info.db_name)),
      ("routine_schema", datum::text(info.schema)),
      ("routine_name", datum::text(info.name)),
      (
        "routine_type",
        datum::text(if info.kind == 'p' {
          "PROCEDURE"
        } else {
          "FUNCTION"
        }),
      ),
      ("data_type", datum::text(info.data_type)),
      ("routine_body", datum::text("EXTERNAL")),
      ("routine_definition", datum::text(info.src)),
      ("external_language", datum::text(info.language)),
      (
        "is_deterministic",
        datum::text(if info.volatile == 'i' { "YES" } else { "NO" }),
      ),
      ("sql_data_access", datum::text("READS")),
      (
        "is_null_call",
        datum::text(if info.is_null_call { "YES" } else { "NO" }),
      ),
      ("schema_level_routine", datum::text("YES")),
      ("security_type", datum::text("INVOKER")),
    ],
  )
}

fn parameter_info_row(
  db_name: &str,
  schema: &str,
  oid: u32,
  ordinal: usize,
  name: Option<&str>,
  data_type: &str,
) -> Row {
  let oid_text = oid.to_string();
  let mut item_li = vec![
    ("specific_catalog", datum::text(db_name)),
    ("specific_schema", datum::text(schema)),
    ("specific_name", datum::text(oid_text.as_str())),
    ("ordinal_position", datum::int(ordinal as i64)),
    ("parameter_mode", datum::text("IN")),
    ("is_result", datum::text("NO")),
    ("as_locator", datum::text("NO")),
    ("data_type", datum::text(data_type)),
  ];
  if let Some(name) = name {
    item_li.push(("parameter_name", datum::text(name)));
  }
  named_row(INFORMATION_SCHEMA, "parameters", &item_li)
}

fn info_static_row_li<S: MetaSource>(
  kind: InfoKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
) -> Vec<Row> {
  match kind {
    InfoKind::Routine => {
      let mut row_li = Vec::new();
      for row in PROC_LI.iter().filter(|row| row.kind != 'a') {
        row_li.push(routine_info_row(RoutineInfo {
          db_name: &ctx.session.db_name,
          schema: PG_CATALOG,
          oid: row.oid,
          name: row.name,
          kind: row.kind,
          data_type: "text",
          src: row.src,
          language: "internal",
          volatile: row.volatile,
          is_null_call: true,
        }));
      }
      for (tenant, db) in ctx.scope_li(source) {
        let scope = Scope { tenant, db };
        for routine in source.routine_li(tenant, db) {
          let schema = schema_name_by_pg_oid(source, scope, routine.namespace_oid);
          let data_type = type_by_oid(routine.rettype)
            .map_or_else(|| String::from("text"), |ty| String::from(ty.name));
          let language = dict::LANGUAGE_LI
            .iter()
            .find(|lang| lang.oid == routine.lang)
            .map_or("sql", |lang| lang.name);
          row_li.push(routine_info_row(RoutineInfo {
            db_name: &ctx.session.db_name,
            schema: &schema,
            oid: routine.oid,
            name: routine.name.as_str(),
            kind: routine.kind,
            data_type: &data_type,
            src: routine.src.as_str(),
            language,
            volatile: routine.volatile,
            is_null_call: routine.strict,
          }));
        }
      }
      row_li
    }
    InfoKind::Parameter => {
      let mut row_li = Vec::new();
      for row in PROC_LI.iter().filter(|row| row.kind != 'a') {
        for (index, oid) in row.arg_li.iter().enumerate() {
          let data_type =
            type_by_oid(*oid).map_or_else(|| String::from("text"), |ty| String::from(ty.name));
          row_li.push(parameter_info_row(
            &ctx.session.db_name,
            PG_CATALOG,
            row.oid,
            index + 1,
            None,
            &data_type,
          ));
        }
      }
      for (tenant, db) in ctx.scope_li(source) {
        let scope = Scope { tenant, db };
        for routine in source.routine_li(tenant, db) {
          let schema = schema_name_by_pg_oid(source, scope, routine.namespace_oid);
          for (index, oid) in routine.arg_ty_li.iter().enumerate() {
            let data_type =
              type_by_oid(*oid).map_or_else(|| String::from("text"), |ty| String::from(ty.name));
            let name = routine.arg_name_li.get(index).map(String::as_str);
            row_li.push(parameter_info_row(
              &ctx.session.db_name,
              &schema,
              routine.oid,
              index + 1,
              name,
              &data_type,
            ));
          }
        }
      }
      row_li
    }
    InfoKind::RoleTableGrant => {
      let mut row_li = Vec::new();
      let mut index = 0;
      while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
        let schema = source
          .schema_by_id(scope.tenant, scope.db, table.meta.schema_id)
          .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
        for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
          row_li.push(vec![
            datum::text("pg_database_owner"),
            datum::text(ctx.session.user_name.clone()),
            datum::text(ctx.session.db_name.clone()),
            datum::text(schema.clone()),
            datum::text(table.meta.name.as_str()),
            datum::text(privilege),
            datum::text("NO"),
            datum::text(if privilege == "SELECT" { "YES" } else { "NO" }),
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
    datum::oid(database_oid(source, scope)),
    datum::text(ctx.session.db_name.clone()),
    datum::int(i64::from(ctx.backend_pid)),
    OwnedDatum::Null,
    datum::oid(ctx.session.role_id.get() as u32),
    datum::text(ctx.session.user_name.clone()),
    datum::text(
      ctx
        .setting_li
        .iter()
        .find(|(name, _)| name == "application_name")
        .map_or("", |(_, value)| value.as_str()),
    ),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text("active"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(""),
    datum::text("client backend"),
  ]
}

fn gssapi_row(ctx: &SysContext) -> Row {
  vec![
    datum::int(i64::from(ctx.backend_pid)),
    datum::boolean(false),
    OwnedDatum::Null,
    datum::boolean(false),
    datum::boolean(false),
  ]
}

fn ssl_row(ctx: &SysContext) -> Row {
  vec![
    datum::int(i64::from(ctx.backend_pid)),
    datum::boolean(false),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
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
        datum::oid(publication.oid),
        datum::text(publication.name),
        datum::oid(publication.owner_oid),
        datum::boolean(publication.all_tables),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(false),
        datum::text("n"),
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
            datum::text(publication.name.as_str()),
            datum::text(schema_name_for(source, scope, table.meta.schema_id)),
            datum::text(table.meta.name.as_str()),
            OwnedDatum::Null,
            OwnedDatum::Null,
            datum::text("n"),
          ]);
          table_index += 1;
        }
        continue;
      }
      for table in &publication.table_li {
        row_li.push(vec![
          datum::text(publication.name.as_str()),
          datum::text(table.schema.as_str()),
          datum::text(table.name.as_str()),
          table
            .attnames
            .as_ref()
            .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
          table
            .rowfilter
            .as_ref()
            .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
          datum::text("n"),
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
          datum::oid(
            publication
              .oid
              .saturating_add(slot as u32)
              .saturating_add(1),
          ),
          datum::oid(publication.oid),
          datum::oid(table_oid_by_name(source, scope, &table.schema, &table.name)),
          OwnedDatum::Null,
          datum::text(""),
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
        datum::oid(subscription.oid),
        datum::oid(datoid),
        datum::text("0/0"),
        datum::text(subscription.name.as_str()),
        datum::oid(subscription.owner_oid),
        datum::boolean(subscription.enabled),
        datum::boolean(subscription.binary),
        datum::text("f"),
        datum::text("d"),
        datum::boolean(false),
        datum::boolean(true),
        datum::boolean(false),
        datum::boolean(false),
        datum::text(subscription.conninfo.as_str()),
        subscription
          .slot_name
          .as_ref()
          .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
        datum::text("off"),
        datum::text(text_array_literal(&subscription.pub_li)),
        datum::text("any"),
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
              datum::oid(subscription.oid),
              datum::oid(table.meta.pg_oid),
              datum::text("r"),
              datum::text("0/0"),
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
            datum::oid(subscription.oid),
            datum::oid(relid),
            datum::text("r"),
            datum::text("0/0"),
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
        datum::text(slot.name.as_str()),
        datum::text(slot.plugin.as_str()),
        datum::text(slot.slot_type.as_str()),
        datum::oid(if slot.datoid == 0 {
          datoid
        } else {
          slot.datoid
        }),
        slot
          .database
          .as_ref()
          .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
        datum::boolean(slot.temporary),
        datum::boolean(slot.active),
        slot
          .active_pid
          .map_or(OwnedDatum::Null, |pid| datum::int(i64::from(pid))),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::text(pg_lsn_text(slot.restart_lsn)),
        datum::text(pg_lsn_text(slot.confirmed_flush_lsn)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::boolean(slot.two_phase),
        OwnedDatum::Null,
        slot
          .inactive_since
          .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
        datum::boolean(false),
        OwnedDatum::Null,
        datum::boolean(slot.failover),
        datum::boolean(false),
        OwnedDatum::Null,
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
        datum::oid(subscription.oid),
        datum::text(subscription.name.as_str()),
        datum::text("apply"),
        datum::int(i64::from(subscription.worker_pid)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::text(pg_lsn_text(subscription.received_lsn)),
        datum::int(sec_micros(ctx.now_ts)),
        datum::int(sec_micros(ctx.now_ts)),
        datum::text(pg_lsn_text(subscription.latest_end_lsn)),
        datum::int(sec_micros(ctx.now_ts)),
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
        let Some(con_oid) =
          oid_map.constraint(scope.tenant, scope.db, table.meta.pg_oid, slot as u32)
        else {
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
          datum::oid(1_259),
          datum::oid(index_oid),
          datum::int(0),
          datum::oid(2_606),
          datum::oid(con_oid),
          datum::int(0),
          datum::text("i"),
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
        datum::oid(sequence_oid(&sequence, scope, index, &oid_map)),
        datum::text(schema_name_for(source, scope, sequence.schema_id)),
        datum::text(sequence.name.as_str()),
        datum::int(0),
        datum::int(0),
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
        datum::text(ctx.session.db_name.clone()),
        datum::text(schema_name_for(source, scope, sequence.schema_id)),
        datum::text(sequence.name.as_str()),
        datum::text("bigint"),
        datum::int(64),
        datum::int(2),
        datum::int(0),
        datum::text("1"),
        datum::text("1"),
        datum::text(i64::MAX.to_string()),
        datum::text("1"),
        datum::text("NO"),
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
            datum::text(ctx.session.db_name.clone()),
            datum::text(schema.clone()),
            datum::text(format!("RI_ConstraintTrigger_{}_{order}", fk.name.as_str())),
            datum::text(event),
            datum::text(ctx.session.db_name.clone()),
            datum::text(schema.clone()),
            datum::text(table.meta.name.as_str()),
            datum::int(order),
            OwnedDatum::Null,
            datum::text("RI_FKey_check()"),
            datum::text("ROW"),
            datum::text("AFTER"),
            OwnedDatum::Null,
            OwnedDatum::Null,
            OwnedDatum::Null,
            OwnedDatum::Null,
            datum::int(sec_micros(ctx.now_ts)),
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
          datum::text(ctx.session.db_name.clone()),
          datum::text(schema.as_str()),
          datum::text(trigger.name.as_str()),
          datum::text(event_name),
          datum::text(ctx.session.db_name.clone()),
          datum::text(schema.as_str()),
          datum::text(table.meta.name.as_str()),
          datum::int(1),
          trigger
            .when_expr
            .as_ref()
            .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
          datum::text(trigger_action_statement(&trigger.function)),
          datum::text(if trigger.for_each_row {
            "ROW"
          } else {
            "STATEMENT"
          }),
          datum::text(timing),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::int(sec_micros(ctx.now_ts)),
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
    datum::oid(database_oid(scan.source, scope)),
    datum::text(database_name(scan.source, &scan.ctx.session, scope)),
    datum::int(1),
    datum::int(counter.txn_commit_cnt as i64),
    datum::int(counter.txn_rollback_cnt as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.row_read_cnt as i64),
    datum::int(counter.row_read_cnt as i64),
    datum::int(counter.row_write_cnt as i64),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::float(0.0),
    datum::float(0.0),
    datum::float(counter.active_ms as f64),
    datum::float(counter.active_ms as f64),
    datum::float(0.0),
    datum::int(1),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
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

/// Collation OID of a column type; non-collatable types expose `0`.
fn collation_oid(sql_type: SqlType) -> u32 {
  match sql_type {
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name => 100,
    _ => 0,
  }
}

/// `information_schema.triggers.action_statement` without doubled parentheses.
fn trigger_action_statement(function: &str) -> String {
  if function.ends_with(')') {
    format!("EXECUTE FUNCTION {function}")
  } else {
    format!("EXECUTE FUNCTION {function}()")
  }
}
