use super::*;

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
          // PostgreSQL always exposes the two built-in schemas, even when the
          // database catalog stores no row for them. Emit them once per scan,
          // ahead of the first scope, so a multi-database clamp never repeats
          // them.
          let sys_offset = if scope == 0 { 2 } else { 0 };
          if scope == 0
            && let Some(row) = system_schema_row(index)
          {
            (
              Some(row),
              State::Schema {
                scope,
                index: index + 1,
              },
            )
          } else {
            match self
              .source
              .schema_at(pos.tenant, pos.db, index - sys_offset)
            {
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
          let schemata_row = |name: &str| {
            vec![
              datum::text(self.ctx.session.db_name.clone()),
              datum::text(name),
              datum::text(self.ctx.session.user_name.clone()),
              OwnedDatum::Null,
              OwnedDatum::Null,
              OwnedDatum::Null,
              OwnedDatum::Null,
            ]
          };
          let sys_offset = if scope == 0 { 2 } else { 0 };
          if scope == 0
            && let Some(name) = system_schema_name(index)
          {
            (
              Some(schemata_row(name)),
              State::InfoSchema {
                scope,
                index: index + 1,
              },
            )
          } else {
            match self
              .source
              .schema_at(pos.tenant, pos.db, index - sys_offset)
            {
              Some(schema) => (
                Some(schemata_row(schema.name.as_str())),
                State::InfoSchema {
                  scope,
                  index: index + 1,
                },
              ),
              None => self.advance_scope(scope, State::InfoSchema { scope, index: 0 }),
            }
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

  pub(super) fn advance_scope(&self, scope: usize, reset: State) -> (Option<Row>, State) {
    if scope + 1 < self.scope_li.len() {
      (None, reset.with_scope(scope + 1))
    } else {
      (None, State::Done)
    }
  }

  pub(super) fn step_table(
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

  pub(super) fn step_info(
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

  pub(super) fn schema_name(&self, scope: Scope, schema_id: SchemaId) -> String {
    schema_name_for(self.source, scope, schema_id)
  }

  pub(super) fn view_row(&self, kind: CatalogKind, scope: Scope, view: &ViewMeta) -> Row {
    view_row_for(kind, self.source, self.ctx, scope, view)
  }

  pub(super) fn sequence_row(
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
/// Synthetic `pg_namespace` row for the two built-in schemas.
///
/// Index `0` is `pg_catalog` (OID 11) and index `1` is `information_schema`
/// (OID 13207); every other index falls through to the stored schemas.
pub(super) fn system_schema_row(index: usize) -> Option<Row> {
  let name = system_schema_name(index)?;
  let oid = if index == 0 { 11 } else { 13_207 };
  Some(vec![
    datum::oid(oid),
    datum::text(name),
    datum::oid(10),
    OwnedDatum::Null,
  ])
}

/// Name of one built-in schema in `pg_namespace` enumeration order.
fn system_schema_name(index: usize) -> Option<&'static str> {
  match index {
    0 => Some(PG_CATALOG),
    1 => Some(INFORMATION_SCHEMA),
    _ => None,
  }
}
