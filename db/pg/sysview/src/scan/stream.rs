use super::*;

mod owned;

pub use self::owned::OwnedVirtualSysTableScan;
pub(crate) use self::owned::owned_exec_error;

/// Computes the scope list, initial cursor state, point flag and initial error of one scan.
fn scan_parts<S: MetaSource>(
  spec: &'static RelationSpec,
  source: &S,
  ctx: &SysContext,
  lookup: Lookup,
) -> (Vec<Scope>, bool, State, Option<Error>) {
  // `information_schema` reflects one database, like PostgreSQL; catalog
  // and billing views follow the full session clamp.
  let scope_li = if matches!(spec.source, RelSource::Information(_)) {
    let scope = Scope {
      org: ctx.session.org_id,
      db: ctx.session.db_id,
    };
    if ctx.session.admits(scope.org, scope.db) {
      vec![scope]
    } else {
      Vec::new()
    }
  } else {
    ctx
      .scope_li(source)
      .into_iter()
      .map(|(org, db)| Scope { org, db })
      .collect::<Vec<Scope>>()
  };
  let point = lookup.is_point();
  match resolve_state(spec, source, ctx, &scope_li, &lookup) {
    Ok(state) => (scope_li, point, state, None),
    Err(err) => (scope_li, point, State::Done, Some(err)),
  }
}

impl<'s, S: MetaSource> VirtualSysTableScan<'s, S> {
  /// Builds a scan for `spec`.
  pub fn new(
    spec: &'static RelationSpec,
    source: &'s S,
    ctx: &'s SysContext,
    lookup: Lookup,
  ) -> Self {
    let (scope_li, point, state, error) = scan_parts(spec, source, ctx, lookup.clone());
    Self {
      source,
      ctx,
      spec,
      scope_li,
      lookup,
      state,
      error,
      point,
      oid_map: RefCell::new(None),
    }
  }

  /// Resolves and caches the per-database derived-OID map for `scope`.
  pub(super) fn oid_map_for(&self, scope: Scope) -> Rc<DerivedOidMap> {
    if let Some((cached_scope, map)) = self.oid_map.borrow().as_ref()
      && *cached_scope == scope
    {
      return Rc::clone(map);
    }
    let map = cached_db_oid_map(self.ctx, self.source, scope.org, scope.db);
    *self.oid_map.borrow_mut() = Some((scope, Rc::clone(&map)));
    map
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
    if self.error.is_some() {
      return None;
    }
    loop {
      let state = replace(&mut self.state, State::Done);
      let (row, next_state) = match self.step_state(state) {
        Ok(pair) => pair,
        Err(err) => {
          self.error = Some(err);
          self.state = State::Done;
          return None;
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

  fn step_state(&self, state: State) -> Result<(Option<Row>, State)> {
    Ok(match state {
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
        let row = dict_row(row_li, index)?;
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
      State::Class(mut cursor) => match self.step_class(&mut cursor)? {
        Some(row) => (Some(row), State::Class(cursor)),
        None => (None, State::Done),
      },
      State::AuthMember(cursor) => self.step_auth_member(*cursor),
      State::Role(cursor) => self.step_role(*cursor)?,
      State::DbRoleSetting(cursor) => self.step_db_role_setting(*cursor)?,
      State::Billing(cursor) => self.step_billing(*cursor),
      State::Database {
        org_index,
        db_index,
      } => {
        let org = self.source.org_at(org_index).or(if org_index == 0 {
          Some(self.ctx.session.org_id)
        } else {
          None
        });
        let Some(org) = org else {
          return Ok((None, State::Done));
        };
        match self.source.database_at(org, db_index) {
          Some(db) => {
            // `pg_database` names every database in the caller's org even
            // when the role is database-scoped; the clamp protects row data,
            // not the catalog listing PostgreSQL exposes to all roles.
            let org_visible = self.ctx.session.is_superuser || org == self.ctx.session.org_id;
            let row = if org_visible {
              Some(database_row(self.source, Scope { org, db: db.db_id }, &db)?)
            } else {
              None
            };
            (
              row,
              State::Database {
                org_index,
                db_index: db_index + 1,
              },
            )
          }
          None => {
            let next_org = org_index + 1;
            if self.source.org_at(next_org).is_none() {
              (None, State::Done)
            } else {
              (
                None,
                State::Database {
                  org_index: next_org,
                  db_index: 0,
                },
              )
            }
          }
        }
      }
      State::Schema { scope, index } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        // PostgreSQL always exposes the built-in schemas, even when the
        // database catalog stores no row for them. Emit them once per scan,
        // ahead of the first scope, so a multi-database clamp never repeats
        // them.
        let sys_offset = if scope == 0 { 4 } else { 0 };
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
          match self.source.schema_at(pos.org, pos.db, index - sys_offset) {
            Some(schema) => {
              let row = if matches!(
                schema.schema_id,
                crate::PG_CATALOG_SCHEMA_ID
                  | crate::INFORMATION_SCHEMA_ID
                  | crate::ANYDB_SCHEMA_ID
                  | crate::CRON_SCHEMA_ID
              ) {
                None
              } else {
                Some(namespace_row(self.source, pos, &schema)?)
              };
              (
                row,
                State::Schema {
                  scope,
                  index: index + 1,
                },
              )
            }
            None => self.advance_scope(scope, State::Schema { scope, index: 0 }),
          }
        }
      }
      State::Table(cursor) => self.step_table(cursor)?,
      State::View { kind, scope, index } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        match self.source.view_at(pos.org, pos.db, index) {
          Some(view) => (
            Some(self.view_row(kind, pos, &view)?),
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
      State::TriggerView {
        scope,
        index,
        triggers,
        inner,
      } => self.step_trigger_view(scope, index, triggers, inner)?,
      State::Sequence { kind, scope, index } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        match self.source.sequence_at(pos.org, pos.db, index) {
          Some(sequence) => (
            Some(self.sequence_row(kind, pos, &sequence)),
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
      } => self.step_info(kind, scope, index, table, inner)?,
      State::InfoSchema { scope, index } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        let schemata_row = |name: &str, owner: &str| {
          vec![
            datum::text(self.ctx.session.db_name.clone()),
            datum::text(name),
            datum::text(owner),
            OwnedDatum::Null,
            OwnedDatum::Null,
            OwnedDatum::Null,
            OwnedDatum::Null,
          ]
        };
        // The built-in schemas are owned by the bootstrap role (`pg_oid`
        // 10), the same role every synthetic catalog row reports.
        let system_owner = self
          .source
          .role_by_oid(pos.org, 10)
          .map_or_else(String::new, |role| role.name.as_str().to_owned());
        let sys_offset = if scope == 0 { 4 } else { 0 };
        if scope == 0
          && let Some(name) = system_schema_name(index)
        {
          (
            Some(schemata_row(name, system_owner.as_str())),
            State::InfoSchema {
              scope,
              index: index + 1,
            },
          )
        } else {
          match self.source.schema_at(pos.org, pos.db, index - sys_offset) {
            Some(schema) => {
              let row = (!matches!(
                schema.schema_id,
                crate::PG_CATALOG_SCHEMA_ID
                  | crate::INFORMATION_SCHEMA_ID
                  | crate::ANYDB_SCHEMA_ID
                  | crate::CRON_SCHEMA_ID
              ))
              .then(|| {
                let owner = self
                  .source
                  .role_by_id(pos.org, schema.owner_role_id)
                  .map_or_else(String::new, |role| role.name.as_str().to_owned());
                schemata_row(schema.name.as_str(), owner.as_str())
              });
              (
                row,
                State::InfoSchema {
                  scope,
                  index: index + 1,
                },
              )
            }
            None => self.advance_scope(scope, State::InfoSchema { scope, index: 0 }),
          }
        }
      }
      State::InfoView { scope, index } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        match self.source.view_at(pos.org, pos.db, index) {
          Some(view) => {
            let schema = self.schema_name(pos, view.schema_id);
            let definition = require_view_definition(self.source, pos, &view)?;
            (
              Some(vec![
                datum::text(self.ctx.session.db_name.clone()),
                datum::text(schema),
                datum::text(view.name.as_str()),
                datum::text(definition),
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
      State::InfoTable {
        scope,
        index,
        phase,
      } => self.step_info_table(scope, index, phase),
      State::InfoColumn {
        scope,
        index,
        phase,
        table,
        inner,
      } => self.step_info_column(scope, index, phase, table, inner),
      State::InfoKeyColumn {
        scope,
        index,
        table,
        constraint,
        column,
      } => self.step_info_key_column(scope, index, table, constraint, column),
      State::InfoReferential {
        scope,
        index,
        table,
        fk,
      } => self.step_info_referential(scope, index, table, fk),
      State::InfoTrigger(cursor) => self.step_info_trigger(*cursor),
      State::InfoSequence { scope, index } => self.step_info_sequence(scope, index),
      State::InfoRoutine {
        scope,
        index,
        phase,
        routines,
      } => self.step_info_routine(scope, index, phase, routines),
      State::InfoParameter {
        scope,
        index,
        arg,
        phase,
        routines,
      } => self.step_info_parameter(scope, index, arg, phase, routines),
      State::InfoRoleGrant(cursor) => self.step_info_role_grant(*cursor),
      State::StatDatabase { scope } => {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          return Ok((None, State::Done));
        };
        let counter =
          self
            .ctx
            .usage
            .current_for(&self.ctx.session, pos.org, pos.db, self.ctx.now_ts);
        (
          Some(stat_database_row(self, pos, &counter)),
          State::StatDatabase { scope: scope + 1 },
        )
      }
    })
  }

  pub(super) fn advance_scope(&self, scope: usize, reset: State) -> (Option<Row>, State) {
    if scope + 1 < self.scope_li.len() {
      (None, reset.with_scope(scope + 1))
    } else {
      (None, State::Done)
    }
  }

  pub(super) fn step_table(&self, mut cursor: Box<TableCursor>) -> Result<(Option<Row>, State)> {
    let Some(pos) = self.scope_li.get(cursor.scope).copied() else {
      return Ok((None, State::Done));
    };
    if cursor.state.is_none() {
      let Some(table) = self.source.table_at(pos.org, pos.db, cursor.index) else {
        if cursor.kind == CatalogKind::Trigger {
          return Ok((
            None,
            State::TriggerView {
              scope: cursor.scope,
              index: 0,
              triggers: None,
              inner: 0,
            },
          ));
        }
        if cursor.scope + 1 < self.scope_li.len() {
          cursor.scope += 1;
          cursor.index = 0;
          cursor.inner = 0;
          return Ok((None, State::Table(cursor)));
        }
        return Ok((None, State::Done));
      };
      let schema = self.schema_name(pos, table.meta.schema_id);
      let index_li = if needs_index_li(cursor.kind) {
        let oid_map = self.oid_map_for(pos);
        effective_index_li(&table, &oid_map)
      } else {
        Vec::new()
      };
      let triggers = (cursor.kind == CatalogKind::Trigger).then(|| {
        self
          .source
          .trigger_li_for_table(pos.org, pos.db, table.meta.pg_oid)
      });
      cursor.state = Some(Box::new(TableRowState {
        table,
        schema,
        index_li,
        triggers,
      }));
      cursor.inner = 0;
    }
    let Some(state) = cursor.state.as_ref() else {
      return Ok((None, State::Done));
    };
    let oid_map = needs_derived_oid(cursor.kind).then(|| self.oid_map_for(pos));
    let empty = DerivedOidMap::default();
    let row_ctx = TableRowCtx {
      kind: cursor.kind,
      ctx: self.ctx,
      source: self.source,
      scope: pos,
      oid_map: oid_map.as_deref().unwrap_or(&empty),
      index_li: &state.index_li,
      triggers: state.triggers.as_deref(),
    };
    match table_row_as(&row_ctx, &state.table, cursor.inner, &state.schema)? {
      Some((row, next_inner)) => {
        cursor.inner = next_inner;
        Ok((Some(row), State::Table(cursor)))
      }
      None => {
        cursor.index += 1;
        cursor.inner = 0;
        cursor.state = None;
        Ok((None, State::Table(cursor)))
      }
    }
  }

  pub(super) fn step_trigger_view(
    &self,
    scope: usize,
    index: usize,
    triggers: Option<Rc<Vec<TriggerMeta>>>,
    inner: usize,
  ) -> Result<(Option<Row>, State)> {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return Ok((None, State::Done));
    };
    let Some(view) = self.source.view_at(pos.org, pos.db, index) else {
      return Ok(self.advance_scope(
        scope,
        State::Table(Box::new(TableCursor {
          kind: CatalogKind::Trigger,
          scope,
          index: 0,
          inner: 0,
          state: None,
        })),
      ));
    };
    let list = triggers.unwrap_or_else(|| {
      Rc::new(
        self
          .source
          .trigger_li_for_table(pos.org, pos.db, view.view_id),
      )
    });
    if let Some(trigger) = list.get(inner) {
      Ok((
        Some(user_trigger_row(trigger)?),
        State::TriggerView {
          scope,
          index,
          triggers: Some(list),
          inner: inner + 1,
        },
      ))
    } else {
      Ok((
        None,
        State::TriggerView {
          scope,
          index: index + 1,
          triggers: None,
          inner: 0,
        },
      ))
    }
  }

  pub(super) fn step_info(
    &self,
    kind: InfoKind,
    scope: usize,
    index: usize,
    table: Option<Box<TableSnapshot>>,
    inner: usize,
  ) -> Result<(Option<Row>, State)> {
    let Some(pos) = self.scope_li.get(scope).copied() else {
      return Ok((None, State::Done));
    };
    let Some(table) = table else {
      return Ok(match self.source.table_at(pos.org, pos.db, index) {
        Some(table) => (
          None,
          State::Info {
            kind,
            scope,
            index,
            table: Some(Box::new(table)),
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
      });
    };
    Ok(match info_table_row(self, kind, pos, &table, inner) {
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
    })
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

  /// Returns the first scan error recorded while producing rows.
  pub const fn error(&self) -> Option<&Error> {
    self.error.as_ref()
  }

  pub(super) fn schema_name(&self, scope: Scope, schema_id: SchemaId) -> String {
    schema_name_for(self.source, scope, schema_id)
  }

  pub(super) fn view_row(&self, kind: CatalogKind, scope: Scope, view: &ViewMeta) -> Result<Row> {
    view_row_for(kind, self.source, scope, view)
  }

  pub(super) fn sequence_row(
    &self,
    kind: CatalogKind,
    scope: Scope,
    sequence: &SequenceMeta,
  ) -> Row {
    let oid = sequence_oid(sequence);
    sequence_row_for(kind, self.source, scope, sequence, oid)
  }
}

/// Builds every billing row the caller is allowed to see.
///
/// The org view collapses every visible database of one org into a
/// single aggregate row; the per-database and bucket views emit one row per
/// visible scope or bucket.
/// Synthetic `pg_namespace` row for the two built-in schemas.
///
/// Index `0` is `pg_catalog` (OID 11) and index `1` is `information_schema`
/// (OID 13207); every other index falls through to the stored schemas.
pub(super) fn system_schema_row(index: usize) -> Option<Row> {
  let name = system_schema_name(index)?;
  let oid = match index {
    0 => 11,
    1 => 13_207,
    2 => 13_208,
    3 => 13_209,
    _ => return None,
  };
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
    2 => Some(ANYDB_SCHEMA),
    3 => Some(CRON_SCHEMA),
    _ => None,
  }
}
