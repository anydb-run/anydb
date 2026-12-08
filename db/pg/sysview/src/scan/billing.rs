use super::{stream::system_schema_row, *};

pub(super) fn daily_row(bucket: &UsageBucket) -> Row {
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
pub(super) fn billing_fallback_row(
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

pub(super) fn accumulate_bucket(acc: &mut UsageBucket, bucket: &UsageBucket) {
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

pub(super) fn database_name<S: MetaSource>(
  source: &S,
  session: &SessionAuth,
  scope: Scope,
) -> String {
  database_meta(source, scope).map_or_else(
    || fallback_database_name(session, scope),
    |db| db.name.to_string(),
  )
}

pub(super) fn database_oid<S: MetaSource>(source: &S, scope: Scope) -> u32 {
  database_meta(source, scope).map_or(scope.db.get() as u32, |db| db.pg_oid)
}

pub(super) fn database_meta<S: MetaSource>(
  source: &S,
  scope: Scope,
) -> Option<anydb_catalog::DatabaseMeta> {
  let mut index = 0;
  while let Some(db) = source.database_at(scope.tenant, index) {
    if db.db_id == scope.db {
      return Some(db);
    }
    index += 1;
  }
  None
}

pub(super) fn fallback_database_name(session: &SessionAuth, scope: Scope) -> String {
  if scope.tenant == session.tenant_id && scope.db == session.db_id {
    session.db_name.clone()
  } else {
    scope.db.get().to_string()
  }
}

pub(super) fn tenant_name<S: MetaSource>(
  source: &S,
  session: &SessionAuth,
  tenant: TenantId,
) -> String {
  source.tenant_name(tenant).unwrap_or_else(|| {
    if tenant == session.tenant_id {
      session.tenant_name.clone()
    } else {
      tenant.get().to_string()
    }
  })
}

/// Calendar month start of `now_ts`, as Unix days.
pub(super) fn period_start_day(now_ts: i64) -> i64 {
  month_start_day(now_ts.div_euclid(86_400))
}

/// Calendar month start of `now_ts`, as microseconds since the Unix epoch.
pub(super) fn period_start_ts(now_ts: i64) -> i64 {
  period_start_day(now_ts)
    .saturating_mul(86_400)
    .saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to microseconds.
pub(super) const fn sec_micros(second: i64) -> i64 {
  second.saturating_mul(1_000_000)
}

/// Seconds since the Unix epoch to Unix days.
pub(super) const fn sec_day(second: i64) -> i64 {
  second.div_euclid(86_400)
}

/// Start of the Gregorian month containing `day` (Unix days).
pub(super) fn month_start_day(day: i64) -> i64 {
  let (year, month, _) = civil_from_days(day);
  days_from_civil(year, month, 1)
}

/// Civil date of a Unix day.
pub(super) fn civil_from_days(day: i64) -> (i64, i64, i64) {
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
pub(super) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let year = year - i64::from(month <= 2);
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let yoe = year - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

pub(super) fn table_count<S: MetaSource>(source: &S, tenant: TenantId, db: DatabaseId) -> u64 {
  source.table_count(tenant, db)
}

pub(super) fn resolve_state<S: MetaSource>(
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
      InfoKind::Column => State::Buffer {
        row_li: info_column_row_li(source, ctx, scope_li),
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
pub(super) fn resolve_catalog_state<S: MetaSource>(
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
    if kind == CatalogKind::Attribute {
      for scope in scope_li {
        if let Some(view) = source.view_by_oid(scope.tenant, scope.db, attrelid) {
          return State::Buffer {
            row_li: view_attribute_row_li(&view),
            next: 0,
          };
        }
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
pub(super) fn extension_row(ext: ExtensionMeta) -> Row {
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

pub(super) fn catalog_oid_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.tenant == ctx.session.tenant_id && scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => {
      for scope in scope_li {
        if let Some(table) = source.table_by_oid(scope.tenant, scope.db, oid) {
          return State::Buffer {
            row_li: vec![class_row(source, scope.tenant, &table)],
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
      if let Some(row) = system_schema_row(match oid {
        11 => 0,
        13_207 => 1,
        _ => usize::MAX,
      }) {
        return State::Buffer {
          row_li: vec![row],
          next: 0,
        };
      }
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

pub(super) fn enumeration_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.tenant == ctx.session.tenant_id && scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => State::Buffer {
      row_li: class_row_li(source, ctx, scope_li),
      next: 0,
    },
    CatalogKind::Attribute => State::Buffer {
      row_li: attribute_row_li(source, scope_li),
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
    CatalogKind::Inherits => {
      let mut row_li = Vec::new();
      for scope in scope_li {
        row_li.extend(source.inherits_li(scope.tenant, scope.db).into_iter().map(
          |(child, parent, seqno, pending)| {
            vec![
              datum::oid(child),
              datum::oid(parent),
              datum::int(i64::from(seqno)),
              datum::boolean(pending),
            ]
          },
        ));
      }
      State::Buffer { row_li, next: 0 }
    }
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
    CatalogKind::SettingView => {
      // Merge the session settings with the live `set_config` overlay so
      // `pg_settings` never reports a stale value for the current statement.
      let mut setting_map: HashMap<String, String> = ctx.setting_li.iter().cloned().collect();
      for (key, value) in ctx.guc.borrow().visible_li() {
        setting_map.insert(key, value);
      }
      let mut setting_li: Vec<(String, String)> = setting_map.into_iter().collect();
      setting_li.sort_by(|left, right| left.0.cmp(&right.0));
      State::Buffer {
        row_li: setting_li
          .iter()
          .map(|(name, value)| setting_row(name, value))
          .collect(),
        next: 0,
      }
    }
    CatalogKind::StatDatabase => State::StatDatabase { scope: 0 },
    CatalogKind::Activity => State::Buffer {
      row_li: activity_row_li(source, ctx),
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
      row_li: replication_row_li(source, ctx),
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
pub(super) const fn needs_derived_oid(kind: CatalogKind) -> bool {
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

pub(super) fn is_table_catalog(kind: CatalogKind) -> bool {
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
pub(super) fn is_table_oid_catalog(kind: CatalogKind) -> bool {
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
pub(super) fn index_oid_state<S: MetaSource>(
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
pub(super) fn constraint_oid_state<S: MetaSource>(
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
