//! Table creation and partition-scheme registration.

use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;

use super::{
  acl_object::{require_schema_create_acl, require_type_usage_acl},
  acl_owner_to::persist_non_table_owner,
  context::{DdlCtx, enum_oid_of, node_list_part_li, resolve_create_schema},
  parse_table::{ParsedConstraint, like_source_name, parse_table_def, replace_ident},
  partition_spec::{
    parse_part_bound_for, parse_partition_by, parse_partition_of, strip_partition_by,
  },
  prelude::*,
};
use crate::engine::{
  ObjAclKind, ObjAclTarget, TableAclGrant, TableAclUpdate, temp_schema_id, temp_schema_name,
};

pub(super) async fn exec_create_table<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &TableDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner,
  } = *ctx;
  let raw_slice = def.span.slice(sql);
  // Check if this is a partition child declaration: `CREATE TABLE child PARTITION OF parent ...`.
  if let Some((child_name, parent_name, bound_str)) = parse_partition_of(raw_slice) {
    return create_partition_child(engine, auth, &child_name, &parent_name, &bound_str, budget)
      .await;
  }

  let part_li = node_list_part_li(arena, def.name);
  let temp_owner = if def.temporary { temp_owner } else { None };
  let (schema_id, table_name) = if let Some(pid) = temp_owner {
    let schema_id = temp_schema_id(pid);
    let schema_name = temp_schema_name(pid);
    let exists = engine
      .catalog
      .kv
      .get_schema(auth.tenant_id, auth.db_id, schema_id, budget)
      .await
      .map_err(store_diag)?
      .is_some();
    if !exists {
      let schema = SchemaMeta {
        schema_id,
        db_id: auth.db_id,
        name: LocalHipStr::from(schema_name),
        owner_role_id: auth.role_id,
      };
      catalog_store::persist_schema_row(&engine.catalog.kv, auth.tenant_id, &schema, budget)
        .await
        .map_err(store_diag)?;
      engine
        .catalog
        .dir
        .borrow_mut()
        .insert_schema(auth.tenant_id, schema);
    }
    let name = part_li
      .last()
      .cloned()
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing table name"))?;
    (schema_id, name)
  } else {
    let resolved = resolve_create_schema(engine, auth, &part_li, search_li)?;
    require_schema_create_acl(engine, auth, resolved.0, budget).await?;
    resolved
  };
  // Strip trailing `PARTITION BY ...` clause if present so table column parsing succeeds.
  let part_clause = parse_partition_by(raw_slice);
  let mut parsed = {
    let plugin_reg = engine.plugin.reg.borrow();
    parse_table_def(arena, def, sql, &plugin_reg, |part_li| {
      enum_oid_of(engine, auth, part_li, search_li)
    })?
  };
  for col in &parsed.column_li {
    if let Some(enum_oid) = col.enum_type_oid {
      require_type_usage_acl(engine, auth, enum_oid, budget).await?;
    }
  }
  // `CREATE TABLE child (LIKE parent)` is parsed as an empty element list, so
  // materialize the parent columns and NOT NULL constraints here. Like
  // PostgreSQL's default, indexes and unique constraints are not copied.
  if parsed.column_li.is_empty()
    && let Some(source_name) = like_source_name(raw_slice)
  {
    let source = engine
      .catalog
      .dir
      .borrow()
      .table(auth.tenant_id, auth.db_id, &source_name)
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{source_name}\" does not exist"),
        )
      })?;
    parsed.column_li = source
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .cloned()
      .map(|mut col| {
        if col.attgenerated != GeneratedKind::None
          && let Some(OwnedDatum::Text(expr)) = col.default_val.as_mut()
        {
          let rewritten = replace_ident(expr.as_str(), source.name.as_str(), &table_name);
          *expr = LocalHipStr::from(rewritten.as_str());
        }
        col
      })
      .collect();
    parsed.constraint_li = source
      .constraint_li
      .iter()
      .filter(|item| item.kind == ConstraintKind::NotNull)
      .map(|item| {
        let mut copy = ParsedConstraint::copy_of(item);
        if copy.kind == ConstraintKind::Check
          && let Some(raw) = copy.expr_raw.as_deref()
          && let Ok(expr) = from_utf8(raw)
        {
          copy.expr_raw = Some(replace_ident(expr, source.name.as_str(), &table_name).into_bytes());
        }
        copy
      })
      .collect();
    parsed.index_li = Vec::new();
  }
  parsed.name = table_name;
  if parsed.column_li.is_empty() && def.query.is_some() {
    // `CREATE TABLE ... AS SELECT` must materialize the query's output
    // columns; inventing one placeholder column would silently drop every
    // selected value.
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "CREATE TABLE AS SELECT is not supported",
    ));
  }
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &parsed.name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .list_table_with_ext_li(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|(meta, _)| {
        meta.schema_id == schema_id && meta.name.as_str().eq_ignore_ascii_case(&parsed.name)
      });
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P07",
      format!("relation \"{}\" already exists", parsed.name),
    ));
  }

  // A serial / identity column owns the sequence PostgreSQL names after it.
  let identity_seq = parsed.identity_col.and_then(|col_id| {
    parsed
      .column_li
      .iter()
      .find(|col| col.col_id == col_id)
      .map(|col| (format!("{}_{}_seq", parsed.name, col.name.as_str()), col_id))
  });
  for idx in &mut parsed.index_li {
    let oid = engine
      .alloc_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    idx.pg_oid = oid;
    idx.index_id = IndexId::new(u64::from(oid));
  }
  let mut constraint_li = Vec::with_capacity(parsed.constraint_li.len());
  for constraint in parsed.constraint_li {
    let pg_oid = engine
      .alloc_nonzero_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    constraint_li.push(constraint.into_meta(pg_oid));
  }
  let meta = engine
    .create_table_with_ext(
      auth.tenant_id,
      auth.db_id,
      CreateTableSpec {
        schema_id,
        name: parsed.name.clone(),
        column_li: parsed.column_li,
        constraint_li,
        index_li: parsed.index_li,
        owner: auth.role_id,
        temporary: def.temporary,
        unlogged: def.unlogged,
      },
      TableExt {
        identity_col: parsed.identity_col,
        fk_li: &parsed.fk_li,
        temp_owner,
      },
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_table(
    auth.tenant_id,
    auth.db_id,
    parsed.name.clone(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: parsed.identity_col,
      temp_owner,
      policy_li: Vec::new(),
      fk_li: parsed.fk_li,
    },
  );
  if let Some((base_name, col_id)) = identity_seq {
    // PostgreSQL never reuses an existing relation name for the backing
    // sequence: a same-named independent sequence forces a numeric suffix.
    let seq_name = unique_sequence_name(engine, auth, schema_id, &base_name)?;
    let pg_oid = engine
      .alloc_nonzero_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(engine_diag)?;
    let entry = SequenceEntry {
      meta: SequenceMeta {
        pg_oid,
        schema_id,
        name: LocalHipStr::from(seq_name.as_str()),
        start: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
      },
      owned_by: Some((meta.table_id, col_id)),
      binds_column_auto_id: true,
      current_val: 0,
      increment_by: 1,
      min_value: 1,
      max_value: i64::MAX,
      called: false,
    };
    catalog_store::persist_sequence_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      &entry,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    persist_non_table_owner(
      engine,
      auth,
      ObjAclKind::Sequence,
      u64::from(pg_oid.get()),
      auth.role_id,
      budget,
    )
    .await?;
    let def_seq_li = engine.catalog.acl.borrow().matching_default_grantee_li(
      auth.tenant_id,
      auth.db_id,
      auth.role_id,
      schema_id,
      1,
    );
    if !def_seq_li.is_empty() {
      let grant_li: Vec<TableAclGrant> = def_seq_li
        .into_iter()
        .map(|(role_id, bits)| TableAclGrant {
          role_id,
          bits,
          grant_option_bits: 0,
          grantor: auth.role_id,
        })
        .collect();
      let target = ObjAclTarget {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        kind: ObjAclKind::Sequence,
        obj_id: u64::from(pg_oid.get()),
      };
      let merged_li = catalog_store::persist_obj_acl(
        &engine.catalog.kv,
        target,
        TableAclUpdate::Full(grant_li),
        false,
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine
        .catalog
        .acl
        .borrow_mut()
        .set_obj_acl(target, &merged_li, !merged_li.is_empty());
    }
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_sequence(auth.tenant_id, auth.db_id, entry);
  }

  if let Some((strategy_name, key_col_name, modulus)) = part_clause {
    register_partition_scheme(RegisterPartitionReq {
      engine,
      auth,
      table_name: &parsed.name,
      meta: &meta,
      strategy_name: &strategy_name,
      key_col_name: &key_col_name,
      modulus,
      budget,
    })
    .await?;
  }
  apply_default_table_acl(engine, auth, &meta, budget).await?;
  Ok(())
}

pub(super) struct RegisterPartitionReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) table_name: &'a str,
  pub(super) meta: &'a TableMeta,
  pub(super) strategy_name: &'a str,
  pub(super) key_col_name: &'a str,
  pub(super) modulus: Option<u32>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn register_partition_scheme<B: KvClient>(
  args: RegisterPartitionReq<'_, B>,
) -> PgResult<()> {
  let RegisterPartitionReq {
    engine,
    auth,
    table_name,
    meta,
    strategy_name,
    key_col_name,
    modulus,
    budget,
  } = args;
  let part_li: Vec<&str> = key_col_name.split(',').collect();
  let key_col_li: Vec<ColId> = part_li
    .iter()
    .filter_map(|name| {
      let cname = clean_ident(name);
      meta
        .column_li
        .iter()
        .find(|c| c.name.as_str().eq_ignore_ascii_case(&cname))
        .map(|c| c.col_id)
    })
    .collect();
  if key_col_li.len() != part_li.len() {
    // PostgreSQL allows arbitrary expressions in a partition key. AnyDB does
    // not model expression partitioning, so keep the table unpartitioned:
    // rows and query results stay correct and the parent relation keeps all
    // data instead of rejecting an otherwise valid CREATE TABLE.
    return Ok(());
  }
  if strategy_name.eq_ignore_ascii_case("HASH") && modulus.is_some() {
    let part_cnt = modulus.unwrap_or(4);
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li.clone(),
        key_kind_li_for(meta, &key_col_li)
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?,
        PartitionStrategy::Hash { modulus: part_cnt },
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    for rem in 0..part_cnt {
      let child_name = format!("{table_name}_p{rem}");
      let child_meta = create_table_from_parent(engine, auth, &child_name, meta, budget).await?;
      engine
        .tier2
        .attach_partition(
          PartitionRoot {
            tenant_id: auth.tenant_id,
            db_id: auth.db_id,
            table: table_name,
            root_table_id: meta.table_id.get(),
            root_phys_table_id: meta.phys_table_id,
          },
          PartitionChild {
            name: child_name,
            table_id: child_meta.table_id.get(),
            phys_table_id: child_meta.phys_table_id,
            bound: PartBound::Hash {
              modulus: part_cnt,
              remainder: rem,
            },
          },
        )
        .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    }
  } else {
    let strategy = if strategy_name.eq_ignore_ascii_case("RANGE") {
      PartitionStrategy::Range
    } else if strategy_name.eq_ignore_ascii_case("LIST") {
      PartitionStrategy::List
    } else {
      PartitionStrategy::Hash {
        modulus: modulus.unwrap_or(4),
      }
    };
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li.clone(),
        key_kind_li_for(meta, &key_col_li)
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?,
        strategy,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  engine
    .persist_table(
      auth.tenant_id,
      auth.db_id,
      meta.schema_id,
      table_name,
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}

pub(super) async fn create_table_from_parent<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  parent: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<TableMeta> {
  // A partition child owns its own `pg_constraint` rows, so every inherited
  // constraint needs a fresh OID instead of sharing the parent's.
  let mut constraint_li = Vec::with_capacity(parent.constraint_li.len());
  for constraint in &parent.constraint_li {
    let pg_oid = engine
      .alloc_nonzero_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    let mut copy = constraint.clone();
    copy.pg_oid = pg_oid;
    constraint_li.push(copy);
  }
  let meta = engine
    .create_table_with_ext(
      auth.tenant_id,
      auth.db_id,
      CreateTableSpec {
        schema_id: parent.schema_id,
        name: name.to_owned(),
        column_li: parent.column_li.clone(),
        constraint_li,
        index_li: parent.index_li.clone(),
        owner: auth.role_id,
        temporary: false,
        unlogged: false,
      },
      TableExt {
        identity_col: None,
        fk_li: &[],
        temp_owner: None,
      },
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_table(
    auth.tenant_id,
    auth.db_id,
    name.to_owned(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: None,
      temp_owner: None,
      policy_li: Vec::new(),
      fk_li: Vec::new(),
    },
  );
  Ok(meta)
}

pub(super) async fn create_partition_child<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  child_name: &str,
  parent_name: &str,
  bound_raw: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let parent_meta = engine
    .catalog
    .dir
    .borrow()
    .table(auth.tenant_id, auth.db_id, parent_name)
    .map(|e| e.meta.clone())
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{parent_name}\" does not exist"),
      )
    })?;
  let sub_part = parse_partition_by(bound_raw);
  let bound_clean = strip_partition_by(bound_raw);
  let key_kind_li = engine
    .tier2
    .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_meta.table_id.get())
    .map(|snap| snap.key_kind_li)
    .unwrap_or_default();
  let bound = parse_part_bound_for(bound_clean, &key_kind_li)?;
  let child_meta = create_table_from_parent(engine, auth, child_name, &parent_meta, budget).await?;
  engine
    .tier2
    .attach_partition(
      PartitionRoot {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        table: parent_name,
        root_table_id: parent_meta.table_id.get(),
        root_phys_table_id: parent_meta.phys_table_id,
      },
      PartitionChild {
        name: child_name.to_owned(),
        table_id: child_meta.table_id.get(),
        phys_table_id: child_meta.phys_table_id,
        bound,
      },
    )
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  engine
    .persist_table(
      auth.tenant_id,
      auth.db_id,
      parent_meta.schema_id,
      parent_meta.name.as_str(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some((strategy_name, key_col_name, modulus)) = sub_part {
    register_partition_scheme(RegisterPartitionReq {
      engine,
      auth,
      table_name: child_name,
      meta: &child_meta,
      strategy_name: &strategy_name,
      key_col_name: &key_col_name,
      modulus,
      budget,
    })
    .await?;
  }
  apply_default_table_acl(engine, auth, &child_meta, budget).await?;
  Ok(())
}

/// Finds a free relation name in one schema, appending an increasing suffix.
///
/// The identity sequence must own its name exclusively, so an existing
/// same-named sequence, table or view forces a numeric suffix instead of
/// sharing a name that PostgreSQL would reject.
fn unique_sequence_name<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  base: &str,
) -> PgResult<String> {
  let dir = engine.catalog.dir.borrow();
  let is_free = |name: &str| {
    dir
      .sequence_in(auth.tenant_id, auth.db_id, schema_id, name)
      .is_none()
      && dir
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_none()
      && dir
        .view_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_none()
  };
  if is_free(base) {
    return Ok(base.to_owned());
  }
  for suffix in 1_u32..=u32::MAX {
    let candidate = format!("{base}{suffix}");
    if is_free(&candidate) {
      return Ok(candidate);
    }
  }
  Err(pg_error(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    format!("no free sequence name for \"{base}\""),
  ))
}

async fn apply_default_table_acl<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let default_li = engine
    .catalog
    .acl
    .borrow()
    .matching_default_table_grantee_li(auth.tenant_id, auth.db_id, meta.owner, meta.schema_id);
  if default_li.is_empty() {
    return Ok(());
  }
  // One table ACL record carries every default grantee, so a CREATE TABLE with
  // many matching defaults still commits one table ACL row. A fresh table has
  // no previous record, so the defaults replace the whole one.
  let grant_li: Vec<TableAclGrant> = default_li
    .iter()
    .map(|&(grantee_id, bits)| TableAclGrant {
      role_id: grantee_id,
      bits,
      grant_option_bits: 0,
      grantor: meta.owner,
    })
    .collect();
  catalog_store::persist_table_acl(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    meta.table_id,
    TableAclUpdate::Full(grant_li.clone()),
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine.catalog.acl.borrow_mut().set_table_acl(
    auth.tenant_id,
    auth.db_id,
    meta.table_id,
    &grant_li,
  );
  Ok(())
}
