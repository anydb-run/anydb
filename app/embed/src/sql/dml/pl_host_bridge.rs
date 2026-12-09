//! Builds and flushes the synchronous PL/pgSQL host used by triggers, checks
//! and generated columns.
//!
//! DML statements snapshot only the tables they may mutate. Whole-database
//! snapshots stay reserved for the PL routine and SPI entry points, which can
//! reference any table by construction.

use anydb_base::RoleId;

use super::*;
use crate::{
  engine::{EmbedCatalog, PUBLIC_ROLE_ID},
  pl_host::PlTableAcl,
};

/// Builds a synchronous [`PlSessionHost`] populated from current transaction state.
pub(crate) async fn build_pl_host(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  bypass_rls: bool,
  txn: &mut SqlTxn,
  host_cfg: PlHostCfg,
  guc: &HashMap<String, String>,
) -> PgResult<PlSessionHost> {
  let loaded_name_li = if host_cfg.full_snapshot {
    all_table_name_li(engine, auth)
  } else {
    Vec::new()
  };
  let (host, _) = build_pl_host_scoped(PlHostBuildReq {
    engine,
    auth,
    bypass_rls,
    txn,
    budget: host_cfg.budget,
    guc,
    now_micro: host_cfg.now_micro,
    loaded_name_li: &loaded_name_li,
    all_table_meta: host_cfg.full_snapshot,
    trigger_table_id: None,
  })
  .await?;
  Ok(host)
}

/// Row state captured at build time, so a flush applies only trigger changes.
#[derive(Default)]
pub(super) struct PlHostBaseline {
  table_map: HashMap<String, TableBase>,
}

/// Build-time rows of one keyed table, keyed by encoded handle.
type KeyedBaseMap = HashMap<Vec<u8>, (Handle, Vec<(ColId, OwnedDatum)>)>;
/// Build-time handles of one keyless table, keyed by canonical row bytes.
type ContentBaseMap = HashMap<Vec<u8>, Vec<Handle>>;

/// Baseline rows of one fully loaded table.
enum TableBase {
  /// Tables with a primary key, keyed by encoded handle.
  Keyed(KeyedBaseMap),
  /// Tables without a primary key, keyed by canonical row bytes.
  Content(ContentBaseMap),
}

/// Inputs of one scoped PL/pgSQL host build.
pub(super) struct PlHostBuildReq<'a> {
  pub(super) engine: &'a EngineCtx,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bypass_rls: bool,
  pub(super) txn: &'a mut SqlTxn,
  pub(super) budget: TimeoutBudget,
  pub(super) guc: &'a HashMap<String, String>,
  /// Statement timestamp shared by every expression the host evaluates.
  pub(super) now_micro: i64,
  pub(super) loaded_name_li: &'a [String],
  /// Load metadata for every table (`TriggerHost` bodies may name any table).
  pub(super) all_table_meta: bool,
  /// Table whose triggers run during the statement, if any.
  pub(super) trigger_table_id: Option<u64>,
}

/// Builds a trigger host that loads row state only for `loaded_name_li`.
pub(super) async fn build_pl_host_scoped(
  req: PlHostBuildReq<'_>,
) -> PgResult<(PlSessionHost, PlHostBaseline)> {
  let PlHostBuildReq {
    engine,
    auth,
    bypass_rls,
    txn,
    budget,
    guc,
    now_micro,
    loaded_name_li,
    all_table_meta,
    trigger_table_id,
  } = req;
  let catalog_db = pinned(|| {
    engine
      .catalog
      .get_database(auth.tenant_id, auth.db_id, budget)
  })
  .await
  .map_err(store_diag)?
  .unwrap_or_else(|| DatabaseMeta {
    pg_oid: auth.db_id.get() as u32,
    db_id: auth.db_id,
    owner_role_id: auth.role_id,
    name: LocalHipStr::from(auth.db_name.as_str()),
    datlocale: LocalHipStr::from("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: LocalHipStr::from("C"),
    ctype: LocalHipStr::from("C"),
    timeout_ceiling: auth.db_ceiling,
    max_conn: 0,
    is_template: false,
    allow_connections: true,
  });
  let snapshot = pinned(|| engine.tenant_snapshot(auth.tenant_id, budget))
    .await
    .map_err(store_diag)?;
  let role_li = snapshot.role_li.clone();
  let mut role_name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
  for role in &role_li {
    role_name_by_id.insert(role.role_id, role.name.clone());
  }
  let role_member_li = snapshot
    .role_member_li
    .iter()
    .filter_map(|member| {
      let grant_name = role_name_by_id.get(&member.role_id)?.clone();
      let member_name = role_name_by_id.get(&member.member_id)?.clone();
      Some((grant_name, member_name))
    })
    .collect();
  let mut catalog =
    engine.build_catalog_snapshot(auth.tenant_id, auth.db_id, catalog_db, auth.role_id);
  catalog.role_li = role_li;
  catalog.role_member_li = role_member_li;
  let table_acl = build_pl_table_acl(engine, auth, &catalog);
  let search_li = util::effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  let bind_ctx = BindContext::new(
    auth.tenant_id,
    auth.db_id,
    auth.db_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz);
  let role_ctx = RoleContext {
    role_id: auth.role_id,
    is_superuser: auth.is_superuser,
    bypass_rls,
    scope: auth.scope,
  };
  let all_name_li = all_table_name_li(engine, auth);
  let mut loaded_set: HashSet<String> = loaded_name_li
    .iter()
    .map(|name| name.to_ascii_lowercase())
    .collect();
  if let Some(table_id) = trigger_table_id {
    for name in trigger_referenced_table_name_li(engine, auth, table_id, &all_name_li) {
      loaded_set.insert(name);
    }
  }
  let entry_li: Vec<(String, TableMeta)> = engine
    .dir
    .borrow()
    .table_li(auth.tenant_id, auth.db_id)
    .filter(|(name, _)| all_table_meta || loaded_set.contains(&name.to_ascii_lowercase()))
    .map(|(name, tbl)| (name.to_owned(), tbl.meta.clone()))
    .collect();
  let mut table_map: HashMap<String, PlMemTable> = HashMap::default();
  let mut baseline = PlHostBaseline::default();
  for (name, meta) in entry_li {
    if engine
      .tier2
      .is_partitioned(meta.tenant_id, meta.db_id, &name)
    {
      continue;
    }
    let lower = name.to_ascii_lowercase();
    let (row_li, table_base) = if loaded_set.contains(&lower) {
      let (row_li, table_base) = load_mem_row_li(txn, &meta).await?;
      (row_li, Some(table_base))
    } else {
      (Vec::new(), None)
    };
    if let Some(table_base) = table_base {
      baseline.table_map.insert(lower.clone(), table_base);
    }
    table_map.insert(lower, PlMemTable { meta, row_li });
  }
  let sys_host = build_sys_host_for_part(engine, auth, &catalog, guc, 0, budget);
  let host = PlSessionHost::new(catalog, bind_ctx, role_ctx, table_map)
    .with_table_acl(table_acl)
    .with_sys_host(Some(sys_host))
    .with_now_micro(now_micro);
  Ok((host, baseline))
}

/// Captures the effective table ACL bitmasks for one synchronous PL host session.
fn build_pl_table_acl(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> PlTableAcl {
  let acl = engine.acl.borrow();
  let strict = acl.is_db_acl_strict(auth.tenant_id, auth.db_id);
  if !strict || auth.is_superuser {
    return PlTableAcl {
      strict,
      effective_role_set: HashSet::default(),
      grant_map: HashMap::default(),
    };
  }
  let mut effective_role_set = HashSet::default();
  effective_role_set.insert(auth.role_id);
  for role in &catalog.role_li {
    if role.role_id != auth.role_id
      && anydb_plan::resolve_role_member(
        &catalog.role_member_li,
        auth.role_name.as_str(),
        role.name.as_str(),
      )
    {
      effective_role_set.insert(role.role_id);
    }
  }
  let mut grant_map = HashMap::default();
  for snap in &catalog.table_li {
    let tid = snap.meta.table_id;
    let mut granted = acl.table_priv_bits(auth.tenant_id, auth.db_id, tid, PUBLIC_ROLE_ID);
    for &role_id in &effective_role_set {
      granted |= acl.table_priv_bits(auth.tenant_id, auth.db_id, tid, role_id);
    }
    if granted != 0 {
      grant_map.insert(tid, granted);
    }
  }
  PlTableAcl {
    strict,
    effective_role_set,
    grant_map,
  }
}

/// Returns every non-partitioned table name in the current database.
fn all_table_name_li(engine: &EngineCtx, auth: &SessionIdentity) -> Vec<String> {
  engine
    .dir
    .borrow()
    .table_li(auth.tenant_id, auth.db_id)
    .filter(|(name, table)| {
      !engine
        .tier2
        .is_partitioned(table.meta.tenant_id, table.meta.db_id, name)
    })
    .map(|(name, _)| name.to_owned())
    .collect()
}

/// Table names referenced by the trigger functions and `WHEN` expressions of `table_id`.
///
/// Loading exactly these tables keeps trigger SQL working without snapshotting
/// every table in the database. Routine bodies are matched by identifier, and
/// routines reachable from a trigger function are followed to a fixed point.
fn trigger_referenced_table_name_li(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  table_id: u64,
  all_name_li: &[String],
) -> Vec<String> {
  let trigger_li: Vec<TriggerMeta> = engine
    .tier2
    .trigger_snapshot_li()
    .into_iter()
    .filter(|(owner, _)| *owner == table_id)
    .map(|(_, meta)| meta)
    .collect();
  if trigger_li.is_empty() {
    return Vec::new();
  }
  let mut routine_hit: HashSet<String> = HashSet::default();
  let mut when_src_li: Vec<String> = Vec::new();
  for trigger in &trigger_li {
    routine_hit.insert(routine_key(trigger.function.as_str()));
    if let Some(when_src) = &trigger.when_expr {
      when_src_li.push(when_src.as_str().to_owned());
    }
  }
  let mut routine_li: Vec<(String, String)> = Vec::new();
  for func in engine.tier2.pl_function_li(auth.tenant_id, auth.db_id) {
    routine_li.push((routine_key(&func.name), func.body_src.clone()));
  }
  for routine in engine.tier2.sql_function_li(auth.tenant_id, auth.db_id) {
    routine_li.push((
      routine_key(&routine.name),
      format!("{} {}", routine.body, routine.exec_body),
    ));
  }
  let mut table_hit: HashSet<String> = HashSet::default();
  loop {
    let mut changed = false;
    for (name, body) in &routine_li {
      if !routine_hit.contains(name) {
        continue;
      }
      for table in all_name_li {
        if text_has_word(body, table) && table_hit.insert(table.clone()) {
          changed = true;
        }
      }
      for (other, _) in &routine_li {
        if other != name && text_has_word(body, other) && routine_hit.insert(other.clone()) {
          changed = true;
        }
      }
    }
    for text in &when_src_li {
      for table in all_name_li {
        if text_has_word(text, table) && table_hit.insert(table.clone()) {
          changed = true;
        }
      }
    }
    if !changed {
      break;
    }
  }
  table_hit.into_iter().collect()
}

/// Lower-case routine name without its schema qualifier.
fn routine_key(name: &str) -> String {
  name.rsplit('.').next().unwrap_or(name).to_ascii_lowercase()
}

/// Whether `text` contains `word` as a whole identifier, case-insensitively.
fn text_has_word(text: &str, word: &str) -> bool {
  if word.is_empty() {
    return false;
  }
  let text = text.to_ascii_lowercase();
  let word = word.to_ascii_lowercase();
  let raw = text.as_bytes();
  let mut start = 0;
  while let Some(pos) = text.get(start..).and_then(|tail| tail.find(&word)) {
    let idx = start + pos;
    let end = idx + word.len();
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let before = idx == 0 || !ident(raw.get(idx - 1).copied().unwrap_or(b' '));
    let after = end == raw.len() || !ident(raw.get(end).copied().unwrap_or(b' '));
    if before && after {
      return true;
    }
    start = idx + 1;
  }
  false
}

/// Loads one table as the ordered in-memory row list of a PL host plus its baseline.
async fn load_mem_row_li(
  txn: &mut SqlTxn,
  meta: &TableMeta,
) -> PgResult<(Vec<DataRow>, TableBase)> {
  let store = TableStore::new(meta.clone(), handle_col(meta)).map_err(store_diag)?;
  let projection = store.full_projection();
  let pair_li = pinned(|| store.scan(txn, None, None, SCAN_LIMIT, &projection))
    .await
    .map_err(store_diag)?;
  let keyed = pk_col_li(meta).is_some_and(|li| !li.is_empty());
  let mut keyed_base: KeyedBaseMap = HashMap::with_capacity(pair_li.len());
  let mut content_base: ContentBaseMap = HashMap::with_capacity(pair_li.len());
  let mut row_li = Vec::with_capacity(pair_li.len());
  for (raw_key, value_li) in pair_li {
    let mut ord_row = Vec::with_capacity(meta.column_li.len());
    for col in &meta.column_li {
      let val = value_li
        .iter()
        .find(|(id, _)| *id == col.col_id)
        .map_or(OwnedDatum::Null, |(_, value)| value.clone());
      ord_row.push(val);
    }
    let handle = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    if keyed {
      keyed_base.insert(handle.encode_handle(), (handle, value_li));
    } else {
      let raw = encode_row(&value_li).map_err(store_diag)?;
      content_base.entry(raw).or_default().push(handle);
    }
    row_li.push(ord_row);
  }
  let base = if keyed {
    TableBase::Keyed(keyed_base)
  } else {
    TableBase::Content(content_base)
  };
  Ok((row_li, base))
}

/// Flushes dirty tables mutated inside PL/pgSQL functions/triggers back to `SqlTxn`.
pub(crate) async fn flush_pl_host(
  engine: &EngineCtx,
  host: &mut PlSessionHost,
  txn: &mut SqlTxn,
  gin_pending: &Rc<RefCell<GinPending>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  flush_pl_host_with_scope(engine, host, txn, gin_pending, budget, None).await
}

/// Flushes the baseline-relative changes of a scoped trigger host.
pub(super) async fn flush_pl_host_scoped(
  engine: &EngineCtx,
  host: &mut PlSessionHost,
  txn: &mut SqlTxn,
  gin_pending: &Rc<RefCell<GinPending>>,
  budget: TimeoutBudget,
  baseline: &PlHostBaseline,
) -> PgResult<()> {
  flush_pl_host_with_scope(engine, host, txn, gin_pending, budget, Some(baseline)).await
}

async fn flush_pl_host_with_scope(
  engine: &EngineCtx,
  host: &mut PlSessionHost,
  txn: &mut SqlTxn,
  gin_pending: &Rc<RefCell<GinPending>>,
  budget: TimeoutBudget,
  baseline: Option<&PlHostBaseline>,
) -> PgResult<()> {
  let dirty_li = host.take_dirty();
  for mem_table in dirty_li {
    let meta = &mem_table.meta;
    let lower = meta.name.as_str().to_ascii_lowercase();
    let store = TableStore::new(meta.clone(), handle_col(meta)).map_err(store_diag)?;
    let full_proj = store.full_projection();
    let req = FlushReq {
      engine,
      txn,
      gin_pending,
      budget,
      meta,
      store: &store,
      full_proj: &full_proj,
      mem_table: &mem_table,
    };
    match baseline {
      None => flush_full_table(req).await?,
      Some(baseline) => match baseline.table_map.get(&lower) {
        Some(TableBase::Keyed(base)) => flush_keyed_delta(req, base).await?,
        Some(TableBase::Content(base)) => flush_content_delta(req, base).await?,
        None => flush_append_table(req).await?,
      },
    }
  }
  Ok(())
}

/// Storage handle to its decoded row, keyed by encoded handle.
type MemRowMap = HashMap<Vec<u8>, (Handle, Vec<(ColId, OwnedDatum)>)>;

/// One table write-back request.
struct FlushReq<'a> {
  engine: &'a EngineCtx,
  txn: &'a mut SqlTxn,
  gin_pending: &'a Rc<RefCell<GinPending>>,
  budget: TimeoutBudget,
  meta: &'a TableMeta,
  store: &'a TableStore,
  full_proj: &'a [ColId],
  mem_table: &'a PlMemTable,
}

/// Reconciles a fully loaded table against storage, writing only changed rows.
///
/// The scan is the transaction state as the PL snapshot first observed it: for
/// `DO` blocks and PL routines the host writes stay in memory until this flush,
/// so earlier statements of the same transaction are part of the baseline and
/// must not suppress the host's own changes.
async fn flush_full_table(req: FlushReq<'_>) -> PgResult<()> {
  let keyed = pk_col_li(req.meta).is_some_and(|li| !li.is_empty());
  if keyed {
    flush_keyed_table(req).await
  } else {
    flush_content_table(req).await
  }
}

/// Applies the trigger delta of a keyed table relative to its build-time baseline.
async fn flush_keyed_delta(req: FlushReq<'_>, base: &KeyedBaseMap) -> PgResult<()> {
  let FlushReq {
    engine,
    txn,
    gin_pending,
    meta,
    store,
    full_proj,
    mem_table,
    ..
  } = req;
  let col_pos_li = col_pos_map(meta);
  let mut update_li = Vec::new();
  let mut insert_li = Vec::new();
  let mut alive: HashSet<Vec<u8>> = HashSet::with_capacity(mem_table.row_li.len());
  for ord_row in &mem_table.row_li {
    let value_li = ord_to_value_li(meta, full_proj, ord_row);
    let Some(handle) = encode_pk_handle(meta, &value_li) else {
      continue;
    };
    let raw_handle = handle.encode_handle();
    alive.insert(raw_handle.clone());
    match base.get(&raw_handle) {
      Some((_, base_val_li)) => {
        if !value_row_eq(&row_value_li(&value_li), &row_value_li(base_val_li)) {
          update_li.push((handle, value_li, ord_row));
        }
      }
      None => insert_li.push((handle, value_li, ord_row)),
    }
  }
  for (raw_handle, (handle, _)) in base {
    if !alive.contains(raw_handle) {
      store.delete(txn, handle).await.map_err(store_diag)?;
      gin_pending
        .borrow_mut()
        .stage_delete(&engine.tier2, meta.table_id.get(), handle);
    }
  }
  for (handle, value_li, ord_row) in update_li {
    store
      .update(txn, &handle, &value_li)
      .await
      .map_err(store_diag)?;
    let mut pending = gin_pending.borrow_mut();
    pending.stage_delete(&engine.tier2, meta.table_id.get(), &handle);
    pending.stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  for (handle, value_li, ord_row) in insert_li {
    store.insert(txn, &handle, &value_li).map_err(store_diag)?;
    gin_pending.borrow_mut().stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  Ok(())
}

/// Applies the trigger delta of a keyless table relative to its build-time baseline.
async fn flush_content_delta(req: FlushReq<'_>, base: &ContentBaseMap) -> PgResult<()> {
  let FlushReq {
    engine,
    txn,
    gin_pending,
    budget,
    meta,
    store,
    full_proj,
    mem_table,
  } = req;
  let col_pos_li = col_pos_map(meta);
  let mut remaining = base.clone();
  let mut insert_li = Vec::new();
  for ord_row in &mem_table.row_li {
    let value_li = ord_to_value_li(meta, full_proj, ord_row);
    let raw = encode_row(&value_li).map_err(store_diag)?;
    let reused = remaining
      .get_mut(&raw)
      .and_then(|handle_li| handle_li.pop());
    if reused.is_none() {
      insert_li.push((value_li, ord_row));
    }
  }
  for (_, handle_li) in remaining {
    for handle in handle_li {
      store.delete(txn, &handle).await.map_err(store_diag)?;
      gin_pending
        .borrow_mut()
        .stage_delete(&engine.tier2, meta.table_id.get(), &handle);
    }
  }
  for (value_li, ord_row) in insert_li {
    let handle = row_handle_for_insert(engine, meta, &value_li, budget).await?;
    store.insert(txn, &handle, &value_li).map_err(store_diag)?;
    gin_pending.borrow_mut().stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  Ok(())
}

async fn flush_keyed_table(req: FlushReq<'_>) -> PgResult<()> {
  let FlushReq {
    engine,
    txn,
    gin_pending,
    meta,
    store,
    full_proj,
    mem_table,
    ..
  } = req;
  let col_pos_li = col_pos_map(meta);
  let existing_li = store
    .scan(txn, None, None, SCAN_LIMIT, full_proj)
    .await
    .map_err(store_diag)?;
  let mut existing_map: MemRowMap = HashMap::with_capacity(existing_li.len());
  for (raw_key, value_li) in existing_li {
    let handle = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    existing_map.insert(handle.encode_handle(), (handle, value_li));
  }
  let mut update_li = Vec::new();
  let mut insert_li = Vec::new();
  for ord_row in &mem_table.row_li {
    let value_li = ord_to_value_li(meta, full_proj, ord_row);
    let Some(handle) = encode_pk_handle(meta, &value_li) else {
      continue;
    };
    match existing_map.remove(&handle.encode_handle()) {
      Some((_, existing_val_li)) => {
        if !value_row_eq(&row_value_li(&value_li), &row_value_li(&existing_val_li)) {
          update_li.push((handle, value_li, ord_row));
        }
      }
      None => insert_li.push((handle, value_li, ord_row)),
    }
  }
  for (_, (handle, _)) in existing_map {
    store.delete(txn, &handle).await.map_err(store_diag)?;
    gin_pending
      .borrow_mut()
      .stage_delete(&engine.tier2, meta.table_id.get(), &handle);
  }
  for (handle, value_li, ord_row) in update_li {
    store
      .update(txn, &handle, &value_li)
      .await
      .map_err(store_diag)?;
    let mut pending = gin_pending.borrow_mut();
    pending.stage_delete(&engine.tier2, meta.table_id.get(), &handle);
    pending.stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  for (handle, value_li, ord_row) in insert_li {
    store.insert(txn, &handle, &value_li).map_err(store_diag)?;
    gin_pending.borrow_mut().stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  Ok(())
}

async fn flush_content_table(req: FlushReq<'_>) -> PgResult<()> {
  let FlushReq {
    engine,
    txn,
    gin_pending,
    budget,
    meta,
    store,
    full_proj,
    mem_table,
  } = req;
  let col_pos_li = col_pos_map(meta);
  let raw_pair_li = store
    .scan_raw_dir(txn, (None, None), SCAN_LIMIT, false)
    .await
    .map_err(store_diag)?;
  let mut existing_map: HashMap<Vec<u8>, Vec<Handle>> = HashMap::with_capacity(raw_pair_li.len());
  for (raw_key, raw_value) in raw_pair_li {
    let handle = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    existing_map.entry(raw_value).or_default().push(handle);
  }
  let mut insert_li = Vec::new();
  for ord_row in &mem_table.row_li {
    let value_li = ord_to_value_li(meta, full_proj, ord_row);
    let raw = encode_row(&value_li).map_err(store_diag)?;
    let reused = existing_map
      .get_mut(&raw)
      .and_then(|handle_li| handle_li.pop());
    if reused.is_none() {
      insert_li.push((value_li, ord_row));
    }
  }
  for (_, handle_li) in existing_map {
    for handle in handle_li {
      store.delete(txn, &handle).await.map_err(store_diag)?;
      gin_pending
        .borrow_mut()
        .stage_delete(&engine.tier2, meta.table_id.get(), &handle);
    }
  }
  for (value_li, ord_row) in insert_li {
    let handle = row_handle_for_insert(engine, meta, &value_li, budget).await?;
    store.insert(txn, &handle, &value_li).map_err(store_diag)?;
    gin_pending.borrow_mut().stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  Ok(())
}

/// Appends trigger-inserted rows to a table whose pre-existing rows were not loaded.
async fn flush_append_table(req: FlushReq<'_>) -> PgResult<()> {
  let FlushReq {
    engine,
    txn,
    gin_pending,
    budget,
    meta,
    store,
    full_proj,
    mem_table,
  } = req;
  let col_pos_li = col_pos_map(meta);
  for ord_row in &mem_table.row_li {
    let value_li = ord_to_value_li(meta, full_proj, ord_row);
    let handle = row_handle_for_insert(engine, meta, &value_li, budget).await?;
    store.insert(txn, &handle, &value_li).map_err(store_diag)?;
    gin_pending.borrow_mut().stage_upsert(
      &engine.tier2,
      meta.table_id.get(),
      &handle,
      ord_row,
      &col_pos_li,
    );
  }
  Ok(())
}

/// Rebuilds the column-id keyed representation from an ordinal-layout PL row.
fn ord_to_value_li(
  meta: &TableMeta,
  full_proj: &[ColId],
  ord_row: &[OwnedDatum],
) -> Vec<(ColId, OwnedDatum)> {
  let mut value_li = Vec::with_capacity(full_proj.len());
  for cid in full_proj {
    let ord = meta
      .column_li
      .iter()
      .position(|col| col.col_id == *cid)
      .unwrap_or(0);
    let val = ord_row.get(ord).cloned().unwrap_or(OwnedDatum::Null);
    value_li.push((*cid, val));
  }
  value_li
}
