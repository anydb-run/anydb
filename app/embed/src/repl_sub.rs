//! Inbound logical replication subscriber runner and local TiKV apply sink.

use core::{cell::RefCell, result::Result, time::Duration};
use std::{rc::Rc, str::from_utf8};

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId, TimeoutBudget};
use anydb_catalog::{GeneratedKind, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::AutoIdCache;
use anydb_fts::TiKvGinStore;
use anydb_index::Handle;
use anydb_kv::{KeyspaceCodec, MockCluster, TiKvClient};
use anydb_partition::PartValue;
use anydb_pg_proto::{DynamicOidMap, PgOutputVersion, encode_datum_text};
use anydb_pg_repl::{
  Error as ReplError, InboundRelation, InboundRow, InboundSink, PgReplSubscriber,
  REPL_INBOUND_SOURCE, Result as ReplResult, SslMode, SubscriberCfg, decode_inbound_row,
  parse_text_copy_line,
};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{Either, select, spawn_local, time::sleep};
use hio_sync::AbortToken;
use ihash::HashMap;
use log::{debug, warn};

use crate::{
  engine::{CatalogDirectory, EngineCtx, SubscriptionEntry},
  sql::{
    dml::{coerce_for_column, col_pos_map, remap_row_if_needed},
    exec_bridge::{encode_pk_handle, handle_col, handle_of},
    util::unix_now_ms,
  },
  tier2::{GinDocAllocator, GinOp, GinWriteCtx, Tier2State, datum_to_part_value},
};

type WriteTarget = (TableMeta, TableStore, Handle, Vec<(ColId, OwnedDatum)>);

/// Parsed PostgreSQL `conninfo` target parameters for `CREATE SUBSCRIPTION`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnInfoSpec {
  /// Target PostgreSQL host.
  pub host: String,
  /// Target PostgreSQL port.
  pub port: u16,
  /// Login user name.
  pub user: String,
  /// Target database name.
  pub database: String,
  /// Login password.
  pub password: String,
  /// Requested TLS mode.
  pub ssl_mode: SslMode,
  /// Optional application name advertised on startup.
  pub application_name: Option<String>,
}

impl Default for ConnInfoSpec {
  fn default() -> Self {
    Self {
      host: String::from("127.0.0.1"),
      port: 5432,
      user: String::from("postgres"),
      database: String::from("postgres"),
      password: String::new(),
      ssl_mode: SslMode::Disable,
      application_name: Some(String::from("anydb")),
    }
  }
}

/// Parses a PostgreSQL libpq `key=value` connection string or `postgres://` URI.
///
/// # Errors
///
/// Returns a descriptive error string when syntax or port numbers are invalid.
pub fn parse_conninfo(conninfo: &str) -> Result<ConnInfoSpec, String> {
  let trimmed = conninfo.trim();
  if let Some(rest) = trimmed
    .strip_prefix("postgres://")
    .or_else(|| trimmed.strip_prefix("postgresql://"))
  {
    return parse_conninfo_uri(rest);
  }

  let mut spec = ConnInfoSpec::default();
  let raw = trimmed.as_bytes();
  let mut pos = 0_usize;
  while pos < raw.len() {
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= raw.len() {
      break;
    }
    let key_start = pos;
    while pos < raw.len() && !raw[pos].is_ascii_whitespace() && raw[pos] != b'=' {
      pos += 1;
    }
    let key = &trimmed[key_start..pos];
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= raw.len() || raw[pos] != b'=' {
      return Err(format!("invalid connection option near `{key}`"));
    }
    pos += 1;
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    let val = parse_conninfo_val(trimmed, &mut pos)?;
    apply_conninfo_kv(&mut spec, key, &val)?;
  }
  Ok(spec)
}

fn parse_conninfo_val(src: &str, pos: &mut usize) -> Result<String, String> {
  let raw = src.as_bytes();
  if *pos >= raw.len() {
    return Ok(String::new());
  }
  if raw[*pos] != b'\'' {
    let start = *pos;
    while *pos < raw.len() && !raw[*pos].is_ascii_whitespace() {
      *pos += 1;
    }
    return Ok(src[start..*pos].to_owned());
  }
  *pos += 1;
  let mut out = String::new();
  while *pos < raw.len() {
    let b = raw[*pos];
    if b == b'\\' {
      *pos += 1;
      if *pos < raw.len() {
        let ch = src[*pos..].chars().next().unwrap_or('\\');
        out.push(ch);
        *pos += ch.len_utf8();
      }
      continue;
    }
    if b == b'\'' {
      if *pos + 1 < raw.len() && raw[*pos + 1] == b'\'' {
        out.push('\'');
        *pos += 2;
        continue;
      }
      *pos += 1;
      return Ok(out);
    }
    let ch = src[*pos..].chars().next().unwrap_or_default();
    out.push(ch);
    *pos += ch.len_utf8();
  }
  Err(String::from("unterminated quoted conninfo value"))
}

fn parse_conninfo_uri(rest: &str) -> Result<ConnInfoSpec, String> {
  let mut spec = ConnInfoSpec::default();
  let (main_part, query) = rest.split_once('?').unwrap_or((rest, ""));
  let (authority, path) = main_part.split_once('/').unwrap_or((main_part, ""));
  if !path.is_empty() {
    spec.database = percent_decode(path);
  }
  let host_port = if let Some((userinfo, host_part)) = authority.rsplit_once('@') {
    if let Some((user, pass)) = userinfo.split_once(':') {
      if !user.is_empty() {
        spec.user = percent_decode(user);
      }
      spec.password = percent_decode(pass);
    } else if !userinfo.is_empty() {
      spec.user = percent_decode(userinfo);
    }
    host_part
  } else {
    authority
  };

  let host_port = host_port.split(',').next().unwrap_or(host_port);
  if !host_port.is_empty() {
    if let Some(bracketed) = host_port.strip_prefix('[') {
      if let Some((host, tail)) = bracketed.split_once(']') {
        if !host.is_empty() {
          spec.host = host.to_owned();
        }
        if let Some(port_str) = tail.strip_prefix(':') {
          spec.port = port_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port `{port_str}`"))?;
        }
      }
    } else if let Some((host, port_str)) = host_port.rsplit_once(':') {
      if !host.is_empty() {
        spec.host = host.to_owned();
      }
      if !port_str.is_empty() {
        spec.port = port_str
          .parse::<u16>()
          .map_err(|_| format!("invalid port `{port_str}`"))?;
      }
    } else {
      spec.host = host_port.to_owned();
    }
  }

  for pair in query.split('&') {
    if pair.is_empty() {
      continue;
    }
    if let Some((k, v)) = pair.split_once('=') {
      apply_conninfo_kv(&mut spec, k, &percent_decode(v))?;
    }
  }
  Ok(spec)
}

fn percent_decode(input: &str) -> String {
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0_usize;
  while i < bytes.len() {
    if bytes[i] == b'%'
      && i + 2 < bytes.len()
      && let Ok(hex) = from_utf8(&bytes[i + 1..i + 3])
      && let Ok(byte) = u8::from_str_radix(hex, 16)
    {
      out.push(byte);
      i += 3;
      continue;
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

fn apply_conninfo_kv(spec: &mut ConnInfoSpec, key: &str, val: &str) -> Result<(), String> {
  match key.to_ascii_lowercase().as_str() {
    "host" | "hostaddr" => {
      if !val.is_empty() {
        spec.host = val.to_owned();
      }
    }
    "port" => {
      spec.port = val
        .parse::<u16>()
        .map_err(|_| format!("invalid port `{val}`"))?;
    }
    "user" => {
      if !val.is_empty() {
        spec.user = val.to_owned();
      }
    }
    "dbname" => {
      if !val.is_empty() {
        spec.database = val.to_owned();
      }
    }
    "password" => spec.password = val.to_owned(),
    "application_name" => spec.application_name = (!val.is_empty()).then(|| val.to_owned()),
    "sslmode" => {
      spec.ssl_mode = val.parse::<SslMode>().map_err(|err| err.to_string())?;
    }
    _ => {}
  }
  Ok(())
}

/// Applies replicated changes from a remote publisher straight into local
/// [`TableStore`] with `txn_source = REPL_INBOUND_SOURCE` for loop avoidance.
/// Storage binding of one inbound replication sink.
pub struct InboundSinkStorage {
  /// Local cluster handle used for mock transactions.
  pub cluster: MockCluster,
  /// Real TiKV client when the sink targets a cluster.
  pub real_client: Option<TiKvClient>,
  /// Resolved keyspace of the target database.
  pub keyspace: KeyspaceCodec,
}

pub struct EmbedInboundSink {
  cluster: MockCluster,
  real_client: Option<TiKvClient>,
  keyspace: KeyspaceCodec,
  dir: Rc<RefCell<CatalogDirectory>>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  active_txn: Option<SqlTxn>,
  txn_source: u64,
  oid_map: DynamicOidMap,
  rel_table: HashMap<u32, InboundRelation>,
  last_rel: Option<InboundRelation>,
  tier2: Tier2State,
  auto_id: Rc<AutoIdCache>,
}

impl EmbedInboundSink {
  /// Creates an inbound sink targeting one `(tenant_id, db_id)` database.
  #[must_use]
  pub fn new(
    storage: InboundSinkStorage,
    dir: Rc<RefCell<CatalogDirectory>>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    auto_id: Rc<AutoIdCache>,
  ) -> Self {
    Self {
      cluster: storage.cluster,
      real_client: storage.real_client,
      keyspace: storage.keyspace,
      dir,
      tenant_id,
      db_id,
      active_txn: None,
      txn_source: REPL_INBOUND_SOURCE,
      oid_map: DynamicOidMap::new(),
      rel_table: HashMap::default(),
      last_rel: None,
      tier2: Tier2State::new(),
      auto_id,
    }
  }

  /// Attaches shared `Tier2State` so inbound writes route partitions and update GIN indexes.
  #[must_use]
  pub fn with_tier2(mut self, tier2: Tier2State) -> Self {
    self.tier2 = tier2;
    self
  }

  /// Replaces the dynamic extension OID lookup table (seeded from `pg_type`).
  pub fn set_oid_map(&mut self, oid_map: DynamicOidMap) {
    self.oid_map = oid_map;
  }

  fn has_local_table(&self, name: &str) -> bool {
    self
      .dir
      .borrow()
      .table(self.tenant_id, self.db_id, name)
      .is_some()
  }

  fn target_table(&self, rel: &InboundRelation) -> ReplResult<(TableMeta, TableStore)> {
    let meta = {
      let dir = self.dir.borrow();
      dir
        .table(self.tenant_id, self.db_id, &rel.relname)
        .map(|embed| embed.meta.clone())
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "target table \"{}.{}\" not found in local database",
            rel.nspname, rel.relname
          ))
        })?
    };
    let hcol = handle_col(&meta);
    let store =
      TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((meta, store))
  }

  fn leaf_table_li(&self, parent_name: &str) -> ReplResult<Vec<(TableMeta, TableStore)>> {
    let mut stack = self
      .tier2
      .partition_child_li(self.tenant_id, self.db_id, parent_name);
    let mut meta_li = Vec::new();
    {
      let dir = self.dir.borrow();
      while let Some(route) = stack.pop() {
        if self
          .tier2
          .is_partitioned(self.tenant_id, self.db_id, &route.child_name)
        {
          stack.extend(self.tier2.partition_child_li(
            self.tenant_id,
            self.db_id,
            &route.child_name,
          ));
          continue;
        }
        if let Some(embed) = dir.table(self.tenant_id, self.db_id, &route.child_name) {
          meta_li.push(embed.meta.clone());
        }
      }
    }
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      let hcol = handle_col(&meta);
      let store =
        TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
      out.push((meta, store));
    }
    Ok(out)
  }

  async fn delete_from_leaf_li(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
    parent_table_id: u64,
    leaf_li: &[(TableMeta, TableStore)],
  ) -> ReplResult<()> {
    let handle_li: Vec<Handle> = leaf_li
      .iter()
      .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
      .collect::<ReplResult<_>>()?;
    let mut gin_deleted = None;
    {
      let txn = self.ensure_txn().await?;
      for ((_, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        if leaf_store
          .delete(txn, &leaf_handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          gin_deleted = Some((parent_table_id, leaf_handle));
          break;
        }
      }
    }
    if let Some((table_id, handle)) = gin_deleted {
      let op = self.tier2.gin_op_delete(table_id, &handle);
      self.apply_gin_op(op).await?;
    }
    Ok(())
  }

  fn resolve_write_target(
    &self,
    parent: &TableMeta,
    val_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<WriteTarget> {
    let mut cur_meta = parent.clone();
    let mut cur_row = val_li.to_vec();
    while self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, cur_meta.name.as_str())
    {
      let key_col_li = self
        .tier2
        .partition_key_col_li(self.tenant_id, self.db_id, cur_meta.name.as_str())
        .unwrap_or_default();
      let mut key_row: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
      for cid in &key_col_li {
        let datum = cur_row
          .iter()
          .find(|(c, _)| c == cid)
          .map_or(&OwnedDatum::Null, |(_, d)| d);
        let pv = datum_to_part_value(datum).ok_or_else(|| {
          ReplError::Hook(format!(
            "no partition of relation \"{}\" found for row",
            cur_meta.name
          ))
        })?;
        key_row.push(pv);
      }
      let route = self
        .tier2
        .route_partition_row(
          self.tenant_id,
          self.db_id,
          cur_meta.name.as_str(),
          &[key_row],
        )
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "missing partition scheme for \"{}\"",
            cur_meta.name
          ))
        })?
        .map_err(ReplError::Hook)?;
      let child_meta = {
        let dir = self.dir.borrow();
        dir
          .table(self.tenant_id, self.db_id, &route.child_name)
          .map(|embed| embed.meta.clone())
          .ok_or_else(|| {
            ReplError::Hook(format!(
              "partition \"{}\" not found in local database",
              route.child_name
            ))
          })?
      };
      cur_row = remap_row_if_needed(&cur_meta, &child_meta, &cur_row);
      cur_meta = child_meta;
    }
    let hcol = handle_col(&cur_meta);
    let handle = encode_pk_handle(&cur_meta, &cur_row).unwrap_or_else(|| {
      let hval = cur_row
        .iter()
        .find(|(cid, _)| *cid == hcol)
        .map_or(&OwnedDatum::Null, |(_, d)| d);
      handle_of(hval)
    });
    let store =
      TableStore::new(cur_meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((cur_meta, store, handle, cur_row))
  }

  fn ordered_parent_row(parent: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> Vec<OwnedDatum> {
    parent
      .column_li
      .iter()
      .map(|col| {
        val_li
          .iter()
          .find(|(cid, _)| *cid == col.col_id)
          .map_or(OwnedDatum::Null, |(_, d)| d.clone())
      })
      .collect()
  }

  fn encode_inbound_row(
    relation: &InboundRelation,
    meta: &TableMeta,
    stored: &[(ColId, OwnedDatum)],
  ) -> ReplResult<InboundRow> {
    let mut value_li = Vec::with_capacity(relation.col_li.len());
    let mut binary_li = Vec::with_capacity(relation.col_li.len());
    for col in &relation.col_li {
      let col_id = meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str() == col.name)
        .or_else(|| {
          meta
            .column_li
            .iter()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(&col.name))
        })
        .map(|c| c.col_id);
      let datum = col_id
        .and_then(|cid| stored.iter().find(|(id, _)| *id == cid))
        .map_or(&OwnedDatum::Null, |(_, d)| d);
      if datum.is_null() {
        value_li.push(None);
      } else {
        let mut buf = Vec::new();
        encode_datum_text(datum.as_datum(), &mut buf)
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        value_li.push(Some(buf));
      }
      binary_li.push(false);
    }
    Ok(InboundRow {
      value_li,
      binary_li,
    })
  }

  async fn begin_txn(&self, txn_source: u64) -> ReplResult<SqlTxn> {
    let cfg = SqlTxnCfg::new().with_txn_source(txn_source);
    match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
        .await
        .map_err(|err| ReplError::Backend(err.to_string())),
      None => SqlTxn::begin_mock(self.cluster.clone(), self.keyspace.clone(), cfg)
        .await
        .map_err(|err| ReplError::Backend(err.to_string())),
    }
  }

  async fn ensure_txn(&mut self) -> ReplResult<&mut SqlTxn> {
    if self.active_txn.is_none() {
      let txn = self.begin_txn(self.txn_source).await?;
      self.active_txn = Some(txn);
    }
    self
      .active_txn
      .as_mut()
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))
  }

  /// Applies one staged GIN mutation to the active inbound transaction.
  async fn apply_gin_op(&mut self, op: Option<GinOp>) -> ReplResult<()> {
    let Some(op) = op else {
      return Ok(());
    };
    if self.active_txn.is_none() {
      let txn = self.begin_txn(self.txn_source).await?;
      self.active_txn = Some(txn);
    }
    let Self {
      active_txn,
      tier2,
      auto_id,
      tenant_id,
      db_id,
      ..
    } = self;
    let txn = active_txn
      .as_mut()
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))?;
    let mut store = TiKvGinStore::new(txn);
    let alloc = GinDocAllocator::new(auto_id.as_ref());
    let ctx = GinWriteCtx {
      tenant_id: *tenant_id,
      db_id: *db_id,
      now_ms: unix_now_ms(),
      budget: TimeoutBudget::empty(),
    };
    tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
      .await
      .map_err(ReplError::Hook)
  }

  fn map_full_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<MappedRow> {
    let decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped || col_meta.attgenerated != GeneratedKind::None {
        continue;
      }
      let matched = relation
        .col_li
        .iter()
        .enumerate()
        .find(|(_, c)| c.name == col_meta.name.as_str())
        .or_else(|| {
          relation
            .col_li
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(col_meta.name.as_str()))
        });
      let datum = match matched.and_then(|(idx, _)| decoded_li.get(idx).cloned()) {
        Some(raw_datum) => coerce_for_column(col_meta, raw_datum)
          .map_err(|diag| ReplError::Hook(diag.message.to_string()))?,
        None => col_meta.default_val.clone().unwrap_or(OwnedDatum::Null),
      };
      val_li.push((col_meta.col_id, datum));
    }
    let hcol = handle_col(meta);
    let handle = encode_pk_handle(meta, &val_li).unwrap_or_else(|| {
      let handle_datum = val_li
        .iter()
        .find(|(cid, _)| *cid == hcol)
        .map_or(&OwnedDatum::Null, |(_, d)| d);
      handle_of(handle_datum)
    });
    Ok((handle, val_li))
  }

  fn extract_handle_from_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Handle> {
    // A full old row follows the same path as an insert, so composite primary
    // keys produce the same encoded handle on both sides of an UPDATE.
    if row.value_li.len() == relation.col_li.len() {
      return self
        .map_full_row(relation, row, meta)
        .map(|(handle, _)| handle);
    }
    let key_idx_li = relation.key_index_li();
    if key_idx_li.len() != row.value_li.len() {
      return Err(ReplError::Protocol(format!(
        "replica key tuple width {} does not match {} key columns",
        row.value_li.len(),
        key_idx_li.len()
      )));
    }
    let mut key_col_li = Vec::with_capacity(key_idx_li.len());
    for idx in &key_idx_li {
      let col = relation
        .col_li
        .get(*idx)
        .ok_or_else(|| ReplError::Protocol(String::from("missing key column descriptor")))?;
      key_col_li.push(col.clone());
    }
    let key_rel = InboundRelation {
      rel_id: relation.rel_id,
      nspname: relation.nspname.clone(),
      relname: relation.relname.clone(),
      replica_identity: relation.replica_identity,
      col_li: key_col_li,
    };
    let decoded_li = decode_inbound_row(&key_rel, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(decoded_li.len());
    for (key_col, datum) in key_rel.col_li.iter().zip(decoded_li) {
      let Some(target) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.eq_ignore_ascii_case(&key_col.name))
      else {
        continue;
      };
      let coerced = coerce_for_column(target, datum)
        .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
      val_li.push((target.col_id, coerced));
    }
    if let Some(handle) = encode_pk_handle(meta, &val_li) {
      return Ok(handle);
    }
    // Tables without a primary key fall back to the synthetic handle column.
    let hcol = handle_col(meta);
    let hval = val_li
      .iter()
      .find(|(cid, _)| *cid == hcol)
      .map_or(&OwnedDatum::Null, |(_, datum)| datum);
    Ok(handle_of(hval))
  }
}

impl InboundSink for EmbedInboundSink {
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    self.txn_source = txn_source;
    if let Some(mut prev) = self.active_txn.take() {
      let _ = prev.rollback().await;
    }
    let txn = self.begin_txn(txn_source).await?;
    self.active_txn = Some(txn);
    Ok(())
  }

  async fn commit(&mut self) -> ReplResult<()> {
    if let Some(mut txn) = self.active_txn.take() {
      txn
        .commit()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))?;
    }
    Ok(())
  }

  async fn abort(&mut self) -> ReplResult<()> {
    if let Some(mut txn) = self.active_txn.take() {
      txn
        .rollback()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))?;
    }
    Ok(())
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.last_rel = Some(relation.clone());
    self.rel_table.insert(relation.rel_id, relation.clone());
    Ok(())
  }

  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    let (meta, _) = self.target_table(relation)?;
    let (_, val_li) = self.map_full_row(relation, row, &meta)?;
    let (_, target_store, write_handle, target_val_li) =
      self.resolve_write_target(&meta, &val_li)?;
    let ord_row = Self::ordered_parent_row(&meta, &val_li);
    let col_pos = col_pos_map(&meta);
    let txn = self.ensure_txn().await?;
    let updated = target_store
      .update(txn, &write_handle, &target_val_li)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    if !updated {
      target_store
        .insert(txn, &write_handle, &target_val_li)
        .map_err(|err| ReplError::Hook(err.to_string()))?;
    }
    let op = self
      .tier2
      .gin_op_upsert(meta.table_id.get(), &write_handle, &ord_row, &col_pos);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    let (meta, _) = self.target_table(relation)?;
    let (_, val_li) = self.map_full_row(relation, row, &meta)?;
    let (_, target_store, new_handle, target_val_li) = self.resolve_write_target(&meta, &val_li)?;
    let old_handle = match old {
      Some(old_row) => Some(self.extract_handle_from_row(relation, old_row, &meta)?),
      None => None,
    };
    let partitioned = self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str());
    let leaf_li = if partitioned {
      self.leaf_table_li(meta.name.as_str())?
    } else {
      Vec::new()
    };
    let ord_row = Self::ordered_parent_row(&meta, &val_li);
    let col_pos = col_pos_map(&meta);
    let updated = {
      let mut prev_deleted = false;
      let txn = self.ensure_txn().await?;
      if !partitioned
        && let Some(ref prev_handle) = old_handle
        && *prev_handle != new_handle
      {
        let _ = target_store
          .delete(txn, prev_handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        prev_deleted = true;
      }

      let updated = target_store
        .update(txn, &new_handle, &target_val_li)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?;
      (updated, prev_deleted)
    };
    let (updated, prev_deleted) = updated;
    if prev_deleted && let Some(ref prev_handle) = old_handle {
      let op = self.tier2.gin_op_delete(meta.table_id.get(), prev_handle);
      self.apply_gin_op(op).await?;
    }

    if !updated {
      if partitioned && let Some(old_row) = old {
        self
          .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
          .await?;
      }
      let txn = self.ensure_txn().await?;
      target_store
        .insert(txn, &new_handle, &target_val_li)
        .map_err(|err| ReplError::Hook(err.to_string()))?;
    } else if partitioned
      && let Some(old_row) = old
      && let Some(ref prev_handle) = old_handle
      && *prev_handle != new_handle
    {
      self
        .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
        .await?;
    }
    let op = self
      .tier2
      .gin_op_upsert(meta.table_id.get(), &new_handle, &ord_row, &col_pos);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    let (meta, store) = self.target_table(relation)?;
    if self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
    {
      let leaf_li = self.leaf_table_li(meta.name.as_str())?;
      return self
        .delete_from_leaf_li(relation, key, meta.table_id.get(), &leaf_li)
        .await;
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let txn = self.ensure_txn().await?;
    let _ = store
      .delete(txn, &handle)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    let op = self.tier2.gin_op_delete(meta.table_id.get(), &handle);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn truncate(&mut self, rel_id_li: &[u32], _option: u8) -> ReplResult<()> {
    let rel_li: Vec<InboundRelation> = rel_id_li
      .iter()
      .filter_map(|id| self.rel_table.get(id).cloned())
      .collect();
    for rel in rel_li {
      let Ok((meta, store)) = self.target_table(&rel) else {
        continue;
      };
      let parent_table_id = meta.table_id.get();
      let target_li = if self
        .tier2
        .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
      {
        self.leaf_table_li(meta.name.as_str())?
      } else {
        vec![(meta, store)]
      };
      let mut deleted_handle_li = Vec::new();
      {
        let txn = self.ensure_txn().await?;
        for (_, tstore) in target_li {
          let proj = tstore.full_projection();
          let pair_li = tstore
            .scan(txn, None, None, u32::MAX, &proj)
            .await
            .map_err(|err| ReplError::Hook(err.to_string()))?;
          for (raw_key, _) in pair_li {
            let handle = tstore
              .decode_row_handle(&raw_key)
              .map_err(|err| ReplError::Hook(err.to_string()))?;
            let _ = tstore
              .delete(txn, &handle)
              .await
              .map_err(|err| ReplError::Hook(err.to_string()))?;
            deleted_handle_li.push(handle);
          }
        }
      }
      for handle in deleted_handle_li {
        let op = self.tier2.gin_op_delete(parent_table_id, &handle);
        self.apply_gin_op(op).await?;
      }
    }
    Ok(())
  }

  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    let (meta, store) = self.target_table(relation)?;
    if self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
    {
      let leaf_li = self.leaf_table_li(meta.name.as_str())?;
      let handle_li: Vec<Handle> = leaf_li
        .iter()
        .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
        .collect::<ReplResult<_>>()?;
      let txn = self.ensure_txn().await?;
      for ((leaf_meta, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        let proj = leaf_store.full_projection();
        if let Some(stored) = leaf_store
          .get(txn, &leaf_handle, &proj)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          return Ok(Some(Self::encode_inbound_row(
            relation, leaf_meta, &stored,
          )?));
        }
      }
      return Ok(None);
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let proj = store.full_projection();
    let txn = self.ensure_txn().await?;
    let Some(stored) = store
      .get(txn, &handle, &proj)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    Ok(Some(Self::encode_inbound_row(relation, &meta, &stored)?))
  }

  async fn copy_row(&mut self, raw: &[u8]) -> ReplResult<()> {
    let rel = self.last_rel.clone().ok_or_else(|| {
      ReplError::Protocol(String::from("COPY row arrived before relation metadata"))
    })?;
    if raw.is_empty() {
      return Ok(());
    }
    let trimmed = raw.strip_suffix(b"\n").unwrap_or(raw);
    for raw_line in trimmed.split(|byte| *byte == b'\n') {
      let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
      if line == b"\\." || (line.is_empty() && rel.col_li.len() != 1) {
        continue;
      }
      let inbound_row = parse_text_copy_line(line, rel.col_li.len())?;
      self.insert(&rel, &inbound_row).await?;
    }
    Ok(())
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> ReplResult<()> {
    Ok(())
  }
}

/// Spawns one local inbound replication worker task for an enabled subscription.
///
/// The task exits automatically when aborted via [`EngineCtx::stop_subscription`]
/// or when [`EngineCtx`] drops.
pub(crate) fn spawn_subscription(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  entry: &SubscriptionEntry,
) {
  if !entry.enabled || entry.conninfo.trim().is_empty() {
    return;
  }
  let conn_spec = match parse_conninfo(&entry.conninfo) {
    Ok(spec) => spec,
    Err(err) => {
      warn!("subscription `{}` has invalid conninfo: {err}", entry.name);
      return;
    }
  };
  let (run_id, abort) = engine.register_subscription_abort(auth.tenant_id, auth.db_id, &entry.name);
  let sink = EmbedInboundSink::new(
    InboundSinkStorage {
      cluster: engine.cluster.clone(),
      real_client: engine.real_client.clone(),
      keyspace: engine.keyspace.clone(),
    },
    Rc::clone(&engine.dir),
    auth.tenant_id,
    auth.db_id,
    Rc::clone(&engine.auto_id),
  )
  .with_tier2(engine.tier2.clone_repl_handle());
  let sub_entry = entry.clone();
  let weak_sub = Rc::downgrade(&engine.sub_abort);

  spawn_local(async move {
    run_subscription_loop(conn_spec, sub_entry, sink, abort).await;
    if let Some(sub_map) = weak_sub.upgrade() {
      sub_map.borrow_mut().retain(|_, (id, _)| *id != run_id);
    }
  });
}

type MappedRow = (Handle, Vec<(ColId, OwnedDatum)>);

async fn run_subscription_loop(
  conn_spec: ConnInfoSpec,
  entry: SubscriptionEntry,
  mut sink: EmbedInboundSink,
  abort: AbortToken,
) {
  let mut cfg = SubscriberCfg::new(
    &conn_spec.host,
    conn_spec.port,
    &conn_spec.user,
    &conn_spec.database,
    &conn_spec.password,
    &entry.slot_name,
  );
  cfg.ssl_mode = conn_spec.ssl_mode;
  cfg.application_name = conn_spec.application_name;
  cfg.proto_version = PgOutputVersion::V4;
  cfg.publication_li = entry.pub_li.clone();
  cfg.binary = entry.binary;

  let mut copy_pending = entry.copy_data;
  let mut create_slot_pending = entry.create_slot;
  let mut recreate_slot = false;
  let mut start_lsn = 0_u64;
  let mut init_fail_cnt = 0_u32;

  while !abort.is_aborted() {
    let mut sub = match select(abort.aborted(), PgReplSubscriber::connect(cfg.clone())).await {
      Either::Left(()) => break,
      Either::Right(Ok(sub)) => {
        init_fail_cnt = 0;
        sub
      }
      Either::Right(Err(err)) => {
        init_fail_cnt = init_fail_cnt.saturating_add(1);
        debug!(
          "subscription `{}` connect error (attempt {init_fail_cnt}): {err}",
          entry.name
        );
        if start_lsn == 0 && init_fail_cnt >= 5 {
          warn!(
            "subscription `{}` gave up connecting after {init_fail_cnt} attempts: {err}",
            entry.name
          );
          break;
        }
        if wait_or_abort(&abort, Duration::from_millis(200)).await {
          break;
        }
        continue;
      }
    };

    if let Err(err) = sub.identify_system().await {
      warn!(
        "subscription `{}` IDENTIFY_SYSTEM failed: {err}",
        entry.name
      );
      if wait_or_abort(&abort, Duration::from_millis(200)).await {
        break;
      }
      continue;
    }

    if let Err(err) = sub.load_remote_extension_type().await {
      warn!(
        "subscription `{}` extension type discovery failed: {err}",
        entry.name
      );
      if wait_or_abort(&abort, Duration::from_millis(200)).await {
        break;
      }
      continue;
    }
    sink.set_oid_map(sub.oid_map().clone());

    let discovered_table_li = if copy_pending {
      match sub.discover_publication_table_li().await {
        Ok(table_li) => Some(table_li),
        Err(err) => {
          warn!(
            "subscription `{}` publication discovery failed: {err}",
            entry.name
          );
          None
        }
      }
    } else {
      None
    };

    let mut exported_snapshot: Option<String> = None;
    if create_slot_pending {
      if recreate_slot {
        let _ = sub.drop_replication_slot().await;
        recreate_slot = false;
      }
      match sub.create_replication_slot().await {
        Ok(created) => {
          create_slot_pending = false;
          if start_lsn == 0 {
            start_lsn = created.consistent_point;
          }
          exported_snapshot = created.snapshot_name;
        }
        Err(err) => {
          let msg = err.to_string();
          if msg.contains("already exists") {
            create_slot_pending = false;
          } else {
            warn!("subscription `{}` slot creation failed: {msg}", entry.name);
          }
        }
      }
    }

    if copy_pending {
      let table_li = match discovered_table_li {
        Some(list) => Ok(list),
        None => sub.discover_publication_table_li().await,
      };
      match table_li {
        Ok(tbl_li) => {
          match run_initial_copy(&mut sub, &mut sink, exported_snapshot.as_deref(), tbl_li).await {
            Ok(()) => {
              sink.set_oid_map(sub.oid_map().clone());
              copy_pending = false;
            }
            Err(err) => {
              warn!("subscription `{}` initial copy failed: {err}", entry.name);
              // Re-export a consistent snapshot on retry if this subscription owns the slot.
              if entry.create_slot && !create_slot_pending {
                recreate_slot = true;
                create_slot_pending = true;
                start_lsn = 0;
              }
              if wait_or_abort(&abort, Duration::from_millis(250)).await {
                break;
              }
              continue;
            }
          }
        }
        Err(err) => {
          warn!(
            "subscription `{}` publication discovery failed: {err}",
            entry.name
          );
          if wait_or_abort(&abort, Duration::from_millis(250)).await {
            break;
          }
          continue;
        }
      }
    }

    if let Err(err) = sub.start_replication(start_lsn).await {
      warn!(
        "subscription `{}` START_REPLICATION failed: {err}",
        entry.name
      );
      if wait_or_abort(&abort, Duration::from_millis(250)).await {
        break;
      }
      continue;
    }

    let res = sub.run(&mut sink, &abort).await;
    if sub.applied_lsn() > start_lsn {
      start_lsn = sub.applied_lsn();
    }
    if abort.is_aborted() {
      break;
    }
    if let Err(err) = res {
      warn!(
        "subscription `{}` stream ended with error: {err}",
        entry.name
      );
    }
    if wait_or_abort(&abort, Duration::from_millis(200)).await {
      break;
    }
  }
}

async fn run_initial_copy(
  sub: &mut PgReplSubscriber,
  sink: &mut EmbedInboundSink,
  snapshot_name: Option<&str>,
  table_li: Vec<(String, String)>,
) -> ReplResult<()> {
  let target_li: Vec<(String, String)> = table_li
    .into_iter()
    .filter(|(_, t)| sink.has_local_table(t))
    .collect();
  if target_li.is_empty() {
    return Ok(());
  }

  let using_snapshot = if let Some(snap) = snapshot_name
    && !snap.is_empty()
  {
    let begin_ok = sub
      .exec_sql("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ")
      .await
      .is_ok();
    if begin_ok {
      let snap_lit = snap.replace('\'', "''");
      let snap_ok = sub
        .exec_sql(&format!("SET TRANSACTION SNAPSHOT '{snap_lit}'"))
        .await
        .is_ok();
      if snap_ok {
        true
      } else {
        let _ = sub.exec_sql("ROLLBACK").await;
        false
      }
    } else {
      false
    }
  } else {
    false
  };

  for (schema, table) in &target_li {
    if let Err(err) = sub.copy_initial_table(schema, table, sink).await {
      if using_snapshot {
        let _ = sub.exec_sql("ROLLBACK").await;
      }
      return Err(err);
    }
  }

  if using_snapshot {
    let _ = sub.exec_sql("COMMIT").await;
  }
  Ok(())
}

async fn wait_or_abort(abort: &AbortToken, dur: Duration) -> bool {
  if abort.is_aborted() {
    return true;
  }
  matches!(select(abort.aborted(), sleep(dur)).await, Either::Left(()))
}
