//! Org, database and schema-version API.

mod mutate;

use anydb_base::Tso;
use ihash::HashMap;
pub use mutate::DatabasePhysTableAlloc;

use super::*;
use crate::key::{
  SYS_SCHEMA_VER, db_generation_key, parse_schema_diff_key, parse_schema_ver_key, table_prefix_with,
};

/// Inputs for an atomic database rename.
#[derive(Clone, Copy)]
pub struct RenameDatabaseReq<'a> {
  /// Org owning the database.
  pub org_id: OrgId,
  /// Logical database identifier.
  pub db_id: DatabaseId,
  /// New display name persisted in `DatabaseMeta`.
  pub new_name: &'a str,
  /// Dialect-normalized name encoded in `db_name_key`.
  pub new_normalized_name: &'a str,
  /// Org limits enforced on the updated descriptor.
  pub org_policy: Option<OrgPolicy>,
}

/// Maximum number of dependent rows deleted by one bounded transaction.
const DELETE_CHUNK: usize = 512;

impl<B: KvStore> Catalog<B> {
  /// Lists every database descriptor belonging to `org_id`.
  pub async fn list_database_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<DatabaseMeta>> {
    let begin = db_org_prefix(org_id.get());
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut db_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      db_li.push(DatabaseMeta::decode(&raw)?);
    }
    Ok(db_li)
  }

  /// Seeds one per-database schema version fence outside the cluster epoch.
  ///
  /// Production schema changes must never call this: `schema_publish_li`
  /// advances the per-database version, the cluster epoch row and the diff
  /// journal in one CAS-arbitrated transaction, while a raw fence write would
  /// let two unrelated changes share one epoch. Only cross-crate test fixtures
  /// that install arbitrary historical versions may use this seed.
  pub async fn put_schema_ver(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ver: SchemaVer,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .put_raw(
        &schema_ver_key(org_id.get(), db_id.get()),
        &ver.encode(),
        budget,
      )
      .await
  }

  /// Loads one per-database schema version fence.
  pub async fn get_schema_ver(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<SchemaVer>> {
    let raw = self
      .get_raw(&schema_ver_key(org_id.get(), db_id.get()), budget)
      .await?;
    raw.map(|raw| SchemaVer::decode(&raw)).transpose()
  }

  /// Lists every schema diff record in global version order.
  pub async fn list_schema_diff_li(&self, budget: TimeoutBudget) -> Result<Vec<SchemaDiff>> {
    let begin = schema_diff_prefix();
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut diff_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      diff_li.push(SchemaDiff::decode(&raw)?);
    }
    Ok(diff_li)
  }

  /// Returns the minimum control-plane CDC timestamp applied by every live
  /// compute node.
  ///
  /// An expired or missing node lease does not lower the watermark: only live
  /// nodes can still be in flight. Returns `None` when no node is live, so the
  /// caller has no proof that any history is safe to drop.
  pub async fn schema_diff_watermark(&self, budget: TimeoutBudget) -> Result<Option<u64>> {
    let now_ms = self.store_now_ms(budget).await?;
    let mut watermark: Option<u64> = None;
    for lease in self.list_node_lease_li(budget).await? {
      if lease.is_live(now_ms) {
        watermark = Some(watermark.map_or(lease.applied_control_ts, |current| {
          current.min(lease.applied_control_ts)
        }));
      }
    }
    Ok(watermark)
  }

  /// Truncates schema diffs below each database's applied watermark.
  ///
  /// The cluster watermark is the minimum `applied_control_ts` across live node
  /// leases. Pruning is strictly per `(org_id, db_id)`: version numbers are
  /// database-local and never comparable across databases. For a database whose
  /// latest publish snapshot is at or below the watermark, every diff below its
  /// latest version is committed before that snapshot and can be deleted while
  /// the latest version stays durable for an in-flight node. A database whose
  /// latest publish is newer than the watermark is left untouched.
  pub async fn truncate_schema_diff(&self, budget: TimeoutBudget) -> Result<usize> {
    let Some(watermark) = self.schema_diff_watermark(budget).await? else {
      return Ok(0);
    };
    if watermark == 0 {
      return Ok(0);
    }
    let ts = self.store_ts_u64(budget).await?;
    let begin = table_prefix_with(SYS_SCHEMA_VER, 0);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let mut threshold_map: HashMap<(u64, u64), u64> = HashMap::default();
    let mut cursor = begin;
    loop {
      let (pair_li, next) = self
        .scan_page_at(cursor.clone(), end.clone(), ts, DELETE_CHUNK as u32, budget)
        .await?;
      for (key, raw) in pair_li {
        let (org_id, db_id) = parse_schema_ver_key(&key).ok_or(Error::CorruptKey)?;
        let ver = SchemaVer::decode(&raw)?;
        if ver.version > 0 && watermark >= ver.updated_ts_ms {
          threshold_map.insert((org_id, db_id), ver.version);
        }
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
      if cursor >= end {
        break;
      }
    }
    let mut removed = 0_usize;
    for ((org_id, db_id), version) in threshold_map {
      removed = removed.saturating_add(
        self
          .delete_schema_diff_db_below(org_id, db_id, version, budget)
          .await?,
      );
    }
    Ok(removed)
  }

  /// Deletes schema diffs of one database whose version is below `watermark`.
  async fn delete_schema_diff_db_below(
    &self,
    org_id: u64,
    db_id: u64,
    watermark: u64,
    budget: TimeoutBudget,
  ) -> Result<usize> {
    let begin = schema_diff_db_prefix(org_id, db_id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let mut cursor = begin;
    let mut removed = 0_usize;
    let mut attempt = 0_u32;
    loop {
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let (pair_li, next) = self
        .scan_page_at(cursor.clone(), end.clone(), ts, DELETE_CHUNK as u32, budget)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let mut delete_key_li = Vec::new();
      for (key, _) in pair_li {
        let (key_org, key_db, version) = parse_schema_diff_key(&key).ok_or(Error::CorruptKey)?;
        if key_org == org_id && key_db == db_id && version < watermark {
          delete_key_li.push(key);
        }
      }
      if !delete_key_li.is_empty() {
        let mutation_li: Vec<CatalogMutation> = delete_key_li
          .iter()
          .map(|key| CatalogMutation::delete(key))
          .collect();
        match self.commit_txn(txn, mutation_li, budget).await {
          Ok(_) => removed = removed.saturating_add(delete_key_li.len()),
          Err(Error::Kv(err)) if is_cas_conflict(&err) => {
            if attempt >= UPDATE_CONFLICT_RETRY_MAX {
              return Err(Error::Kv(err));
            }
            attempt = attempt.saturating_add(1);
            hio::maybe_yield().await;
            continue;
          }
          Err(err) => return Err(err),
        }
      } else {
        let _ = txn.rollback().await;
      }
      attempt = 0;
      let Some(next) = next else {
        break;
      };
      cursor = next;
      if cursor >= end {
        break;
      }
    }
    Ok(removed)
  }

  /// Publishes one database descriptor.
  ///
  /// `DatabaseId(0)` is rejected because the org row lives in the same
  /// system table with its own marker and must never be overwritten.
  pub async fn register_database(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    org_policy: Option<OrgPolicy>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .register_database_ts(org_id, meta, org_policy, budget)
      .await
      .map(|_| ())
  }

  /// Publishes one database descriptor and returns its commit timestamp.
  pub async fn register_database_ts(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    org_policy: Option<OrgPolicy>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    self
      .register_database_named_ts(org_id, meta, meta.name.as_str(), org_policy, budget)
      .await
  }

  /// Publishes one database descriptor together with its dialect-normalized
  /// unique name key `(org_id, normalized_name)` and returns the commit
  /// timestamp.
  pub async fn register_database_named_ts(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    normalized_name: &str,
    org_policy: Option<OrgPolicy>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    validate_db_policy(meta, org_policy)?;
    self
      .insert_database(org_id, meta, normalized_name, Vec::new(), budget)
      .await
  }

  /// Publish a database with its initial schema and policy metadata. A
  /// concurrent opener must never observe a partially initialized database.
  pub async fn register_database_seeded(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    schema: &MetaObject,
    policy: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    validate_db_policy(meta, None)?;
    if [schema, policy]
      .iter()
      .any(|obj| obj.org_id != org_id || obj.db_id != meta.db_id)
    {
      return Err(Error::CorruptValue);
    }
    let schema_key = schema_key(org_id.get(), meta.db_id.get(), schema.schema_id.get());
    let schema_name_key = meta_name_key(
      org_id.get(),
      meta.db_id.get(),
      0,
      CatalogNameKind::Schema,
      schema.name.as_str(),
    );
    let policy_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      meta.db_id.get(),
      policy.schema_id.get(),
      policy.object_id,
    );
    let generation = db_generation_key(org_id.get(), meta.db_id.get());
    let initial = vec![
      CatalogMutation::put(&generation, &meta.owner_role_id.get().to_be_bytes())
        .with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&schema_key, &schema.encode()?).with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&schema_name_key, &schema.schema_id.get().to_be_bytes())
        .with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&policy_key, &policy.encode()?).with_cond(WriteCond::IfAbsent),
    ];
    self
      .insert_database(org_id, meta, &meta.name, initial, budget)
      .await
  }

  /// Validate a managed generation at one snapshot. Fence a never-installed
  /// generation before releasing a conflicting reservation to a new caller.
  pub async fn check_database_seed(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    policy: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let deadline = budget_deadline(budget)?;
    let txn = self.begin_txn(budget).await?;
    let org = org_id.get();
    let db = meta.db_id.get();
    let row_li = txn
      .batch_get(
        &[
          &db_generation_key(org, db),
          &db_name_key(org, &meta.name),
          &db_key(org, db),
          &meta_object_key(
            MetaKind::Extension.table_id(),
            org,
            db,
            policy.schema_id.get(),
            policy.object_id,
          ),
        ],
        deadline,
      )
      .await?;
    let [generation, name, descriptor, marker] = row_li.as_slice() else {
      return Err(Error::CorruptValue);
    };
    let foreign = name
      .as_ref()
      .is_some_and(|id| id.as_slice() != db.to_be_bytes());
    let rejected = generation.as_deref() == Some(&0_u64.to_be_bytes());
    if rejected || (foreign && generation.is_none() && descriptor.is_none()) {
      if !rejected {
        // A concurrent installer either wins this precondition or can never
        // publish this generation, even if the foreign name is later freed.
        let key = db_generation_key(org, db);
        let fence = CatalogMutation::put(&key, &0_u64.to_be_bytes()).with_cond(WriteCond::IfAbsent);
        self.commit_txn(txn, vec![fence], budget).await?;
      } else {
        let _ = txn.rollback().await;
      }
      return Err(Error::DatabaseExists {
        org_id,
        name: meta.name.to_string(),
      });
    }
    let _ = txn.rollback().await;
    let retired = || Error::DatabaseNotFound {
      org_id,
      db_id: meta.db_id,
    };
    let current = DatabaseMeta::decode(descriptor.as_deref().ok_or_else(retired)?)?;
    if generation.as_deref() != Some(&meta.owner_role_id.get().to_be_bytes())
      || name.is_none()
      || foreign
      || current.db_id != meta.db_id
      || current.name != meta.name
      || current.owner_role_id != meta.owner_role_id
      || !current.allow_connections
      || marker.as_deref() != Some(policy.encode()?.as_slice())
    {
      return Err(retired());
    }
    Ok(())
  }

  async fn insert_database(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    normalized_name: &str,
    mut mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    reject_reserved_db(meta.db_id)?;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let name_key = db_name_key(org_id.get(), normalized_name);
    mutation_li.extend([
      CatalogMutation::put(&db_row_key, &meta.encode()?).with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&name_key, &meta.db_id.get().to_be_bytes())
        .with_cond(WriteCond::IfAbsent),
    ]);
    if normalized_name != meta.name.as_str() {
      let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
      mutation_li.push(
        CatalogMutation::put(&norm_key, normalized_name.as_bytes()).with_cond(WriteCond::IfAbsent),
      );
    }
    match self.mutate(mutation_li, budget).await {
      Ok(ts) => Ok(Tso::new(ts)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => {
        if self.probe_name_exists(&name_key, budget).await? {
          return Err(Error::DatabaseExists {
            org_id,
            name: meta.name.to_string(),
          });
        }
        Err(Error::Kv(err))
      }
      Err(err) => Err(err),
    }
  }

  /// Loads one database descriptor.
  pub async fn get_database(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DatabaseMeta>> {
    Ok(self.get_database_with_ts(org_id, db_id, budget).await?.0)
  }

  /// Loads one database descriptor together with the storage snapshot timestamp.
  pub async fn get_database_with_ts(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<(Option<DatabaseMeta>, Tso)> {
    reject_reserved_db(db_id)?;
    let deadline = budget_deadline(budget)?;
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let raw = txn
      .get(&db_key(org_id.get(), db_id.get()), deadline)
      .await?;
    let meta = raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()?;
    Ok((meta, Tso::new(ts)))
  }

  /// Loads one database descriptor by its dialect-normalized name.
  ///
  /// Executes at most two point lookups inside a single snapshot: first
  /// `db_name_key(org, normalized_name)`, then `db_key(org, db_id)`.
  pub async fn get_database_by_name(
    &self,
    org_id: OrgId,
    normalized_name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<DatabaseMeta>> {
    Ok(
      self
        .get_database_by_name_with_ts(org_id, normalized_name, budget)
        .await?
        .0,
    )
  }

  /// Loads one database descriptor by its dialect-normalized name together with
  /// the storage snapshot timestamp, performing at most two point lookups.
  pub async fn get_database_by_name_with_ts(
    &self,
    org_id: OrgId,
    normalized_name: &str,
    budget: TimeoutBudget,
  ) -> Result<(Option<DatabaseMeta>, Tso)> {
    let deadline = budget_deadline(budget)?;
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let name_key = db_name_key(org_id.get(), normalized_name);
    let Some(id_raw) = txn.get(&name_key, deadline).await? else {
      return Ok((None, Tso::new(ts)));
    };
    let db_id = DatabaseId::new(decode_u64_be(&id_raw)?);
    reject_reserved_db(db_id)?;
    let raw = txn
      .get(&db_key(org_id.get(), db_id.get()), deadline)
      .await?;
    let meta = raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()?;
    Ok((meta, Tso::new(ts)))
  }

  /// Probes whether `name_key` exists, yielding briefly if a concurrent writer
  /// is still finishing its commit.
  async fn probe_name_exists(&self, name_key: &[u8], budget: TimeoutBudget) -> Result<bool> {
    let mut attempt = 0_u32;
    loop {
      match self.get_raw(name_key, budget).await {
        Ok(val) => return Ok(val.is_some()),
        Err(Error::Kv(KvErr::KeyLocked)) if attempt < UPDATE_CONFLICT_RETRY_MAX => {
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }
}

/// Inputs for an atomic database descriptor and name-key update.
struct DbUpdateReq<'a> {
  org_id: OrgId,
  meta: &'a DatabaseMeta,
  old_normalized_name: &'a str,
  new_normalized_name: &'a str,
  has_norm_row: bool,
}

/// Validates a database descriptor against its org ceiling and connection cap.
fn validate_db_policy(meta: &DatabaseMeta, org_policy: Option<OrgPolicy>) -> Result<()> {
  let (org_ceiling, org_max_conn) = org_policy.map_or((TimeoutCeiling::default(), 0), |policy| {
    (policy.timeout_ceiling, policy.max_conn)
  });
  check_ceiling(meta.timeout_ceiling, org_ceiling)?;
  check_conn_limit(meta.max_conn, org_max_conn)
}

/// Decodes one big-endian `u64` stored in `db_name_key`.
fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}
