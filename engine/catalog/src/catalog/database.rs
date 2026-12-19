//! Org, database and schema-version API.

use anydb_base::Tso;
use ihash::HashMap;

use super::*;
use crate::key::{
  SYS_SCHEMA_VER, db_generation_key, parse_schema_diff_key, parse_schema_ver_key,
  table_prefix_with,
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

impl<B: KvClient> Catalog<B> {
  /// Lists every database descriptor belonging to `org_id`.
  pub async fn list_database_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<DatabaseMeta>> {
    let begin = db_org_prefix(org_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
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
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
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
    let ts = self.backend.tso().await?;
    let begin = table_prefix_with(SYS_SCHEMA_VER, 0);
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let mut cursor = begin;
    let mut removed = 0_usize;
    let mut attempt = 0_u32;
    loop {
      let ts = self.backend.tso().await?;
      let (pair_li, next) = self
        .scan_page_at(cursor.clone(), end.clone(), ts, DELETE_CHUNK as u32, budget)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let mut delete_key_li = Vec::new();
      for (key, _) in pair_li {
        let (key_org, key_db, version) =
          parse_schema_diff_key(&key).ok_or(Error::CorruptKey)?;
        if key_org == org_id && key_db == db_id && version < watermark {
          delete_key_li.push(key);
        }
      }
      if !delete_key_li.is_empty() {
        let primary = delete_key_li.first().ok_or(Error::CorruptKey)?;
        let mutation_li: Vec<MutationEntry> = delete_key_li
          .iter()
          .map(|key| MutationEntry::delete(key))
          .collect();
        match self.mutate_at(ts, mutation_li, primary, budget).await {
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
      MutationEntry::put(&generation, &meta.owner_role_id.get().to_be_bytes())
        .with_assertion(Assertion::NotExist),
      MutationEntry::put(&schema_key, &schema.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(&schema_name_key, &schema.schema_id.get().to_be_bytes())
        .with_assertion(Assertion::NotExist),
      MutationEntry::put(&policy_key, &policy.encode()?).with_assertion(Assertion::NotExist),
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
    let ts = self.backend.tso().await?;
    let org = org_id.get();
    let db = meta.db_id.get();
    let row_li = self
      .get_li_at(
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
        ts,
        budget,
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
        // A concurrent installer either wins this assertion or can never
        // publish this generation, even if the foreign name is later freed.
        let key = db_generation_key(org, db);
        let fence =
          MutationEntry::put(&key, &0_u64.to_be_bytes()).with_assertion(Assertion::NotExist);
        self.mutate_at(ts, vec![fence], &key, budget).await?;
      }
      return Err(Error::DatabaseExists {
        org_id,
        name: meta.name.to_string(),
      });
    }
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
    mut mutation_li: Vec<MutationEntry>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    reject_reserved_db(meta.db_id)?;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let name_key = db_name_key(org_id.get(), normalized_name);
    mutation_li.extend([
      MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(&name_key, &meta.db_id.get().to_be_bytes())
        .with_assertion(Assertion::NotExist),
    ]);
    if normalized_name != meta.name.as_str() {
      let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
      mutation_li.push(
        MutationEntry::put(&norm_key, normalized_name.as_bytes())
          .with_assertion(Assertion::NotExist),
      );
    }
    match self.mutate(mutation_li, &name_key, budget).await {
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
    let ts = self.backend.tso().await?;
    let raw = self
      .get_at(&db_key(org_id.get(), db_id.get()), ts, budget)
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
    let ts = self.backend.tso().await?;
    let name_key = db_name_key(org_id.get(), normalized_name);
    let Some(id_raw) = self.get_at(&name_key, ts, budget).await? else {
      return Ok((None, Tso::new(ts)));
    };
    let db_id = DatabaseId::new(decode_u64_be(&id_raw)?);
    reject_reserved_db(db_id)?;
    let raw = self
      .get_at(&db_key(org_id.get(), db_id.get()), ts, budget)
      .await?;
    let meta = raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()?;
    Ok((meta, Tso::new(ts)))
  }

  /// Deletes one database descriptor plus every schema, object, reverse-OID,
  /// object-level catalog, replication slot and snapshot row that belongs to it.
  ///
  /// Every dependent prefix is swept in bounded transactions, so a database
  /// with millions of objects never builds one oversized mutation list or one
  /// giant snapshot read.
  pub async fn delete_database(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .delete_database_ts(org_id, db_id, budget)
      .await
      .map(|_| ())
  }

  /// Deletes one database descriptor and its owned namespace rows, returning
  /// the commit timestamp of the descriptor deletion.
  ///
  /// The deterministic `DatabaseId` becomes reusable the instant the database
  /// row disappears, so the row is the generation fence: it is kept alive
  /// while the old child prefixes are swept (a concurrent `register_database_ts`
  /// then fails its `NotExist` assertion), and every remaining sweep round is
  /// committed with an explicit row-absence assertion. A same-name database
  /// recreated in the meantime therefore keeps its own `"public"` schema and
  /// objects instead of being erased by the tail of the previous deletion.
  pub async fn delete_database_ts(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    reject_reserved_db(db_id)?;
    let db_row_key = db_key(org_id.get(), db_id.get());
    let norm_key = db_norm_key(org_id.get(), db_id.get());
    let ver_key = schema_ver_key(org_id.get(), db_id.get());
    let start_ts = self.backend.tso().await?;
    let mut present = self.get_at(&db_row_key, start_ts, budget).await?.is_some();
    let prefix_li = db_child_prefix_li(org_id, db_id);
    let mut drop_start_ts = start_ts;
    let mut norm_raw = None;
    let mut meta_raw = None;
    if present {
      // The descriptor still exists, so it fences the whole sweep. Every round
      // writes that row, which conflicts with a concurrent drop or recreation.
      for begin in &prefix_li {
        self
          .delete_prefix_chunked_fenced(begin.clone(), &db_row_key, true, budget)
          .await?;
      }
      // Each pre-clean round committed a lock record on `db_row_key` at a
      // timestamp newer than `start_ts`. Committing the descriptor delete at
      // the initial `start_ts` would therefore conflict with this call's own
      // write on real TiKV, so the descriptor transaction takes a fresh
      // snapshot and re-checks the row it is about to remove.
      drop_start_ts = self.backend.tso().await?;
      let pair_li = self
        .get_li_at(&[&db_row_key, &norm_key], drop_start_ts, budget)
        .await?;
      meta_raw = pair_li.first().and_then(Option::as_ref).cloned();
      norm_raw = pair_li.get(1).and_then(Option::as_ref).cloned();
      present = meta_raw.is_some();
    }
    // The descriptor, its unique name key and its version fence are removed
    // atomically. A database that vanished while the children were swept was
    // dropped concurrently, so only its absence is re-asserted and a row
    // committed by a concurrent recreation survives.
    let mutation_li = if let Some(raw) = meta_raw {
      let meta = DatabaseMeta::decode(&raw)?;
      let normalized_name = decode_norm_name(norm_raw.as_deref(), meta.name.as_str())?;
      let name_key = db_name_key(org_id.get(), &normalized_name);
      let mut list = vec![
        MutationEntry::delete(&db_row_key).with_assertion(Assertion::Exist),
        MutationEntry::delete(&ver_key),
        MutationEntry::delete(&name_key),
      ];
      if norm_raw.is_some() {
        list.push(MutationEntry::delete(&norm_key));
      }
      list
    } else {
      vec![
        MutationEntry::lock(&db_row_key).with_assertion(Assertion::NotExist),
        MutationEntry::delete(&ver_key),
      ]
    };
    let drop_ts = match self
      .mutate_at(drop_start_ts, mutation_li, &db_row_key, budget)
      .await
    {
      Ok(ts) => Tso::new(ts),
      // A row that was already gone can only have reappeared through a
      // concurrent recreation: the current row belongs to a newer generation,
      // so the absence fence below stops before touching it.
      Err(Error::Kv(err)) if is_cas_conflict(&err) && !present => Tso::new(drop_start_ts),
      // The row was observed present but changed before the commit. Reporting
      // the conflict keeps this call from silently claiming a drop it never
      // committed, and from deleting a newer generation.
      Err(err) => return Err(err),
    };
    for begin in prefix_li {
      self
        .delete_prefix_chunked_fenced(begin, &db_row_key, false, budget)
        .await?;
    }
    self.cache.remove_db(org_id.get(), db_id.get());
    Ok(drop_ts)
  }

  /// Deletes every row below `begin` in bounded transactions while
  /// `fence_key` keeps the expected presence.
  ///
  /// Each round scans at one snapshot and commits the deletes at that same
  /// timestamp with a write on `fence_key`: a recreation (absent fence) or a
  /// drop (present fence) committed in between makes the transaction conflict
  /// and the sweep stops before touching the new generation.
  async fn delete_prefix_chunked_fenced(
    &self,
    begin: Vec<u8>,
    fence_key: &[u8],
    expect_present: bool,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let mut attempt = 0_u32;
    loop {
      let ts = self.backend.tso().await?;
      let present = self.get_at(fence_key, ts, budget).await?.is_some();
      if present != expect_present {
        break;
      }
      let (pair_li, next) = self
        .scan_page_at(begin.clone(), end.clone(), ts, DELETE_CHUNK as u32, budget)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let mut mutation_li: Vec<MutationEntry> = pair_li
        .into_iter()
        .map(|(key, _)| MutationEntry::delete(&key))
        .collect();
      let fence = MutationEntry::lock(fence_key);
      mutation_li.push(if expect_present {
        fence
      } else {
        fence.with_assertion(Assertion::NotExist)
      });
      match self.mutate_at(ts, mutation_li, fence_key, budget).await {
        Ok(_) => attempt = 0,
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {
          if attempt >= UPDATE_CONFLICT_RETRY_MAX {
            return Err(Error::Kv(err));
          }
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
          let now_ts = self.backend.tso().await?;
          if self.get_at(fence_key, now_ts, budget).await?.is_some() != expect_present {
            break;
          }
          continue;
        }
        Err(err) => return Err(err),
      }
      if next.is_none() {
        break;
      }
    }
    Ok(())
  }

  /// Atomically renames one database, deleting the old unique name key,
  /// claiming the new unique name key and updating `DatabaseMeta.name`.
  pub async fn rename_database(
    &self,
    req: RenameDatabaseReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    self
      .rename_database_ts(req, budget)
      .await
      .map(|(meta, _)| meta)
  }

  /// Atomically renames one database and returns the updated descriptor and
  /// commit timestamp.
  pub async fn rename_database_ts(
    &self,
    req: RenameDatabaseReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<(DatabaseMeta, Tso)> {
    let RenameDatabaseReq {
      org_id,
      db_id,
      new_name,
      new_normalized_name,
      org_policy,
    } = req;
    reject_reserved_db(db_id)?;
    let db_row_key = db_key(org_id.get(), db_id.get());
    let norm_key = db_norm_key(org_id.get(), db_id.get());
    let start_ts = self.backend.tso().await?;
    let pair_li = self
      .get_li_at(&[&db_row_key, &norm_key], start_ts, budget)
      .await?;
    let Some(raw) = pair_li.first().and_then(Option::as_ref) else {
      return Err(Error::DatabaseNotFound { org_id, db_id });
    };
    let old_meta = DatabaseMeta::decode(raw)?;
    validate_db_policy(&old_meta, org_policy)?;
    let norm_raw = pair_li.get(1).and_then(Option::as_ref).map(Vec::as_slice);
    let old_normalized_name = decode_norm_name(norm_raw, old_meta.name.as_str())?;
    if old_normalized_name == new_normalized_name && old_meta.name.as_str() == new_name {
      return Ok((old_meta, Tso::new(start_ts)));
    }
    let mut next_meta = old_meta;
    next_meta.name = LocalHipStr::from(new_name);
    let ts = self
      .commit_database_update_at(
        DbUpdateReq {
          start_ts,
          org_id,
          meta: &next_meta,
          old_normalized_name: &old_normalized_name,
          new_normalized_name,
          has_norm_row: norm_raw.is_some(),
        },
        budget,
      )
      .await?;
    Ok((next_meta, Tso::new(ts)))
  }

  /// Publishes one database descriptor after checking it against its org
  /// policy.
  pub async fn update_database(
    &self,
    org_id: OrgId,
    meta: &DatabaseMeta,
    org_policy: Option<OrgPolicy>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    validate_db_policy(meta, org_policy)?;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
    let start_ts = self.backend.tso().await?;
    let pair_li = self
      .get_li_at(&[&db_row_key, &norm_key], start_ts, budget)
      .await?;
    let Some(raw) = pair_li.first().and_then(Option::as_ref) else {
      return Err(Error::DatabaseNotFound {
        org_id,
        db_id: meta.db_id,
      });
    };
    let old_meta = DatabaseMeta::decode(raw)?;
    let norm_raw = pair_li.get(1).and_then(Option::as_ref).map(Vec::as_slice);
    let old_normalized_name = decode_norm_name(norm_raw, old_meta.name.as_str())?;
    if old_meta.name == meta.name {
      let mutation_li =
        vec![MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::Exist)];
      self
        .mutate_at(start_ts, mutation_li, &db_row_key, budget)
        .await
        .map(|_| ())
    } else {
      self
        .commit_database_update_at(
          DbUpdateReq {
            start_ts,
            org_id,
            meta,
            old_normalized_name: &old_normalized_name,
            new_normalized_name: meta.name.as_str(),
            has_norm_row: norm_raw.is_some(),
          },
          budget,
        )
        .await
        .map(|_| ())
    }
  }

  /// Commits a descriptor rewrite together with atomic unique name-key
  /// maintenance when the normalized name changes.
  async fn commit_database_update_at(
    &self,
    req: DbUpdateReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let DbUpdateReq {
      start_ts,
      org_id,
      meta,
      old_normalized_name,
      new_normalized_name,
      has_norm_row,
    } = req;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
    let mut mutation_li =
      vec![MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::Exist)];
    if old_normalized_name != new_normalized_name {
      let old_name_key = db_name_key(org_id.get(), old_normalized_name);
      let new_name_key = db_name_key(org_id.get(), new_normalized_name);
      let pair_li = self
        .get_li_at(&[&old_name_key, &new_name_key], start_ts, budget)
        .await?;
      if pair_li.get(1).and_then(Option::as_ref).is_some() {
        return Err(Error::DatabaseExists {
          org_id,
          name: meta.name.to_string(),
        });
      }
      if pair_li.first().and_then(Option::as_ref).is_some() {
        mutation_li.push(MutationEntry::delete(&old_name_key).with_assertion(Assertion::Exist));
      }
      mutation_li.push(
        MutationEntry::put(&new_name_key, &meta.db_id.get().to_be_bytes())
          .with_assertion(Assertion::NotExist),
      );
    }
    if new_normalized_name != meta.name.as_str() {
      mutation_li.push(MutationEntry::put(
        &norm_key,
        new_normalized_name.as_bytes(),
      ));
    } else if has_norm_row {
      mutation_li.push(MutationEntry::delete(&norm_key));
    }
    match self
      .mutate_at(start_ts, mutation_li, &db_row_key, budget)
      .await
    {
      Ok(ts) => Ok(ts),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => {
        if self.get_raw(&db_row_key, budget).await?.is_none() {
          return Err(Error::DatabaseNotFound {
            org_id,
            db_id: meta.db_id,
          });
        }
        if old_normalized_name != new_normalized_name {
          let new_name_key = db_name_key(org_id.get(), new_normalized_name);
          if self.probe_name_exists(&new_name_key, budget).await? {
            return Err(Error::DatabaseExists {
              org_id,
              name: meta.name.to_string(),
            });
          }
        }
        Err(Error::Kv(err))
      }
      Err(err) => Err(err),
    }
  }

  /// Probes whether `name_key` exists, yielding briefly if a concurrent writer
  /// is still finishing its commit.
  async fn probe_name_exists(&self, name_key: &[u8], budget: TimeoutBudget) -> Result<bool> {
    let mut attempt = 0_u32;
    loop {
      match self.get_raw(name_key, budget).await {
        Ok(val) => return Ok(val.is_some()),
        Err(Error::Kv(KvError::KeyLocked(_))) if attempt < UPDATE_CONFLICT_RETRY_MAX => {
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
  start_ts: u64,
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

/// Decodes an optional reverse normalized-name payload, falling back to `fallback`.
fn decode_norm_name(raw: Option<&[u8]>, fallback: &str) -> Result<String> {
  match raw {
    Some(bytes) => String::from_utf8(bytes.to_vec()).map_err(|_| Error::CorruptValue),
    None => Ok(fallback.to_owned()),
  }
}

/// Decodes one big-endian `u64` stored in `db_name_key`.
fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Every child key range owned by one database generation.
fn db_child_prefix_li(org_id: OrgId, db_id: DatabaseId) -> Vec<Vec<u8>> {
  let mut prefix_li = vec![
    schema_db_prefix(org_id.get(), db_id.get()),
    obj_db_prefix(org_id.get(), db_id.get()),
    oid_db_prefix(org_id.get(), db_id.get()),
    meta_name_db_prefix(org_id.get(), db_id.get()),
    repl_slot_prefix(org_id.get(), db_id.get()),
    repl_snapshot_prefix(org_id.get(), db_id.get()),
    schema_diff_db_prefix(org_id.get(), db_id.get()),
  ];
  prefix_li.extend(
    (SYS_META_VIEW..META_OBJECT_TABLE_END)
      .map(|table_id| meta_object_db_prefix(table_id, org_id.get(), db_id.get())),
  );
  prefix_li
}
