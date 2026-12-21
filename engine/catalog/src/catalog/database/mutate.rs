//! Database delete, rename and update transactions.

use core::future::Future;

use anydb_base::{PhysExtent, Tso};

use super::{super::*, DELETE_CHUNK, DbUpdateReq, RenameDatabaseReq, validate_db_policy};

/// Retry budget for concurrent physical table id allocations on one database row.
const PHYS_ALLOC_CONFLICT_RETRY_MAX: u32 = 128;

/// Outcome of one atomic database physical table id allocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabasePhysTableAlloc {
  /// Newly allocated physical table identifier.
  pub phys_table_id: i64,
  /// New physical extent attached to `meta` during this allocation, if any.
  pub appended_extent: Option<PhysExtent>,
  /// Committed `DatabaseMeta` snapshot containing the advanced cursor and extents.
  pub meta: DatabaseMeta,
}

impl<B: KvClient> Catalog<B> {
  /// Atomically allocates the next physical table id from one database row.
  ///
  /// The descriptor read, cursor advance, optional extent append and conditional
  /// write share one `start_ts`, preventing duplicate physical table identifiers
  /// or lost extents under concurrent `CREATE TABLE` and `TRUNCATE`. Any extent
  /// reserved before a CAS conflict is retained and appended on retry so no
  /// reserved extent can ever leak.
  pub async fn alloc_database_phys_table_id<F, Fut, E>(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    mut next_extent: F,
  ) -> CoreResult<DatabasePhysTableAlloc, E>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = CoreResult<PhysExtent, E>>,
    E: From<Error>,
  {
    reject_reserved_db(db_id).map_err(E::from)?;
    let db_row_key = db_key(org_id.get(), db_id.get());
    let mut reserved_extent: Option<PhysExtent> = None;
    let mut attempt = 0_u32;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(E::from(Error::Kv(KvError::Timeout(kind))));
      }
      let start_ts = self
        .backend
        .tso()
        .await
        .map_err(|err| E::from(Error::from(err)))?;
      let Some(raw) = self
        .get_at(&db_row_key, start_ts, budget)
        .await
        .map_err(E::from)?
      else {
        return Err(E::from(Error::DatabaseNotFound { org_id, db_id }));
      };
      let mut meta = DatabaseMeta::decode(&raw).map_err(E::from)?;
      if let Some(ext) = reserved_extent
        && !meta.append_phys_extent(ext)
      {
        return Err(E::from(Error::CorruptValue));
      }
      let phys_table_id = match meta.take_phys_table_id() {
        Some(id) => id,
        None => {
          let ext = next_extent().await?;
          reserved_extent = Some(ext);
          if !meta.append_phys_extent(ext) {
            return Err(E::from(Error::CorruptValue));
          }
          meta
            .take_phys_table_id()
            .ok_or_else(|| E::from(Error::CorruptValue))?
        }
      };
      let encoded = meta.encode().map_err(E::from)?;
      let mutation_li =
        vec![MutationEntry::put(&db_row_key, &encoded).with_assertion(Assertion::Exist)];
      match self
        .mutate_at(start_ts, mutation_li, &db_row_key, budget)
        .await
      {
        Ok(_) => {
          return Ok(DatabasePhysTableAlloc {
            phys_table_id,
            appended_extent: reserved_extent,
            meta,
          });
        }
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt < PHYS_ALLOC_CONFLICT_RETRY_MAX => {
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
        }
        Err(err) => return Err(E::from(err)),
      }
    }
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
}

/// Decodes an optional reverse normalized-name payload, falling back to `fallback`.
fn decode_norm_name(raw: Option<&[u8]>, fallback: &str) -> Result<String> {
  match raw {
    Some(bytes) => String::from_utf8(bytes.to_vec()).map_err(|_| Error::CorruptValue),
    None => Ok(fallback.to_owned()),
  }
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
