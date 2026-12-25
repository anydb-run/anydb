//! Database delete, rename and update transactions.

use core::future::Future;

use anydb_base::{PhysExtent, Tso};
use hipstr::LocalHipStr;

use super::{super::*, DbUpdateReq, RenameDatabaseReq, validate_db_policy};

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

/// Name-index cleanup mode executed inside the same chunk transaction as row deletion.
#[derive(Clone, Copy)]
pub(crate) enum ChunkNamePolicy {
  /// Delete scanned keys only.
  None,
  /// Delete owned schema-scoped `SYS_META_NAME` entries for deleted objects.
  SchemaDirect {
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    kind: CatalogNameKind,
  },
  /// Delete owned database-scoped `CatalogNameKind::Extension` entries for deleted extensions.
  Extension {
    org_id: u64,
    db_id: u64,
    schema_id: u64,
  },
}

impl<B: KvStore> Catalog<B> {
  /// Atomically allocates the next physical table id from one database row.
  ///
  /// The descriptor read, cursor advance, optional extent append and conditional
  /// write share one transaction, preventing duplicate physical table identifiers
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
      let deadline = budget
        .effective_deadline_checked()
        .map_err(Error::from)
        .map_err(E::from)?;
      let txn = self.begin_txn(budget).await.map_err(E::from)?;
      let Some(raw) = txn
        .get(&db_row_key, deadline)
        .await
        .map_err(Error::from)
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
        vec![CatalogMutation::put(&db_row_key, &encoded).with_cond(WriteCond::IfPresent)];
      match self.commit_txn(txn, mutation_li, budget).await {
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
    let mut present = self.get_raw(&db_row_key, budget).await?.is_some();
    let prefix_li = db_child_prefix_li(org_id, db_id);
    let mut meta_raw = None;
    let mut norm_raw = None;
    if present {
      // The descriptor still exists, so it fences the whole sweep. Every round
      // locks and asserts that row, conflicting with a concurrent drop or recreation.
      for begin in &prefix_li {
        self
          .delete_prefix_chunked_fenced(begin.clone(), &db_row_key, true, budget)
          .await?;
      }
    }
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let drop_start_ts = hlc_to_tso_u64(txn.start_ts())?;
    if present {
      let pair_li = txn.batch_get(&[&db_row_key, &norm_key], deadline).await?;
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
        CatalogMutation::delete(&db_row_key).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&ver_key),
        CatalogMutation::delete(&name_key),
      ];
      if norm_raw.is_some() {
        list.push(CatalogMutation::delete(&norm_key));
      }
      list
    } else {
      vec![
        CatalogMutation::lock(&db_row_key).with_cond(WriteCond::IfAbsent),
        CatalogMutation::delete(&ver_key),
      ]
    };
    let drop_ts = match self.commit_txn(txn, mutation_li, budget).await {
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
  /// Each round scans at one transaction snapshot and commits the deletes with
  /// a precondition lock on `fence_key`: a recreation (absent fence) or a drop
  /// (present fence) committed in between fails the precondition and the
  /// sweep stops before touching the new generation.
  pub(crate) async fn delete_prefix_chunked_fenced(
    &self,
    begin: Vec<u8>,
    fence_key: &[u8],
    expect_present: bool,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    self
      .delete_range_chunked_fenced(
        (begin, end),
        fence_key,
        expect_present,
        ChunkNamePolicy::None,
        budget,
      )
      .await
  }

  /// Deletes every row in `[begin, end)` in bounded transactions while `fence_key`
  /// keeps the expected presence, optionally deleting owned `SYS_META_NAME` keys atomically.
  pub(crate) async fn delete_range_chunked_fenced(
    &self,
    range: (Vec<u8>, Vec<u8>),
    fence_key: &[u8],
    expect_present: bool,
    name_policy: ChunkNamePolicy,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let (begin, end) = range;
    let mut attempt = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let present = txn.get(fence_key, deadline).await?.is_some();
      if present != expect_present {
        let _ = txn.rollback().await;
        break;
      }
      let pair_li = txn
        .scan(
          &KeyRange::forward(begin.clone(), end.clone(), DELETE_CHUNK),
          deadline,
        )
        .await?;
      if pair_li.is_empty() {
        let _ = txn.rollback().await;
        break;
      }
      let has_more = pair_li.len() >= DELETE_CHUNK;
      let cap = match name_policy {
        ChunkNamePolicy::None => pair_li.len().saturating_add(1),
        ChunkNamePolicy::SchemaDirect { .. } | ChunkNamePolicy::Extension { .. } => {
          pair_li.len().saturating_mul(2).saturating_add(1)
        }
      };
      let mut mutation_li = Vec::with_capacity(cap);
      let mut candidates: Vec<(u64, Vec<u8>)> = Vec::new();
      for pair in pair_li {
        match name_policy {
          ChunkNamePolicy::None => {}
          ChunkNamePolicy::SchemaDirect {
            org_id,
            db_id,
            schema_id,
            kind,
          } => {
            let meta = MetaObject::decode(&pair.val)?;
            let nk = meta_name_key(org_id, db_id, schema_id, kind, meta.name.as_str());
            candidates.push((meta.object_id, nk));
          }
          ChunkNamePolicy::Extension {
            org_id,
            db_id,
            schema_id: _,
          } => {
            let meta = MetaObject::decode(&pair.val)?;
            let nk = meta_name_key(
              org_id,
              db_id,
              0,
              CatalogNameKind::Extension,
              meta.name.as_str(),
            );
            candidates.push((meta.object_id, nk));
          }
        }
        mutation_li.push(CatalogMutation::delete(&pair.key));
      }
      if !candidates.is_empty() {
        let nk_ref_li: Vec<&[u8]> = candidates.iter().map(|(_, k)| k.as_slice()).collect();
        let val_li = txn.batch_get(&nk_ref_li, deadline).await?;
        for ((oid, nk), val_opt) in candidates.into_iter().zip(val_li) {
          let owned = match (val_opt, name_policy) {
            (Some(val_raw), ChunkNamePolicy::SchemaDirect { .. }) => {
              meta::decode_u64_be_val(&val_raw).ok() == Some(oid)
            }
            (Some(val_raw), ChunkNamePolicy::Extension { schema_id, .. }) => {
              meta::decode_db_named_val(&val_raw) == Some((schema_id, oid))
            }
            _ => false,
          };
          if owned {
            mutation_li.push(CatalogMutation::delete(&nk));
          }
        }
      }
      mutation_li.push(
        CatalogMutation::lock(fence_key).with_cond(if expect_present {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        }),
      );
      match self.commit_txn(txn, mutation_li, budget).await {
        Ok(_) => attempt = 0,
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {
          if attempt >= UPDATE_CONFLICT_RETRY_MAX {
            return Err(Error::Kv(err));
          }
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
          if self.get_raw(fence_key, budget).await?.is_some() != expect_present {
            break;
          }
          continue;
        }
        Err(err) => return Err(err),
      }
      if !has_more {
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
    let deadline = budget.effective_deadline_checked()?;
    let db_row_key = db_key(org_id.get(), db_id.get());
    let norm_key = db_norm_key(org_id.get(), db_id.get());
    let txn = self.begin_txn(budget).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts())?;
    let pair_li = txn.batch_get(&[&db_row_key, &norm_key], deadline).await?;
    let Some(raw) = pair_li.first().and_then(Option::as_ref) else {
      return Err(Error::DatabaseNotFound { org_id, db_id });
    };
    let old_meta = DatabaseMeta::decode(raw)?;
    validate_db_policy(&old_meta, org_policy)?;
    let norm_raw = pair_li.get(1).and_then(Option::as_ref).map(Vec::as_slice);
    let old_normalized_name = decode_norm_name(norm_raw, old_meta.name.as_str())?;
    if old_normalized_name == new_normalized_name && old_meta.name.as_str() == new_name {
      let _ = txn.rollback().await;
      return Ok((old_meta, Tso::new(start_ts)));
    }
    let mut next_meta = old_meta;
    next_meta.name = LocalHipStr::from(new_name);
    let ts = self
      .commit_database_update_txn(
        txn,
        DbUpdateReq {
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
    let deadline = budget.effective_deadline_checked()?;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
    let txn = self.begin_txn(budget).await?;
    let pair_li = txn.batch_get(&[&db_row_key, &norm_key], deadline).await?;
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
        vec![CatalogMutation::put(&db_row_key, &meta.encode()?).with_cond(WriteCond::IfPresent)];
      self.commit_txn(txn, mutation_li, budget).await.map(|_| ())
    } else {
      self
        .commit_database_update_txn(
          txn,
          DbUpdateReq {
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
  async fn commit_database_update_txn(
    &self,
    txn: B::Txn,
    req: DbUpdateReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let DbUpdateReq {
      org_id,
      meta,
      old_normalized_name,
      new_normalized_name,
      has_norm_row,
    } = req;
    let deadline = budget.effective_deadline_checked()?;
    let db_row_key = db_key(org_id.get(), meta.db_id.get());
    let norm_key = db_norm_key(org_id.get(), meta.db_id.get());
    let mut mutation_li =
      vec![CatalogMutation::put(&db_row_key, &meta.encode()?).with_cond(WriteCond::IfPresent)];
    if old_normalized_name != new_normalized_name {
      let old_name_key = db_name_key(org_id.get(), old_normalized_name);
      let new_name_key = db_name_key(org_id.get(), new_normalized_name);
      let pair_li = txn
        .batch_get(&[&old_name_key, &new_name_key], deadline)
        .await?;
      if pair_li.get(1).and_then(Option::as_ref).is_some() {
        return Err(Error::DatabaseExists {
          org_id,
          name: meta.name.to_string(),
        });
      }
      if pair_li.first().and_then(Option::as_ref).is_some() {
        mutation_li.push(CatalogMutation::delete(&old_name_key).with_cond(WriteCond::IfPresent));
      }
      mutation_li.push(
        CatalogMutation::put(&new_name_key, &meta.db_id.get().to_be_bytes())
          .with_cond(WriteCond::IfAbsent),
      );
    }
    if new_normalized_name != meta.name.as_str() {
      mutation_li.push(CatalogMutation::put(
        &norm_key,
        new_normalized_name.as_bytes(),
      ));
    } else if has_norm_row {
      mutation_li.push(CatalogMutation::delete(&norm_key));
    }
    match self.commit_txn(txn, mutation_li, budget).await {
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
