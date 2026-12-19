use super::*;

impl<B: KvClient> Catalog<B> {
  /// Upserts one object-level metadata row and maintains an explicit schema-scoped
  /// name index entry (used for `Routine`, `CFunc`, `Policy`, `Trigger`).
  pub async fn put_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    index_name: &str,
    meta: &MetaObject,
    table_id: Option<u64>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let kind = meta_kind_for_name(name_kind);
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.org_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let parent_schema_key = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let key = meta_object_key(
      kind.table_id(),
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let mut old_name_to_delete = None;
    let mut write_name = true;
    if let Some(old_raw) = self.get_at(&key, start_ts, budget).await? {
      let old_meta = MetaObject::decode(&old_raw)?;
      let old_index_name = match table_id {
        Some(tid) => table_scoped_name(tid, old_meta.name.as_str()),
        None => old_meta.name.to_string(),
      };
      if !old_index_name.eq_ignore_ascii_case(index_name) {
        old_name_to_delete = Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          name_kind,
          &old_index_name,
        ));
      } else {
        write_name = false;
      }
    }
    let mut mutation_li = vec![
      MutationEntry::lock(&parent_schema_key),
      MutationEntry::put(&key, &meta.encode()?),
    ];
    if write_name {
      let name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        name_kind,
        index_name,
      );
      let value = meta.object_id.to_be_bytes();
      push_name_index_mutation_li(
        &mut mutation_li,
        old_name_to_delete,
        Some((&name_key, &value)),
      );
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Deletes one explicitly name-indexed schema-scoped object row.
  pub async fn delete_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    id: MetaObjectKey,
    table_id: Option<u64>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let key = meta_object_key(
      id.kind.table_id(),
      id.org_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    let mut mutation_li = vec![MutationEntry::delete(&key)];
    if let Some(old_raw) = self.get_at(&key, start_ts, budget).await? {
      let old_meta = MetaObject::decode(&old_raw)?;
      let index_name = match table_id {
        Some(tid) => table_scoped_name(tid, old_meta.name.as_str()),
        None => old_meta.name.to_string(),
      };
      mutation_li.push(MutationEntry::delete(&meta_name_key(
        id.org_id.get(),
        id.db_id.get(),
        id.schema_id.get(),
        name_kind,
        &index_name,
      )));
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Upserts one database-scoped named object (such as an installed PG extension).
  pub async fn put_db_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let kind = meta_kind_for_name(name_kind);
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.org_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let parent_schema_key = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let key = meta_object_key(
      kind.table_id(),
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let mut old_name_to_delete = None;
    let mut write_name = true;
    if let Some(old_raw) = self.get_at(&key, start_ts, budget).await? {
      let old_meta = MetaObject::decode(&old_raw)?;
      if !old_meta.name.eq_ignore_ascii_case(meta.name.as_str()) {
        old_name_to_delete = Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          0,
          name_kind,
          old_meta.name.as_str(),
        ));
      } else {
        write_name = false;
      }
    }
    let mut mutation_li = vec![
      MutationEntry::lock(&parent_schema_key),
      MutationEntry::put(&key, &meta.encode()?),
    ];
    if write_name {
      let name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        0,
        name_kind,
        meta.name.as_str(),
      );
      let mut val = [0_u8; 16];
      val[..8].copy_from_slice(&meta.schema_id.get().to_be_bytes());
      val[8..].copy_from_slice(&meta.object_id.to_be_bytes());
      push_name_index_mutation_li(
        &mut mutation_li,
        old_name_to_delete,
        Some((&name_key, &val)),
      );
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Moves one database-scoped named object across schemas while updating its `SYS_META_NAME` target.
  pub async fn move_db_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    old_schema_id: SchemaId,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let kind = meta_kind_for_name(name_kind);
    if old_schema_id == meta.schema_id {
      return self.put_db_named_meta_object(name_kind, meta, budget).await;
    }
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.org_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let dst_schema_key = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let old_key = meta_object_key(
      kind.table_id(),
      meta.org_id.get(),
      meta.db_id.get(),
      old_schema_id.get(),
      meta.object_id,
    );
    let new_key = meta_object_key(
      kind.table_id(),
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let mut mutation_li = vec![
      MutationEntry::lock(&dst_schema_key),
      MutationEntry::delete(&old_key).with_assertion(Assertion::Exist),
      MutationEntry::put(&new_key, &meta.encode()?).with_assertion(Assertion::NotExist),
    ];
    let mut val = [0_u8; 16];
    val[..8].copy_from_slice(&meta.schema_id.get().to_be_bytes());
    val[8..].copy_from_slice(&meta.object_id.to_be_bytes());
    let name_key = meta_name_key(
      meta.org_id.get(),
      meta.db_id.get(),
      0,
      name_kind,
      meta.name.as_str(),
    );
    match self
      .get_at(&old_key, start_ts, budget)
      .await?
      .as_deref()
      .map(MetaObject::decode)
      .transpose()?
    {
      Some(old_meta) if old_meta.name.eq_ignore_ascii_case(meta.name.as_str()) => {
        // Database-scoped names keep the same key across schemas, so the
        // existing entry is rewritten with its new schema pointer.
        mutation_li.push(MutationEntry::put(&name_key, &val).with_assertion(Assertion::Exist));
      }
      Some(old_meta) => {
        let old_name_key = meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          0,
          name_kind,
          old_meta.name.as_str(),
        );
        push_name_index_mutation_li(
          &mut mutation_li,
          Some(old_name_key),
          Some((&name_key, &val)),
        );
      }
      None => {
        push_name_index_mutation_li(&mut mutation_li, None, Some((&name_key, &val)));
      }
    }
    self
      .mutate_at(start_ts, mutation_li, &new_key, budget)
      .await
      .map(|_| ())
  }

  /// Deletes one database-scoped named object and its `SYS_META_NAME` entry if it still points to it.
  pub async fn delete_db_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    id: MetaObjectKey,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let key = meta_object_key(
      id.kind.table_id(),
      id.org_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    let mut mutation_li = vec![MutationEntry::delete(&key)];
    if let Some(old_raw) = self.get_at(&key, start_ts, budget).await? {
      let old_meta = MetaObject::decode(&old_raw)?;
      let nk = meta_name_key(
        id.org_id.get(),
        id.db_id.get(),
        0,
        name_kind,
        old_meta.name.as_str(),
      );
      if let Some(val_raw) = self.get_at(&nk, start_ts, budget).await?
        && let Some((sid, oid)) = decode_db_named_val(&val_raw)
        && sid == id.schema_id.get()
        && oid == id.object_id
      {
        mutation_li.push(MutationEntry::delete(&nk));
      }
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Checks via O(1) point lookups whether an object of `kind` named `name` exists in `scope`.
  pub async fn meta_object_exists_by_name(
    &self,
    kind: MetaKind,
    scope: (OrgId, DatabaseId, SchemaId),
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(name_kind) = direct_name_kind(kind) else {
      return Ok(false);
    };
    Ok(
      self
        .get_named_meta_object(name_kind, scope, name, budget)
        .await?
        .is_some(),
    )
  }

  /// Loads one object descriptor of `kind` by case-folded name in `scope` via O(1) point reads.
  pub async fn get_meta_object_by_name(
    &self,
    kind: MetaKind,
    scope: (OrgId, DatabaseId, SchemaId),
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let Some(name_kind) = direct_name_kind(kind) else {
      return Ok(None);
    };
    self
      .get_named_meta_object(name_kind, scope, name, budget)
      .await
  }

  /// Loads one explicitly name-indexed schema-scoped object by name via O(1) point reads.
  pub async fn get_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    scope: (OrgId, DatabaseId, SchemaId),
    index_name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let kind = meta_kind_for_name(name_kind);
    let (org_id, db_id, schema_id) = scope;
    let ts = self.backend.tso().await?;
    let name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      name_kind,
      index_name,
    );
    let Some(id_raw) = self.get_at(&name_key, ts, budget).await? else {
      return Ok(None);
    };
    let object_id = decode_u64_be_val(&id_raw)?;
    let obj_row_key = meta_object_key(
      kind.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      object_id,
    );
    let Some(raw) = self.get_at(&obj_row_key, ts, budget).await? else {
      return Ok(None);
    };
    Ok(Some(MetaObject::decode(&raw)?))
  }

  /// Loads one database-scoped named object (such as an installed extension) via O(1) point reads.
  pub async fn get_db_named_meta_object(
    &self,
    name_kind: CatalogNameKind,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let kind = meta_kind_for_name(name_kind);
    let ts = self.backend.tso().await?;
    let name_key = meta_name_key(org_id.get(), db_id.get(), 0, name_kind, name);
    let Some(val_raw) = self.get_at(&name_key, ts, budget).await? else {
      return Ok(None);
    };
    let (schema_id, object_id) = decode_db_named_val(&val_raw).ok_or(Error::CorruptValue)?;
    let obj_row_key = meta_object_key(
      kind.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id,
      object_id,
    );
    let Some(raw) = self.get_at(&obj_row_key, ts, budget).await? else {
      return Ok(None);
    };
    Ok(Some(MetaObject::decode(&raw)?))
  }
}
