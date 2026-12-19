//! Object-level metadata and schema catalog API.

use super::*;

/// Generates the per-kind object catalog CRUD wrappers.
macro_rules! meta_crud {
  ($put:ident, $get:ident, $list:ident, $delete:ident, $kind:expr) => {
    /// Upserts one object descriptor of this kind.
    pub async fn $put(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
      self.put_meta_object($kind, meta, budget).await
    }

    /// Loads one object descriptor of this kind.
    pub async fn $get(
      &self,
      org_id: OrgId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      object_id: u64,
      budget: TimeoutBudget,
    ) -> Result<Option<MetaObject>> {
      let id = MetaObjectKey::new($kind, org_id, db_id, schema_id, object_id);
      self.get_meta_object(id, budget).await
    }

    /// Lists every object descriptor of this kind in one schema.
    pub async fn $list(
      &self,
      org_id: OrgId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      budget: TimeoutBudget,
    ) -> Result<Vec<MetaObject>> {
      self
        .list_meta_object_li($kind, org_id, db_id, schema_id, budget)
        .await
    }

    /// Deletes one object descriptor of this kind.
    pub async fn $delete(
      &self,
      org_id: OrgId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      object_id: u64,
      budget: TimeoutBudget,
    ) -> Result<()> {
      let id = MetaObjectKey::new($kind, org_id, db_id, schema_id, object_id);
      self.delete_meta_object(id, budget).await
    }
  };
}

impl<B: KvClient> Catalog<B> {
  /// Registers one object-level metadata row that must not exist yet.
  pub async fn register_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_meta_object(kind, meta, Some(Assertion::NotExist), budget)
      .await
  }

  /// Replaces one existing object-level metadata row.
  pub async fn update_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_meta_object(kind, meta, Some(Assertion::Exist), budget)
      .await
  }

  /// Upserts one object-level metadata row.
  pub async fn put_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.write_meta_object(kind, meta, None, budget).await
  }

  /// Writes one object-level metadata row with an optional existence fence.
  ///
  /// The parent schema row is read and locked in the same transaction, so an
  /// object write racing a `delete_schema` either conflicts or is removed
  /// instead of leaving an orphan row behind. The database row is only read on
  /// the missing-parent error path, so independent object creations never
  /// serialize on it.
  async fn write_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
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
    let name_kind = direct_name_kind(kind);
    if assertion != Some(Assertion::NotExist)
      && let Some(nk) = name_kind
      && let Some(old_raw) = self.get_at(&key, start_ts, budget).await?
    {
      let old_meta = MetaObject::decode(&old_raw)?;
      if !old_meta.name.eq_ignore_ascii_case(meta.name.as_str()) {
        old_name_to_delete = Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          nk,
          old_meta.name.as_str(),
        ));
      } else {
        // The name key already points at this row; keep its `NotExist`
        // contract instead of rewriting an existing entry.
        write_name = false;
      }
    }
    let put = MutationEntry::put(&key, &meta.encode()?);
    let entry = match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    };
    // Locking the parent schema makes a concurrent delete conflict with this
    // write instead of leaving a dangling object row; the database row is not
    // touched so independent object creations never serialize on it.
    let mut mutation_li = vec![MutationEntry::lock(&parent_schema_key), entry];
    if let Some(nk) = name_kind
      && write_name
    {
      let name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        nk,
        meta.name.as_str(),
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

  /// Moves one object-level metadata row from `old_schema_id` to
  /// `meta.schema_id` in a single atomic transaction.
  ///
  /// The destination schema row is locked in the same transaction, so a
  /// concurrent `delete_schema` conflicts instead of leaving an orphan or
  /// losing the move.
  pub async fn move_meta_object(
    &self,
    kind: MetaKind,
    old_schema_id: SchemaId,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if old_schema_id == meta.schema_id {
      return self.put_meta_object(kind, meta, budget).await;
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
    let name_kind = direct_name_kind(kind);
    let old_raw = self.get_at(&old_key, start_ts, budget).await?;
    let old_name_to_delete = match (name_kind, old_raw.as_deref()) {
      (Some(nk), Some(raw)) => {
        let old_meta = MetaObject::decode(raw)?;
        Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          old_schema_id.get(),
          nk,
          old_meta.name.as_str(),
        ))
      }
      _ => None,
    };
    let mut mutation_li = vec![
      MutationEntry::lock(&dst_schema_key),
      MutationEntry::delete(&old_key).with_assertion(Assertion::Exist),
      MutationEntry::put(&new_key, &meta.encode()?).with_assertion(Assertion::NotExist),
    ];
    if let Some(nk) = name_kind {
      let name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        nk,
        meta.name.as_str(),
      );
      let value = meta.object_id.to_be_bytes();
      push_name_index_mutation_li(
        &mut mutation_li,
        old_name_to_delete,
        Some((&name_key, &value)),
      );
    }
    self
      .mutate_at(start_ts, mutation_li, &new_key, budget)
      .await
      .map(|_| ())
  }

  /// Loads one object-level metadata row.
  pub async fn get_meta_object(
    &self,
    id: MetaObjectKey,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let key = meta_object_key(
      id.kind.table_id(),
      id.org_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    let Some(raw) = self.get_raw(&key, budget).await? else {
      return Ok(None);
    };
    let meta = MetaObject::decode(&raw)?;
    if meta.object_id != id.object_id || meta.schema_id != id.schema_id {
      return Err(Error::CorruptValue);
    }
    Ok(Some(meta))
  }

  /// Lists every object-level row of one schema in key order.
  pub async fn list_meta_object_li(
    &self,
    kind: MetaKind,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_meta_object_li_at(kind, (org_id, db_id, schema_id), Tso::new(ts), budget)
      .await
  }

  /// Lists every object-level row of one schema at an existing snapshot.
  pub async fn list_meta_object_li_at(
    &self,
    kind: MetaKind,
    scope: (OrgId, DatabaseId, SchemaId),
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let (org_id, db_id, schema_id) = scope;
    let begin =
      meta_object_schema_prefix(kind.table_id(), org_id.get(), db_id.get(), schema_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut object_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      object_li.push(MetaObject::decode(&raw)?);
    }
    Ok(object_li)
  }

  /// Lists every object-level row of `kind` across one database in key order.
  pub async fn list_meta_object_db_li(
    &self,
    kind: MetaKind,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_meta_object_db_li_at(kind, org_id, db_id, Tso::new(ts), budget)
      .await
  }

  /// Lists every object-level row of `kind` across one database at an existing
  /// snapshot.
  pub async fn list_meta_object_db_li_at(
    &self,
    kind: MetaKind,
    org_id: OrgId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let begin = meta_object_db_prefix(kind.table_id(), org_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut object_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, key_db, ..)) = parse_meta_object_key(kind.table_id(), &key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id.get() || key_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      let meta = MetaObject::decode(&raw)?;
      if meta.org_id != org_id || meta.db_id != db_id {
        return Err(Error::CorruptValue);
      }
      object_li.push(meta);
    }
    Ok(object_li)
  }

  /// Deletes one object-level metadata row.
  pub async fn delete_meta_object(&self, id: MetaObjectKey, budget: TimeoutBudget) -> Result<()> {
    let key = meta_object_key(
      id.kind.table_id(),
      id.org_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    let Some(nk) = direct_name_kind(id.kind) else {
      return self.delete_raw_li(&[key], budget).await;
    };
    let start_ts = self.backend.tso().await?;
    let mut mutation_li = vec![MutationEntry::delete(&key)];
    if let Some(old_raw) = self.get_at(&key, start_ts, budget).await? {
      let old_meta = MetaObject::decode(&old_raw)?;
      mutation_li.push(MutationEntry::delete(&meta_name_key(
        id.org_id.get(),
        id.db_id.get(),
        id.schema_id.get(),
        nk,
        old_meta.name.as_str(),
      )));
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }
}

mod named;
mod schema;

impl<B: KvClient> Catalog<B> {
  meta_crud!(
    put_view,
    get_view,
    list_view_li,
    delete_view,
    MetaKind::View
  );
  meta_crud!(
    put_seq,
    get_seq,
    list_seq_li,
    delete_seq,
    MetaKind::Sequence
  );
  meta_crud!(
    put_enum,
    get_enum,
    list_enum_li,
    delete_enum,
    MetaKind::Enum
  );
  meta_crud!(
    put_policy,
    get_policy,
    list_policy_li,
    delete_policy,
    MetaKind::Policy
  );
  meta_crud!(
    put_trigger,
    get_trigger,
    list_trigger_li,
    delete_trigger,
    MetaKind::Trigger
  );
  meta_crud!(
    put_publication,
    get_publication,
    list_publication_li,
    delete_publication,
    MetaKind::Publication
  );
  meta_crud!(
    put_subscription,
    get_subscription,
    list_subscription_li,
    delete_subscription,
    MetaKind::Subscription
  );
  meta_crud!(
    put_extension,
    get_extension,
    list_extension_li,
    delete_extension,
    MetaKind::Extension
  );
}

fn direct_name_kind(kind: MetaKind) -> Option<CatalogNameKind> {
  match kind {
    MetaKind::View => Some(CatalogNameKind::View),
    MetaKind::Sequence => Some(CatalogNameKind::Sequence),
    MetaKind::Enum => Some(CatalogNameKind::Enum),
    MetaKind::Publication => Some(CatalogNameKind::Publication),
    MetaKind::Subscription => Some(CatalogNameKind::Subscription),
    MetaKind::Policy | MetaKind::Trigger | MetaKind::Extension => None,
  }
}

fn meta_kind_for_name(name_kind: CatalogNameKind) -> MetaKind {
  match name_kind {
    CatalogNameKind::View => MetaKind::View,
    CatalogNameKind::Sequence => MetaKind::Sequence,
    CatalogNameKind::Enum => MetaKind::Enum,
    CatalogNameKind::Publication => MetaKind::Publication,
    CatalogNameKind::Subscription => MetaKind::Subscription,
    CatalogNameKind::Policy => MetaKind::Policy,
    CatalogNameKind::Trigger => MetaKind::Trigger,
    CatalogNameKind::Schema
    | CatalogNameKind::Table
    | CatalogNameKind::Extension
    | CatalogNameKind::Routine
    | CatalogNameKind::CFunc => MetaKind::Extension,
  }
}

fn decode_u64_be_val(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}

fn decode_db_named_val(raw: &[u8]) -> Option<(u64, u64)> {
  if raw.len() != 16 {
    return None;
  }
  let sid = u64::from_be_bytes(raw.get(..8)?.try_into().ok()?);
  let oid = u64::from_be_bytes(raw.get(8..16)?.try_into().ok()?);
  Some((sid, oid))
}

type NameKeyPair<'a> = (&'a [u8], &'a [u8]);

/// Appends guarded `SYS_META_NAME` mutations for one write, rename or move.
///
/// The destination name key must be absent, while a removed source key must
/// still exist so a concurrent rename or drop cannot be overwritten silently.
pub(super) fn push_name_index_mutation_li(
  mutation_li: &mut Vec<MutationEntry>,
  old_name_key: Option<Vec<u8>>,
  new_name: Option<NameKeyPair<'_>>,
) {
  if let Some((key, value)) = new_name {
    mutation_li.push(MutationEntry::put(key, value).with_assertion(Assertion::NotExist));
  }
  if let Some(key) = old_name_key {
    mutation_li.push(MutationEntry::delete(&key).with_assertion(Assertion::Exist));
  }
}
