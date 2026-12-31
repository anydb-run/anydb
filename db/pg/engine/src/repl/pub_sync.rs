//! Event-ordered publication state and catalog CDC helpers of one replication
//! backend.
//!
//! Every publication and table descriptor change is applied in stream order, so
//! a batch that alters the publication set mid-way never reclassifies the rows
//! before or after that event.

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, Tso};
use anydb_catalog::{
  MetaKind, MetaObject, MetaStream, TableMeta, parse_meta_object_key, parse_obj_key,
  parse_schema_key,
};
use anydb_cdc::{CdcChange, OwnedMutation};
use anydb_pg_repl::{Result, parse_event_key};
use anydb_spi_kv::KvStore;

use super::{EmbedReplBackend, backend_err};
use crate::{
  catalog_store::codec::decode_publication_entry,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  engine::OrgCatalog,
};

/// Resolves the publication OID of one CDC row key through the live directory.
fn event_pg_oid(dir: &OrgCatalog, org: OrgId, db: DatabaseId, key: &[u8]) -> Option<u32> {
  let event_key = parse_event_key(key)?;
  dir
    .table_by_phys_id(org, db, event_key.phys_table_id)
    .map(|table| table.meta.pg_oid)
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> EmbedReplBackend<B, S> {
  /// Ensures the event-ordered publication state starts from the live snapshot.
  pub(super) fn ensure_pub_state(&self) {
    let Some(dir) = &self.dir else {
      return;
    };
    let mut state = self.pub_state.borrow_mut();
    if !state.initialized {
      state.load_from_dir(&dir.borrow(), self.org(), self.database());
    }
  }

  /// Seeds publication state and physical descriptors from `checkpoint_ts`
  /// when opening or rewinding the ordered CDC feed.
  pub(super) async fn seed_pub_state_at(&self, checkpoint_ts: u64) -> Result<()> {
    if checkpoint_ts == 0 {
      self.ensure_pub_state();
      if let Some(dir) = &self.dir {
        let dir = dir.borrow();
        for (_, table) in dir.table_li(self.org(), self.database()) {
          self
            .phys_meta_cache
            .insert(table.meta.phys_table_id, table.meta.clone());
        }
      }
      return Ok(());
    }
    let ts = Tso::new(checkpoint_ts);
    let schema_li = self
      .catalog
      .list_schema_li_at(self.org(), self.database(), ts, TimeoutBudget::empty())
      .await
      .map_err(backend_err)?;
    let table_li = self
      .catalog
      .list_table_with_ext_li_at(self.org(), self.database(), ts, TimeoutBudget::empty())
      .await
      .map_err(backend_err)?;
    let pub_li = self
      .catalog
      .list_meta_object_db_li_at(
        MetaKind::Publication,
        self.org(),
        self.database(),
        ts,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(backend_err)?;
    self.schema_name_cache.clear();
    for obj in &schema_li {
      self
        .schema_name_cache
        .insert(obj.schema_id.get(), obj.name.to_string());
    }
    let mut state = self.pub_state.borrow_mut();
    state.pubs.clear();
    state.tables.clear();
    state.phys_to_pg.clear();
    state.meta_by_table.clear();
    for obj in pub_li {
      if let Ok(entry) = decode_publication_entry(&obj) {
        state.insert_pub(entry);
      }
    }
    for (meta, ..) in table_li {
      self
        .phys_meta_cache
        .insert(meta.phys_table_id, meta.clone());
      let schema = self
        .schema_name_cache
        .get(&meta.schema_id.get())
        .unwrap_or_else(|| String::from("public"));
      state.record_table(&meta, &schema);
    }
    state.initialized = true;
    state.invalidate_oid_cache();
    Ok(())
  }

  /// Applies catalog publication, schema, and table descriptor changes in stream order.
  pub(super) fn observe_catalog_event(&self, event: &CdcChange) {
    let value = event.value().unwrap_or(&[]);
    if let Some((org, db, schema_id)) = parse_schema_key(&event.key)
      && org == self.org_id
      && db == self.db_id
      && let Ok(obj) = MetaObject::decode(value)
    {
      self
        .schema_name_cache
        .insert(schema_id, obj.name.to_string());
    }
    if let Some((org, db, schema_id, _)) = parse_obj_key(&event.key)
      && org == self.org_id
      && db == self.db_id
      && let Ok(meta) = TableMeta::decode(value)
    {
      self
        .phys_meta_cache
        .insert(meta.phys_table_id, meta.clone());
      let schema = self
        .schema_name_cache
        .get(&schema_id)
        .or_else(|| {
          self.dir.as_ref().and_then(|dir| {
            dir
              .borrow()
              .schema_by_id(self.org(), self.database(), SchemaId::new(schema_id))
              .map(|schema| schema.name.to_string())
          })
        })
        .unwrap_or_else(|| String::from("public"));
      self.pub_state.borrow_mut().record_table(&meta, &schema);
    }
    let pub_table_id = MetaKind::Publication.table_id();
    let Some((org, db, _, object_id)) = parse_meta_object_key(pub_table_id, &event.key) else {
      return;
    };
    if org != self.org_id || db != self.db_id {
      return;
    }
    match &event.change {
      OwnedMutation::Delete => {
        if let Ok(pg_oid) = u32::try_from(object_id) {
          self.pub_state.borrow_mut().remove_pub(pg_oid);
        }
      }
      OwnedMutation::Put(_) => {
        if let Ok(obj) = MetaObject::decode(value)
          && let Ok(entry) = decode_publication_entry(&obj)
        {
          self.pub_state.borrow_mut().insert_pub(entry);
        }
      }
    }
  }

  /// Whether one event's table is published at the current event position.
  pub(super) fn event_is_published(&self, event: &CdcChange) -> bool {
    let name_li = self.pub_name_li.borrow();
    if name_li.is_empty() {
      return true;
    }
    let mut state = self.pub_state.borrow_mut();
    state.refresh_oid_cache(&name_li);
    let Some(oid_set) = state.cached_oid_set() else {
      return true;
    };
    if parse_event_key(&event.key).is_some() {
      let oid = state.pg_oid_for_event(&event.key).or_else(|| {
        self
          .dir
          .as_ref()
          .and_then(|dir| event_pg_oid(&dir.borrow(), self.org(), self.database(), &event.key))
      });
      return oid.is_some_and(|oid| oid_set.contains(&oid));
    }
    true
  }

  /// Whether one logical table OID belongs to the bound publication at the
  /// current event position.
  pub(super) fn pg_oid_is_published(&self, pg_oid: u32) -> bool {
    let name_li = self.pub_name_li.borrow();
    if name_li.is_empty() {
      return true;
    }
    let mut state = self.pub_state.borrow_mut();
    state.refresh_oid_cache(&name_li);
    state
      .cached_oid_set()
      .is_none_or(|oid_set| oid_set.contains(&pg_oid))
  }

  /// Resolves the table descriptor at one metadata CDC event.
  ///
  /// Object updates carry the descriptor published by that commit, so several
  /// descriptor changes of one table in the same batch still preserve their
  /// identity transitions. Schema-diff events only carry the logical table id
  /// and fall back to the live directory snapshot.
  pub(super) fn meta_table_event(&self, event: &CdcChange) -> Option<(u64, TableMeta)> {
    let value = event.value().unwrap_or(&[]);
    if let Some((org_id, db_id, _, table_id)) = parse_obj_key(&event.key)
      && org_id == self.org_id
      && db_id == self.db_id
      && let Ok(meta) = TableMeta::decode(value)
    {
      return Some((table_id, meta));
    }
    let (org_id, db_id, table_id) = if let Some(inv) =
      MetaStream::invalidation_of(&event.key, value)
      && let Some(key) = inv.table_key()
    {
      (key.org_id, key.db_id, key.table_id)
    } else if let Some((org_id, db_id, _, table_id)) = parse_obj_key(&event.key) {
      (org_id, db_id, table_id)
    } else {
      return None;
    };
    if org_id != self.org_id || db_id != self.db_id {
      return None;
    }
    if let Some(meta) = self
      .pub_state
      .borrow()
      .meta_by_table
      .get(&table_id)
      .cloned()
    {
      return Some((table_id, meta));
    }
    self.dir.as_ref().and_then(|dir| {
      dir
        .borrow()
        .table_by_id(
          OrgId::new(org_id),
          DatabaseId::new(db_id),
          TableId::new(table_id),
        )
        .map(|table| (table_id, table.meta.clone()))
    })
  }
}
