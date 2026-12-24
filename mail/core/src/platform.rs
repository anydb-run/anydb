//! Mail control plane backed by `anydb_spi_rel` static tables and object storage.

use core::cell::RefCell;
use std::{
  borrow::Cow,
  rc::Rc,
  result::Result as StdResult,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder, RowRange,
  ShardKey, TableMeta, TableSchema, decode_static_row_with,
};
use anydb_spi_type::{DatabaseId, OrgId, RowScratch, SchemaId, SchemaVer, TableId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  model::MAIL_SCHEMA_LI,
  model_infra::{MailAllocRow, MailAllocRowKey},
};
use mail_auth_core::DkimKeyring;

const DEFAULT_DB_ID: DatabaseId = DatabaseId::new(1);
const DEFAULT_SCHEMA_ID: SchemaId = SchemaId::new(1);
const SCAN_BATCH_SIZE: usize = 256;

/// Converts a static [`TableSchema`] into a mutable [`TableMeta`] descriptor.
pub fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DEFAULT_DB_ID,
    schema_id: DEFAULT_SCHEMA_ID,
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Registers all static mail control-plane schemas plus `global_name` (252) on `rel`.
pub fn register_mail_schemas<S: KvStore + Clone>(rel: &KvRelEngine<S>) {
  for schema in MAIL_SCHEMA_LI {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel.register_static_table(&GLOBAL_NAME_SCHEMA);
  rel.register_table(schema_to_table_meta(&GLOBAL_NAME_SCHEMA));
}

/// Per-core mail control plane over a `KvRelEngine` and object store.
pub struct MailPlane<S: KvStore + Clone, O: ObjStore> {
  pub(crate) rel: KvRelEngine<S>,
  pub(crate) obj: O,
  pub(crate) active_publish_set: Rc<RefCell<HashSet<u64>>>,
  pub(crate) auth_boot_key: [u8; 32],
  pub(crate) dkim_keyring: DkimKeyring,
}

impl<S: KvStore + Clone, O: ObjStore + Clone> Clone for MailPlane<S, O> {
  fn clone(&self) -> Self {
    Self {
      rel: self.rel.clone(),
      obj: self.obj.clone(),
      active_publish_set: Rc::clone(&self.active_publish_set),
      auth_boot_key: self.auth_boot_key,
      dkim_keyring: self.dkim_keyring.clone(),
    }
  }
}

pub(crate) type EncodedRow = (Vec<u8>, Vec<u8>);

/// Transaction-scoped raw KV writer backed by [`KvRelTxn::put_raw_cond`].
pub struct RelTxnRawWriter<'a, S: KvStore> {
  txn: &'a mut KvRelTxn<S>,
  wrote: bool,
}

impl<'a, S: KvStore> RelTxnRawWriter<'a, S> {
  pub(crate) fn new(txn: &'a mut KvRelTxn<S>) -> Self {
    Self { txn, wrote: false }
  }

  /// Stages one raw KV put with [`WriteCond::None`] and records its shard fence.
  pub fn put_raw(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
    self.txn.put_raw_cond(key, val, WriteCond::None)?;
    self.wrote = true;
    Ok(())
  }
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Constructs all 15 static mail tables over `store` and `obj`.
  pub fn new(store: S, obj: O) -> Result<Self> {
    let mut auth_boot_key = [0u8; 32];
    getrandom::fill(&mut auth_boot_key)?;
    let rel = KvRelEngine::new(store);
    register_mail_schemas(&rel);
    Ok(Self {
      rel,
      obj,
      active_publish_set: Rc::new(RefCell::new(HashSet::new())),
      auth_boot_key,
      dkim_keyring: DkimKeyring::new(),
    })
  }

  /// Wraps an existing `KvRelEngine`, ensuring all mail static schemas are registered.
  pub fn from_rel(rel: KvRelEngine<S>, obj: O) -> Result<Self> {
    let mut auth_boot_key = [0u8; 32];
    getrandom::fill(&mut auth_boot_key)?;
    register_mail_schemas(&rel);
    Ok(Self {
      rel,
      obj,
      active_publish_set: Rc::new(RefCell::new(HashSet::new())),
      auth_boot_key,
      dkim_keyring: DkimKeyring::new(),
    })
  }

  /// Attaches an external versioned DKIM master keyring to this control plane.
  #[must_use]
  pub fn with_dkim_keyring(mut self, keyring: DkimKeyring) -> Self {
    self.dkim_keyring = keyring;
    self
  }

  /// Replaces the external versioned DKIM master keyring on this control plane.
  pub fn set_dkim_keyring(&mut self, keyring: DkimKeyring) {
    self.dkim_keyring = keyring;
  }

  /// Borrows the configured DKIM master keyring.
  #[inline]
  pub fn dkim_keyring(&self) -> &DkimKeyring {
    &self.dkim_keyring
  }

  /// Returns the CSPRNG-seeded per-core authentication boot key.
  #[inline]
  pub fn auth_boot_key(&self) -> [u8; 32] {
    self.auth_boot_key
  }

  /// Borrows the underlying relational engine.
  #[inline]
  pub fn rel(&self) -> &KvRelEngine<S> {
    &self.rel
  }

  /// Borrows the underlying KV store.
  #[inline]
  pub fn store(&self) -> &S {
    self.rel.kv()
  }

  /// Borrows the underlying object store.
  #[inline]
  pub fn obj(&self) -> &O {
    &self.obj
  }

  pub(crate) async fn begin_for(
    &self,
    tenant_id: TenantId,
    table_id: TableId,
  ) -> Result<KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin(tenant_id, DEFAULT_DB_ID, DEFAULT_SCHEMA_ID, table_id)
        .await?,
    )
  }

  /// Allocates one monotonic identifier under `category` in `mail_alloc` (249).
  pub async fn alloc_id(&self, category: &str) -> Result<u64> {
    if category.is_empty() {
      return Err(Error::InvalidArgument("empty allocator category"));
    }
    let mut txn = self.begin_for(TenantId::ROOT, MailAllocRow::TABLE).await?;
    let key = MailAllocRowKey {
      category: category.to_owned(),
    };
    let next = match MailAllocRow::get(&txn, &key).await? {
      Some(row) => row.next_id.max(1),
      None => 1,
    };
    let updated = MailAllocRow {
      category: category.to_owned(),
      next_id: next.saturating_add(1),
    };
    MailAllocRow::put(&mut txn, &updated).await?;
    txn.commit().await?;
    Ok(next)
  }

  /// Runs `f` inside one tenant-scoped [`KvRelTxn`] with [`RelTxnRawWriter`],
  /// committing only when raw mutations were staged.
  pub async fn with_raw_txn<F, E>(
    &self,
    tenant_id: TenantId,
    table_id: TableId,
    mut f: F,
  ) -> StdResult<(), E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>) -> StdResult<(), E>,
    E: From<Error>,
  {
    let mut txn = self.begin_for(tenant_id, table_id).await?;
    let mut writer = RelTxnRawWriter::new(&mut txn);
    if let Err(err) = f(&mut writer) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    if writer.wrote {
      txn.commit().await.map_err(Error::from)?;
    } else {
      txn.rollback().await.map_err(Error::from)?;
    }
    Ok(())
  }

  /// Scans every row of static table `R` inside `shard` on `txn`.
  pub(crate) async fn scan_shard_rows<R: RelStaticTable<Key: Sized>>(
    &self,
    txn: &KvRelTxn<S>,
    shard: &ShardKey,
  ) -> Result<Vec<R>> {
    let mut scan = txn
      .scan(R::TABLE, &RowRange::all_in_shard(shard.clone(), usize::MAX))
      .await?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    let mut scratch = RowScratch::new();
    loop {
      let count = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
      if count == 0 {
        break;
      }
      for raw in batch.iter() {
        scratch.clear();
        out.push(decode_static_row_with::<R>(raw.val, &mut scratch)?);
      }
    }
    Ok(out)
  }

  pub(crate) fn encode_row_bytes<R: RelRow>(row: &R) -> Result<EncodedRow>
  where
    R::Key: anydb_spi_rel::RelKey,
  {
    use anydb_spi_rel::RelKey;
    let handle = row.key().to_handle().into_vec();
    let mut val = Vec::new();
    let mut builder = RowBuilder::new(&mut val);
    row.encode(&mut builder)?;
    Ok((handle, val))
  }
}

/// Returns current UNIX epoch time in milliseconds.
pub fn current_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(duration) => duration
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(duration.subsec_millis())),
    Err(_) => 0,
  }
}
