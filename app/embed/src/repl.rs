//! Replication backend over the embedded catalog, real/mock KV backend, and CDC stream.
//!
//! Leases and slot watermarks live in `SYS_REPL_*` rows and are persisted with
//! optimistic Percolator transactions, while snapshot reads resolve at the
//! explicit MVCC timestamp `ts` and change polling reuses one persistent
//! `engine/cdc` pipeline across calls.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, EngineKind, SchemaId, TableId, TenantId, TimeoutBudget, Tso, strinc};
use anydb_catalog::{
  Catalog, MetaStream, TableMeta, is_cas_conflict, parse_obj_key, repl_slot_prefix,
};
use anydb_cdc::{CdcChangeBatch, CdcPipeline, PipelineCfg, Result as CdcResult};
use anydb_engine_spi::ChangeOp;
use anydb_kv::{
  CdcEvent, CdcOp, GcPd, GrpcCdcSource, KeyspaceCodec, KvBackend, KvClient, PdClient, ReadMode,
  ScanReq, TiKvClient,
};
#[cfg(feature = "mock")]
use anydb_kv::{CdcSource, MockCluster};
use anydb_pg_repl::{ChangeBatch, Error, MetaEvent, ReplBackend, ReplWrite, Result, SlotState};
use anydb_store::{Error as AnydbStoreError, SqlTxn, SqlTxnCfg};
use hio::time::sleep;

use crate::{
  engine::{CatalogDirectory, DEFAULT_SCHEMA_ID},
  sql::pinned,
};

/// Persistent shared CDC pipeline reused across `poll()` ticks.
enum EmbedCdc {
  /// In-memory mock CDC stream.
  #[cfg(feature = "mock")]
  Mock(Box<CdcPipeline<MockCluster>>),
  /// Real gRPC TiCDC stream.
  Grpc(Box<CdcPipeline<GrpcCdcSource>>),
}

impl EmbedCdc {
  async fn poll(&mut self) -> CdcResult<CdcChangeBatch> {
    match self {
      #[cfg(feature = "mock")]
      Self::Mock(pipeline) => pinned(|| pipeline.poll()).await,
      Self::Grpc(pipeline) => pinned(|| pipeline.poll()).await,
    }
  }
}

/// Projects one shared `engine/cdc` change batch onto the publisher contract.
fn into_change_batch(batch: CdcChangeBatch) -> ChangeBatch {
  let event_li = batch
    .change_li
    .into_iter()
    .map(|change| CdcEvent {
      start_ts: change.start_ts.get(),
      commit_ts: change.commit_ts.get(),
      op: match (change.op, change.old_value.is_some()) {
        (ChangeOp::Delete, _) => CdcOp::Delete,
        (ChangeOp::Put, true) => CdcOp::Update,
        (ChangeOp::Put, false) => CdcOp::Insert,
      },
      key: change.key,
      value: change.value.unwrap_or_default(),
      old_value: change.old_value,
      txn_source: u64::from(change.origin.txn_source()),
    })
    .collect();
  ChangeBatch {
    event_li,
    meta_li: Vec::new(),
    resolved_ts: batch.resolved_ts.get(),
  }
}

/// Replication backend bound to one tenant and database.
#[derive(Clone)]
pub struct EmbedReplBackend {
  #[cfg(feature = "mock")]
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  catalog: Rc<Catalog<KvBackend>>,
  tenant_id: u64,
  db_id: u64,
  dir: Option<Rc<RefCell<CatalogDirectory>>>,
  real_client: Option<TiKvClient>,
  real_pd: Option<Rc<PdClient>>,
  cdc: Rc<RefCell<Option<EmbedCdc>>>,
  cdc_checkpoint: Rc<Cell<u64>>,
  last_tso: Rc<Cell<u64>>,
  idle_poll: Option<Duration>,
}

impl EmbedReplBackend {
  /// Builds one backend for a tenant and database.
  #[cfg(feature = "mock")]
  #[must_use]
  pub fn new(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    catalog: Rc<Catalog<KvBackend>>,
    tenant_id: u64,
    db_id: u64,
  ) -> Self {
    Self {
      cluster,
      keyspace,
      catalog,
      tenant_id,
      db_id,
      dir: None,
      real_client: None,
      real_pd: None,
      cdc: Rc::new(RefCell::new(None)),
      cdc_checkpoint: Rc::new(Cell::new(0)),
      last_tso: Rc::new(Cell::new(0)),
      idle_poll: None,
    }
  }

  /// Builds one backend bound to a real cluster.
  #[cfg(not(feature = "mock"))]
  #[must_use]
  pub fn new(
    keyspace: KeyspaceCodec,
    catalog: Rc<Catalog<KvBackend>>,
    tenant_id: u64,
    db_id: u64,
  ) -> Self {
    Self {
      keyspace,
      catalog,
      tenant_id,
      db_id,
      dir: None,
      real_client: None,
      real_pd: None,
      cdc: Rc::new(RefCell::new(None)),
      cdc_checkpoint: Rc::new(Cell::new(0)),
      last_tso: Rc::new(Cell::new(0)),
      idle_poll: None,
    }
  }

  /// Keeps idle live replication streams alive by sleeping between empty CDC polls.
  #[must_use]
  pub const fn with_idle_poll(mut self, delay: Duration) -> Self {
    self.idle_poll = Some(delay);
    self
  }

  /// Attaches the name directory used to resolve physical table templates and publications.
  #[must_use]
  pub fn with_dir(mut self, dir: Rc<RefCell<CatalogDirectory>>) -> Self {
    self.dir = Some(dir);
    self
  }

  /// Attaches live real-cluster TiKV & PD clients for real gRPC CDC, MVCC reads and PD GC safe points.
  #[must_use]
  pub fn with_real(mut self, client: Option<TiKvClient>, pd: Option<Rc<PdClient>>) -> Self {
    self.real_client = client;
    self.real_pd = pd;
    self
  }

  /// Tenant scope of the backend.
  #[inline]
  pub const fn tenant_id(&self) -> u64 {
    self.tenant_id
  }

  /// Database scope of the backend.
  #[inline]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  fn tenant(&self) -> TenantId {
    TenantId::new(self.tenant_id)
  }

  fn database(&self) -> DatabaseId {
    DatabaseId::new(self.db_id)
  }

  fn open_cdc(&self, start_ts: u64) -> Result<EmbedCdc> {
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(start_ts));
    // A tablesync worker may lag behind the publisher while it performs the
    // initial COPY; keep a wider ordered buffer than the CDC default.
    cfg.spill_cap = cfg.spill_cap.max(262_144);
    if let Some(client) = &self.real_client {
      let src =
        GrpcCdcSource::new(client.grpc_channel(), client.cluster_id()).with_kv(client.clone());
      Ok(EmbedCdc::Grpc(Box::new(CdcPipeline::new(
        src,
        self.keyspace.clone(),
        cfg,
      ))))
    } else {
      #[cfg(feature = "mock")]
      {
        Ok(EmbedCdc::Mock(Box::new(CdcPipeline::new(
          self.cluster.clone(),
          self.keyspace.clone(),
          cfg,
        ))))
      }
      #[cfg(not(feature = "mock"))]
      {
        Err(Error::Backend(String::from("no TiKV client for CDC")))
      }
    }
  }
}

impl EmbedReplBackend {
  /// Lists every durable logical replication slot of this tenant and database.
  pub async fn list_repl_slot_li(&self) -> Result<Vec<SlotState>> {
    let begin = repl_slot_prefix(self.tenant_id, self.db_id);
    let end = strinc(&begin).ok_or(Error::Corrupt("slot prefix"))?;
    let ts = self.current_tso().await?;
    let pair_li = self
      .catalog
      .backend()
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_catalog".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    let mut slot_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      slot_li.push(SlotState::decode(&raw)?);
    }
    Ok(slot_li)
  }
}

impl ReplBackend for EmbedReplBackend {
  fn keyspace_id(&self) -> u32 {
    self.keyspace.id().get()
  }

  fn cluster_id(&self) -> u64 {
    match &self.real_pd {
      Some(pd) => pd.cluster_id(),
      #[cfg(feature = "mock")]
      None => self.cluster.cluster_id(),
      #[cfg(not(feature = "mock"))]
      None => 0,
    }
  }

  async fn current_tso(&self) -> Result<u64> {
    if let Some(client) = &self.real_client {
      let tso = client.tso().await.map_err(backend)?;
      self.last_tso.set(tso);
      return Ok(tso);
    }
    #[cfg(feature = "mock")]
    {
      Ok(self.cluster.tso_one())
    }
    #[cfg(not(feature = "mock"))]
    {
      Err(Error::Backend(String::from("no TiKV client for TSO")))
    }
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    #[cfg(feature = "mock")]
    if self.real_client.is_none() {
      // Read the mock store directly so lease checks do not allocate a TSO and bump `resolved_ts`.
      let physical = self.keyspace.pack_key(key);
      return Ok(self.cluster.read_at(physical, u64::MAX).await);
    }
    self
      .catalog
      .get_raw(key, TimeoutBudget::empty())
      .await
      .map_err(backend)
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self
      .catalog
      .put_raw(key, value, TimeoutBudget::empty())
      .await
      .map_err(backend)
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    let mut txn = match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), SqlTxnCfg::new().optimistic())
        .await
        .map_err(backend)?,
      #[cfg(feature = "mock")]
      None => SqlTxn::begin_mock(
        self.cluster.clone(),
        self.keyspace.clone(),
        SqlTxnCfg::new().optimistic(),
      )
      .await
      .map_err(backend)?,
      #[cfg(not(feature = "mock"))]
      None => return Err(Error::Backend(String::from("no TiKV client"))),
    };
    let current = txn.get(key).await.map_err(backend)?;
    if current.as_deref() != expected {
      txn.rollback().await.map_err(backend)?;
      return Ok(false);
    }
    txn.put(key, new).map_err(backend)?;
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the CAS: report the lost race instead of a
      // backend error so the slot lease can be retried elsewhere.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend(err)),
    }
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self
      .catalog
      .delete_raw_li(&[key.to_vec()], TimeoutBudget::empty())
      .await
      .map_err(backend)
  }

  async fn poll(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    if self.cdc.borrow().is_none() || checkpoint_ts < self.cdc_checkpoint.get() {
      *self.cdc.borrow_mut() = Some(self.open_cdc(checkpoint_ts)?);
    }
    self.cdc_checkpoint.set(checkpoint_ts);
    let mut client = {
      let mut slot = self.cdc.borrow_mut();
      let Some(client) = slot.take() else {
        return Ok(None);
      };
      client
    };
    let polled = client.poll().await;
    *self.cdc.borrow_mut() = Some(client);
    let batch = into_change_batch(polled.map_err(backend)?);
    if batch.resolved_ts > self.last_tso.get() {
      self.last_tso.set(batch.resolved_ts);
    }
    if batch.event_li.is_empty() {
      if let Some(delay) = self.idle_poll {
        sleep(delay).await;
        return Ok(Some(ChangeBatch {
          event_li: Vec::new(),
          meta_li: Vec::new(),
          resolved_ts: batch.resolved_ts,
        }));
      }
      if batch.resolved_ts <= checkpoint_ts {
        return Ok(None);
      }
    }
    let mut meta_li = Vec::new();
    for event in &batch.event_li {
      if let Some(inv) = MetaStream::invalidation(event)
        && let Some(key) = inv.table_key()
        && key.tenant_id == self.tenant_id
        && key.db_id == self.db_id
        && let Some(dir) = &self.dir
        && let Some((_, table)) = dir
          .borrow()
          .table_li(TenantId::new(key.tenant_id), DatabaseId::new(key.db_id))
          .find(|(_, t)| t.meta.table_id.get() == key.table_id)
      {
        meta_li.push(MetaEvent::Relation {
          commit_ts: event.commit_ts,
          phys_table_id: table.meta.phys_table_id,
          scope_id: table.meta.scope_id.map(|s| s.get()),
        });
      } else if let Some((t_id, d_id, _, tbl_id)) = parse_obj_key(&event.key)
        && t_id == self.tenant_id
        && d_id == self.db_id
        && let Some(dir) = &self.dir
        && let Some(tbl) = dir.borrow().table_by_id(
          TenantId::new(t_id),
          DatabaseId::new(d_id),
          TableId::new(tbl_id),
        )
      {
        meta_li.push(MetaEvent::Relation {
          commit_ts: event.commit_ts,
          phys_table_id: tbl.meta.phys_table_id,
          scope_id: tbl.meta.scope_id.map(|s| s.get()),
        });
      }
    }
    Ok(Some(ChangeBatch {
      event_li: batch.event_li,
      meta_li,
      resolved_ts: batch.resolved_ts,
    }))
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    let mut txn = match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), SqlTxnCfg::new().optimistic())
        .await
        .map_err(backend)?,
      #[cfg(feature = "mock")]
      None => SqlTxn::begin_mock(
        self.cluster.clone(),
        self.keyspace.clone(),
        SqlTxnCfg::new().optimistic(),
      )
      .await
      .map_err(backend)?,
      #[cfg(not(feature = "mock"))]
      None => return Err(Error::Backend(String::from("no TiKV client"))),
    };
    for (key, expected) in guard_li {
      let current = txn.get(key).await.map_err(backend)?;
      if current.as_ref() != expected.as_ref() {
        txn.rollback().await.map_err(backend)?;
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => txn.put(key, value).map_err(backend)?,
        ReplWrite::Delete { key } => txn.delete(key).map_err(backend)?,
      }
    }
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the optimistic check: report the lost race as
      // `false` so the caller retries instead of surfacing a backend error.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend(err)),
    }
  }

  async fn table(&self, phys_table_id: i64, scope_id: Option<u64>) -> Result<Option<TableMeta>> {
    let Some(dir) = &self.dir else {
      return Ok(None);
    };
    Ok(
      dir
        .borrow()
        .table_li(self.tenant(), self.database())
        .find(|(_, table)| {
          table.meta.phys_table_id == phys_table_id
            && table.meta.scope_id.map(|scope| scope.get()) == scope_id
        })
        .map(|(_, table)| table.meta.clone()),
    )
  }

  async fn schema_name(&self, schema_id: u64) -> Result<String> {
    if schema_id == DEFAULT_SCHEMA_ID.get() {
      return Ok(String::from("public"));
    }
    let Some(dir) = &self.dir else {
      return Ok(String::from("public"));
    };
    let dir = dir.borrow();
    Ok(
      dir
        .schema_by_id(self.tenant(), self.database(), SchemaId::new(schema_id))
        .map_or_else(String::new, |schema| schema.name.as_str().to_owned()),
    )
  }

  async fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    if let Some(pd) = &self.real_pd {
      pd.set_gc_barrier(keyspace_id, service_id, safe_point, ttl)
        .await
        .map_err(backend)?;
    } else {
      #[cfg(feature = "mock")]
      self
        .cluster
        .set_gc_barrier(keyspace_id, service_id, safe_point, ttl)
        .await
        .map_err(backend)?;
      #[cfg(not(feature = "mock"))]
      return Err(Error::Backend(String::from("no PD client for GC barrier")));
    }
    Ok(())
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    if let Some(pd) = &self.real_pd {
      pd.delete_gc_barrier(keyspace_id, service_id)
        .await
        .map_err(backend)?;
    } else {
      #[cfg(feature = "mock")]
      self
        .cluster
        .delete_gc_barrier(keyspace_id, service_id)
        .await
        .map_err(backend)?;
      #[cfg(not(feature = "mock"))]
      return Err(Error::Backend(String::from("no PD client for GC barrier")));
    }
    Ok(())
  }

  async fn publication_oid_li(&self, name_li: &[String]) -> Result<Option<Vec<u32>>> {
    if name_li.is_empty() {
      return Ok(None);
    }
    let Some(dir) = &self.dir else {
      return Ok(Some(Vec::new()));
    };
    let dir = dir.borrow();
    let mut out = Vec::new();
    let mut matched_pub = false;
    for pub_entry in dir.publication_li(self.tenant(), self.database()) {
      if name_li
        .iter()
        .any(|req| req.eq_ignore_ascii_case(&pub_entry.name))
      {
        matched_pub = true;
        for (_, table) in dir.table_li(self.tenant(), self.database()) {
          let schema = dir
            .schema_by_id(self.tenant(), self.database(), table.meta.schema_id)
            .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
          let qualified = format!("{schema}.{}", table.meta.name);
          let included = pub_entry.all_table
            || pub_entry.table_name_li.iter().any(|name| {
              name.eq_ignore_ascii_case(&qualified)
                || name.eq_ignore_ascii_case(table.meta.name.as_str())
            });
          if included && !out.contains(&table.meta.pg_oid) {
            out.push(table.meta.pg_oid);
          }
        }
      }
    }
    if matched_pub {
      return Ok(Some(out));
    }
    for (_, table) in dir.table_li(self.tenant(), self.database()) {
      let schema = dir
        .schema_by_id(self.tenant(), self.database(), table.meta.schema_id)
        .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
      let qualified = format!("{schema}.{}", table.meta.name);
      if name_li.iter().any(|name| {
        name.eq_ignore_ascii_case(&qualified) || name.eq_ignore_ascii_case(table.meta.name.as_str())
      }) {
        out.push(table.meta.pg_oid);
      }
    }
    Ok(Some(out))
  }
}

fn backend(err: impl Display) -> Error {
  Error::Backend(err.to_string())
}
