//! Engine construction and core runtime plumbing.

use anydb_cdc::PipelineCfg;
use anydb_kv::GcPd;
use anydb_runtime::runtime::{
  CdcFeedSpi, RuntimeCdcFeed, RuntimeGc, compression_cfg, unique_node_id,
};

use super::*;

/// Builds the node-local schema proof and the process-unique lease owner.
///
/// `max(1)` makes the node identifier non-zero, so the validator is always
/// available without an `unwrap` or a panic path.
fn node_proof(node_id: u32) -> Option<Rc<SchemaValidator>> {
  let owner_id = LeaseOwnerId::new(node_owner_raw_of(node_id));
  NodeId::new(u64::from(node_id).max(1)).map(|id| Rc::new(SchemaValidator::new(id, owner_id)))
}

/// Deterministic lease owner bytes of one node identity.
fn node_owner_raw_of(node_id: u32) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..4].copy_from_slice(&node_id.to_be_bytes());
  raw
}

/// Deterministic lease owner bytes of one worker core inside a compute node.
///
/// Core `0` matches [`node_owner_raw_of`], which is the owner recorded on
/// `SYS_NODE_LEASE`; worker cores `1..=N` carry their core index in bytes
/// `4..8` so sibling cores on the same compute node exclude each other on
/// durable advisory locks while remaining tied to the parent node's lease.
fn core_owner_raw_of(node_id: u32, core_id: u32) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..4].copy_from_slice(&node_id.to_be_bytes());
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw
}

impl<B: KvClient> EngineCtx<B> {
  /// Builds one engine over an injected static backend.
  ///
  /// The constructor never inspects a storage enum: catalog, auto-increment,
  /// advisory locks and the timestamp source all come from `backend`.
  ///
  /// # Errors
  ///
  /// Returns a catalog, auto-increment or advisory construction failure.
  pub fn from_backend(backend: B, cfg: &AnyDbConfig) -> Result<Self> {
    Self::from_parts(backend, cfg, 1, 0, None, Rc::new(MeshLockWake::new()?))
  }

  /// Current active KV backend.
  #[inline]
  pub fn kv_backend(&self) -> B {
    self.backend.clone()
  }

  /// Attaches the ordered CDC source used by replication and cluster listeners.
  ///
  /// A purely injected backend has no way to open a feed by itself, so its owner
  /// installs the factory here.
  #[must_use]
  pub fn attach_cdc_factory(mut self, factory: CdcFactory<B, FeedKind>) -> Self {
    self.cdc_factory = Some(factory);
    self
  }

  /// Attaches the GC control-plane source used by replication safe points.
  ///
  /// A purely injected backend has no boot path that resolves PD, so its owner
  /// installs the source here instead.
  #[must_use]
  pub fn attach_gc(mut self, gc: Rc<RuntimeGc>) -> Self {
    self.gc = Some(gc);
    self
  }

  /// Opens one replication backend over explicit CDC and GC sources.
  ///
  /// Both ports stay statically dispatched: a caller may inject any
  /// [`CdcFeedSpi`] body and [`GcPd`] source, while the keyspace, catalog and
  /// tenant directory always come from this core.
  #[must_use]
  pub fn repl_backend_with<S: CdcFeedSpi, G: GcPd>(
    &self,
    tenant_id: u64,
    db_id: u64,
    cdc_factory: Option<CdcFactory<B, S>>,
    gc: Option<Rc<G>>,
  ) -> EmbedReplBackend<B, S, G> {
    let backend = EmbedReplBackend::new(
      self.backend.clone(),
      self.keyspace.clone(),
      Rc::clone(&self.catalog),
      tenant_id,
      db_id,
    )
    .with_dir(Rc::clone(&self.dir))
    .with_gc(gc);
    match cdc_factory {
      Some(factory) => backend.with_cdc_factory(factory),
      None => backend,
    }
  }

  /// Opens one independent system transaction on this core's storage.
  ///
  /// Used for auxiliary work such as GIN index maintenance that must become
  /// durable after the user transaction commits without joining it. The
  /// auxiliary transaction inherits the caller's statement budget so index
  /// maintenance cannot outlive the user-visible deadline.
  ///
  /// # Errors
  ///
  /// Returns the transaction-begin failure.
  pub async fn begin_aux_txn(&self, budget: TimeoutBudget) -> Result<SqlTxn<B>> {
    let cfg = SqlTxnCfg::new().with_budget(budget);
    let mut txn = SqlTxn::begin(self.backend.clone(), cfg).await?;
    self.attach_schema_validator(&mut txn);
    Ok(txn)
  }

  /// Replaces the core's plugin configuration from a Rust [`PluginSet`].
  ///
  /// # Errors
  ///
  /// Returns an error if an auto-installed plugin fails initialization.
  pub fn apply_plugin_set(&self, set: &PluginSet) -> Result<()> {
    let mut fresh = PluginRegistry::new();
    set
      .populate(&mut fresh)
      .map_err(|err| Error::Config(err.message.to_string()))?;
    *self.plugin_reg.borrow_mut() = fresh;
    self.plugin_host.configure_from_set(set);
    Ok(())
  }

  /// Queue of dropped physical ranges awaiting safe-point destruction.
  #[inline]
  pub const fn gc_queue(&self) -> &RefCell<GcQueue> {
    &self.gc_queue
  }

  /// Assembles one context from a resolved backend and optional real planes.
  fn from_parts(
    backend: B,
    cfg: &AnyDbConfig,
    node_id: u32,
    core_id: usize,
    real: Option<(TiKvTransport, Rc<PdClient>)>,
    lock_wake: Rc<MeshLockWake>,
  ) -> Result<Self> {
    let keyspace = backend.keyspace().clone();
    let catalog = Rc::new(Catalog::new(backend.clone())?);
    let auto_id = Rc::new(AutoIdCache::new(bounded_auto_id(backend.clone(), cfg)?));
    let sys_id = Rc::new(
      SysIdAllocator::new(TiKvAutoIdStore::new(backend.clone()), cfg.autoid)
        .map_err(Error::AutoId)?,
    );
    let (real_transport, real_pd) = match &real {
      Some((transport, pd)) => (Some(transport.clone()), Some(Rc::clone(pd))),
      None => (None, None),
    };
    let copr_client = real
      .is_some()
      .then(|| Rc::new(CoprClient::new(backend.clone())));
    let tso = EmbedTso::new(backend.clone());
    let (plugin_reg, plugin_host) = init_plugin_set();
    let schema_validator = node_proof(node_id);
    let advisory_owner = LeaseOwnerId::new(core_owner_raw_of(
      node_id,
      u32::try_from(core_id).unwrap_or(u32::MAX),
    ));
    let advisory = Rc::new(AdvisoryLockManager::from_shared_opt(
      Rc::clone(&catalog),
      schema_validator
        .as_ref()
        .map(|validator| validator.node_id()),
      advisory_owner,
      ADVISORY_LOCK_TTL_MS,
    ));
    Ok(Self {
      node_id,
      core_id: Cell::new(core_id),
      catalog,
      auto_id,
      sys_id,
      sql: SqlRuntimeEnv::new(cfg.work_mem),
      dir: Rc::new(RefCell::new(TenantCatalog::default())),
      acl: RefCell::new(PgAclState::default()),
      backend,
      real_transport,
      copr_client,
      real_pd,
      keyspace,
      default_tenant_timeout: cfg.default_tenant_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      region_cache: LocalRegionCache::new(1024),
      tso,
      table_store: RefCell::new(HashMap::default()),
      schema_validator,
      metric: Rc::new(RuntimeMetric::new()),
      usage_sink: RefCell::new(None),
      inv_tx: RefCell::new(None),
      inv_overflow: Cell::new(false),
      db_state: RefCell::new(HashMap::default()),
      tenant_cache: RefCell::new(HashMap::default()),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      lock_wake,
      cluster_view: RefCell::new(ClusterViewState::default()),
      signal_li: Rc::new(RefCell::new(Vec::new())),
      activity_map: RefCell::new(HashMap::default()),
      cancel_map: RefCell::new(HashMap::default()),
      cancel_reason_map: RefCell::new(HashMap::default()),
      local_abort_hook: RefCell::new(None),
      local_idle_db_hook: RefCell::new(None),
      peer_db_hook: RefCell::new(None),
      pid_route_core_cnt: Cell::new(0),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
      cdc_factory: None,
      gc: None,
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    })
  }
}

/// Opens one ordered feed over the active storage of a concrete backend.
fn open_backend_cdc(
  backend: &KvBackend,
  keyspace: &KeyspaceCodec,
  cfg: PipelineCfg,
) -> Result<RuntimeCdcFeed<FeedKind>> {
  RuntimeCdcFeed::open(backend, keyspace, cfg)
}

/// Builds one bounded auto-increment cache over `backend`.
fn bounded_auto_id<B: KvClient>(
  backend: B,
  cfg: &AnyDbConfig,
) -> Result<BoundedAutoIdCache<TiKvAutoIdStore<B>>> {
  BoundedAutoIdCache::new(TiKvAutoIdStore::new(backend), cfg.autoid).map_err(Error::AutoId)
}

impl EngineCtx {
  /// Builds a mock-backed engine context.
  ///
  /// # Errors
  ///
  /// Returns a keyspace or auto-increment configuration failure.
  #[cfg(feature = "mock")]
  pub fn new_mock(cfg: &AnyDbConfig) -> Result<Self> {
    let cluster = MockCluster::new();
    let keyspace = resolve_mock_keyspace(&cluster, cfg)?;
    let backend = mock_backend(&cluster, &keyspace);
    let mut engine = Self::from_parts(backend, cfg, 1, 0, None, Rc::new(MeshLockWake::new()?))?;
    engine.cdc_factory = Some(open_backend_cdc);
    engine.gc = Some(Rc::new(RuntimeGc::Mock(cluster)));
    Ok(engine)
  }

  /// Builds an engine over a real PD/TiKV cluster.
  ///
  /// Connects across all configured `pd_endpoint_li` until one responds,
  /// discovers every live store in the cluster, and installs `.with_store_li`
  /// on [`TiKvClient`] so range GC and multi-region routing cover the cluster.
  ///
  /// # Errors
  ///
  /// Returns the PD connection, keyspace resolution, store discovery, catalog
  /// or auto-increment configuration failure.
  pub async fn new_real(cfg: &AnyDbConfig) -> Result<Self> {
    Self::new_real_for_core(cfg, 0).await
  }

  /// Builds a real PD/TiKV engine bound to one worker `core_id`.
  ///
  /// Sibling cores on the same compute node share the node-level schema
  /// proof owner while carrying distinct `core_id` bytes in their advisory
  /// lease owner, preventing mutual re-entry across worker cores.
  ///
  /// # Errors
  ///
  /// Returns the PD connection, keyspace resolution, store discovery, catalog
  /// or auto-increment configuration failure.
  pub async fn new_real_for_core(cfg: &AnyDbConfig, core_id: usize) -> Result<Self> {
    if cfg.pd_endpoint_li.is_empty() {
      return Err(Error::Config(String::from(
        "pd_endpoint_li must not be empty",
      )));
    }
    let pd = PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
      .await
      .map_err(Error::Kv)?;
    let compression = compression_cfg(cfg);
    let scope = match cfg.keyspace_id {
      Some(id) => RootScope::Id(id),
      None => RootScope::named(&cfg.keyspace)
        .map_err(|err| Error::Config(format!("invalid keyspace: {err}")))?,
    };
    let keyspace = resolve_keyspace(&pd, &scope, cfg.auto_create_keyspace)
      .await
      .map_err(Error::Kv)?;
    let pd = Rc::new(pd);
    let transport = connect_transport(Rc::clone(&pd), compression)
      .await
      .map_err(Error::Kv)?;
    // The embedded engine uses one resolved keyspace for both control-plane
    // metadata and user data, so it occupies the system slot.
    transport.register_keyspace(KeyspaceSlot::Sys, keyspace.clone());
    let client = transport.client_for(keyspace.clone());
    let backend = KvBackend::TiKv(client);
    let node_id = cfg.node_id.unwrap_or_else(unique_node_id);
    let gc = Rc::new(RuntimeGc::Real(Rc::clone(&pd)));
    let mut engine = Self::from_parts(
      backend,
      cfg,
      node_id,
      core_id,
      Some((transport, pd)),
      Rc::new(MeshLockWake::new()?),
    )?;
    engine.cdc_factory = Some(open_backend_cdc);
    engine.gc = Some(gc);
    Ok(engine)
  }

  /// Creates a fresh mock context sharing `cluster`.
  ///
  /// Used to open an independent catalog cache for another logical core while
  /// keeping one deterministic storage backend.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  #[cfg(feature = "mock")]
  pub fn clone_mock(&self, cfg: &AnyDbConfig) -> Result<Self> {
    self.clone_mock_with_wake(cfg, Rc::clone(&self.lock_wake))
  }

  /// Creates a fresh mock context modeling one independent compute node.
  ///
  /// The node shares the storage cluster with this one but owns its own advisory
  /// release signal, exactly like a separate process. Use [`Self::clone_mock`]
  /// for another core of the same process, which shares that signal.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  #[cfg(feature = "mock")]
  pub fn clone_mock_node(&self, cfg: &AnyDbConfig) -> Result<Self> {
    self.clone_mock_with_wake(cfg, Rc::new(MeshLockWake::new()?))
  }

  #[cfg(feature = "mock")]
  fn clone_mock_with_wake(&self, cfg: &AnyDbConfig, lock_wake: Rc<MeshLockWake>) -> Result<Self> {
    let cluster = match self.mock_cluster() {
      Some(cluster) => cluster.clone(),
      None => {
        return Err(Error::Config(String::from(
          "clone_mock requires a mock-backed engine",
        )));
      }
    };
    // Each cloned context models an independent compute node sharing the
    // same storage cluster, so it must carry its own node identity.
    let node_id = unique_node_id();
    let backend = mock_backend(&cluster, &self.keyspace);
    let mut engine = Self::from_parts(
      backend,
      cfg,
      node_id,
      0,
      self.real_transport.clone().zip(self.real_pd.clone()),
      lock_wake,
    )?;
    engine.cdc_factory = Some(open_backend_cdc);
    engine.gc = Some(Rc::new(RuntimeGc::Mock(cluster)));
    Ok(engine)
  }

  /// Mock simulator behind this backend, when it is mock-backed.
  #[cfg(feature = "mock")]
  pub fn mock_cluster(&self) -> Option<&MockCluster> {
    self.backend.mock_cluster()
  }

  /// Real TiKV client behind this backend, when it is cluster-backed.
  pub fn tikv_client(&self) -> Option<&TiKvClient> {
    self.backend.tikv_client()
  }
}
