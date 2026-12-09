//! Engine construction and core runtime plumbing.

use super::*;

/// Builds the node-local schema proof and the process-unique lease owner.
///
/// `max(1)` makes the node identifier non-zero, so the validator is always
/// available without an `unwrap` or a panic path.
fn node_proof(node_id: u32) -> (Option<Rc<SchemaValidator>>, LeaseOwnerId) {
  let owner_id = LeaseOwnerId::new(node_owner_raw_of(node_id));
  let validator =
    NodeId::new(u64::from(node_id).max(1)).map(|id| Rc::new(SchemaValidator::new(id, owner_id)));
  (validator, owner_id)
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
    let catalog = Rc::new(Catalog::new(mock_backend(&cluster, &keyspace))?);
    let auto_id = Rc::new(AutoIdCache::new(
      BoundedAutoIdCache::new(
        TiKvAutoIdStore::new(mock_backend(&cluster, &keyspace)),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    ));
    let sys_id = Rc::new(
      SysIdAllocator::new(
        TiKvAutoIdStore::new(mock_backend(&cluster, &keyspace)),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    );
    let exec = ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem);
    let tso = EmbedTso::Mock(TsoBatcher::new(cluster.clone()));
    let (plugin_reg, plugin_host) = init_plugin_set();
    let (schema_validator, lease_owner) = node_proof(1);
    let advisory = Rc::new(AdvisoryLockManager::from_shared_opt(
      Rc::clone(&catalog),
      schema_validator
        .as_ref()
        .map(|validator| validator.node_id()),
      lease_owner,
      ADVISORY_LOCK_TTL_MS,
    ));
    Ok(Self {
      node_id: 1,
      core_id: Cell::new(0),
      catalog,
      auto_id,
      sys_id,
      exec,
      dir: Rc::new(RefCell::new(TenantCatalog::default())),
      acl: RefCell::new(PgAclState::default()),
      cluster,
      real_client: None,
      real_transport: None,
      copr_client: None,
      real_pd: None,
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
      db_state: RefCell::new(HashMap::default()),
      tenant_cache: RefCell::new(HashMap::default()),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      lock_wake: Rc::new(LocalLockWake::new()),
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
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    })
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
    let compression = WireCompressionCfg {
      outbound: match cfg.grpc_compression.mode {
        GrpcCompression::None => WireCompression::None,
        GrpcCompression::Gzip => WireCompression::gzip(
          cfg.grpc_compression.gzip_level,
          cfg.grpc_compression.compress_min_byte,
        ),
      },
      max_decode_byte_cnt: cfg.grpc_compression.max_decode_byte,
      accept_encoding: cfg.grpc_compression.accept_encoding,
    };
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
    let catalog = Rc::new(Catalog::new(KvBackend::TiKv(client.clone()))?);
    let auto_id = Rc::new(AutoIdCache::new(
      BoundedAutoIdCache::new(
        TiKvAutoIdStore::new(KvBackend::TiKv(client.clone())),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    ));
    let sys_id = Rc::new(
      SysIdAllocator::new(
        TiKvAutoIdStore::new(KvBackend::TiKv(client.clone())),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    );
    let copr_client = Rc::new(CoprClient::new(KvBackend::TiKv(client.clone())));
    #[cfg(feature = "mock")]
    let cluster = MockCluster::new();
    let tso = EmbedTso::Real(transport.clone());
    let (plugin_reg, plugin_host) = init_plugin_set();
    let node_id = cfg.node_id.unwrap_or_else(unique_node_id);
    let (schema_validator, _) = node_proof(node_id);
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
    let ctx = Self {
      node_id,
      core_id: Cell::new(core_id),
      catalog,
      auto_id,
      sys_id,
      exec: ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem),
      dir: Rc::new(RefCell::new(TenantCatalog::default())),
      acl: RefCell::new(PgAclState::default()),
      #[cfg(feature = "mock")]
      cluster,
      real_client: Some(client),
      real_transport: Some(transport),
      copr_client: Some(copr_client),
      real_pd: Some(Rc::clone(&pd)),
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
      db_state: RefCell::new(HashMap::default()),
      tenant_cache: RefCell::new(HashMap::default()),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      lock_wake: Rc::new(LocalLockWake::new()),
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
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    };
    Ok(ctx)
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
    self.clone_mock_with_wake(cfg, Rc::new(LocalLockWake::new()))
  }

  #[cfg(feature = "mock")]
  fn clone_mock_with_wake(&self, cfg: &AnyDbConfig, lock_wake: Rc<LocalLockWake>) -> Result<Self> {
    let (plugin_reg, plugin_host) = init_plugin_set();
    // Each cloned context models an independent compute node sharing the
    // same storage cluster, so it must carry its own node identity.
    let node_id = unique_node_id();
    let catalog = Rc::new(Catalog::new(mock_backend(&self.cluster, &self.keyspace))?);
    let (schema_validator, lease_owner) = node_proof(node_id);
    let advisory = Rc::new(AdvisoryLockManager::from_shared_opt(
      Rc::clone(&catalog),
      schema_validator
        .as_ref()
        .map(|validator| validator.node_id()),
      lease_owner,
      ADVISORY_LOCK_TTL_MS,
    ));
    Ok(Self {
      node_id,
      core_id: Cell::new(0),
      catalog,
      auto_id: Rc::new(AutoIdCache::new(
        BoundedAutoIdCache::new(
          TiKvAutoIdStore::new(mock_backend(&self.cluster, &self.keyspace)),
          cfg.autoid,
        )
        .map_err(Error::AutoId)?,
      )),
      sys_id: Rc::new(
        SysIdAllocator::new(
          TiKvAutoIdStore::new(mock_backend(&self.cluster, &self.keyspace)),
          cfg.autoid,
        )
        .map_err(Error::AutoId)?,
      ),
      exec: ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem),
      dir: Rc::new(RefCell::new(TenantCatalog::default())),
      acl: RefCell::new(PgAclState::default()),
      cluster: self.cluster.clone(),
      real_client: self.real_client.clone(),
      real_transport: self.real_transport.clone(),
      copr_client: self.copr_client.clone(),
      real_pd: self.real_pd.clone(),
      keyspace: self.keyspace.clone(),
      default_tenant_timeout: cfg.default_tenant_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      region_cache: LocalRegionCache::new(1024),
      tso: self.tso.clone(),
      table_store: RefCell::new(HashMap::default()),
      schema_validator,
      metric: Rc::clone(&self.metric),
      usage_sink: RefCell::new(None),
      inv_tx: RefCell::new(None),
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
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    })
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

  /// Current active KV backend (`TiKV` when connected to a real cluster, else mock).
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when no backend is reachable, which only
  /// happens in a production build that never received a real client.
  pub fn try_kv_backend(&self) -> Result<KvBackend> {
    match &self.real_client {
      Some(client) => Ok(KvBackend::TiKv(client.clone())),
      #[cfg(feature = "mock")]
      None => Ok(mock_backend(&self.cluster, &self.keyspace)),
      #[cfg(not(feature = "mock"))]
      None => Err(Error::Config(String::from(
        "no TiKV client is attached to this engine",
      ))),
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
  pub async fn begin_aux_txn(&self, budget: TimeoutBudget) -> Result<SqlTxn> {
    let cfg = SqlTxnCfg::new().with_budget(budget);
    let mut txn = match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), cfg).await?,
      #[cfg(feature = "mock")]
      None => SqlTxn::begin_mock(self.cluster.clone(), self.keyspace.clone(), cfg).await?,
      #[cfg(not(feature = "mock"))]
      None => {
        return Err(Error::Config(String::from(
          "no TiKV client is attached to this engine",
        )));
      }
    };
    self.attach_schema_validator(&mut txn);
    Ok(txn)
  }

  /// Queue of dropped physical ranges awaiting safe-point destruction.
  #[inline]
  pub const fn gc_queue(&self) -> &RefCell<GcQueue> {
    &self.gc_queue
  }
}
