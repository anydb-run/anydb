//! Process-local Tier-2 state and its index bookkeeping types.

use core::{
  marker::PhantomData,
  ops::{Deref, DerefMut},
};

use anydb_kv::{KvClient, TiKvClient};

use super::*;

/// Shared HNSW index map of one core.
type HnswMap<B> = Rc<RefCell<HashMap<GinKey, HnswEntry<B>>>>;

/// Cohesive process-local Tier-2 catalog of one engine core.
///
/// Every process-local map lives in this one value so a core owns a single
/// catalog cell rather than a dozen independently borrowed fields. The maps
/// keep their own interior cells, so two disjoint maps remain borrowable at
/// the same time and a long-running write never blocks notification state.
pub struct Tier2Catalog<B: KvClient = TiKvClient> {
  /// Listener sets and pending deliveries, keyed by session identifier.
  pub(crate) session_map: RefCell<HashMap<u64, SessionTier2>>,
  /// Compiled PL/pgSQL routines, keyed by `(tenant, database, FuncSigKey)`.
  pub(crate) func_map: RefCell<FuncMap>,
  /// Raw SQL definitions of compiled routines, keyed by
  /// `(tenant, database, canonical signature string)`.
  pub(crate) func_src_map: RefCell<FuncSrcMap>,
  /// Registered `LANGUAGE sql` routines, keyed by
  /// `(tenant, database, schema, name, arg_ty_li)`.
  pub(crate) sql_func_map: RefCell<SqlFuncMap>,
  /// Routine signature keys of one `(tenant, database)`, maintained on register
  /// and drop so name and list lookups never scan the whole registry.
  pub(crate) func_sig_index: RefCell<FuncSigIndexMap>,
  /// Memoized `pg_proc.prorettype` of PL function bodies, keyed by
  /// `(body digest, return shape)`.
  pub(crate) ret_oid_map: RefCell<RetOidMap>,
  /// Trigger descriptors of one table, keyed by logical table id.
  pub(crate) trigger_map: RefCell<HashMap<u64, Vec<TriggerMeta>>>,
  /// Object identifiers of persisted triggers, keyed by `(table_id, lower_name)`.
  pub(crate) trigger_id_map: RefCell<ObjectIdMap>,
  /// Row-security policies of one table.
  pub(crate) policy_map: RefCell<HashMap<u64, Vec<RlsPolicy>>>,
  /// Object identifiers of persisted policies, keyed by `(table_id, lower_name)`.
  pub(crate) policy_id_map: RefCell<ObjectIdMap>,
  /// Persisted `(schema_id, object_id)` of registered routines, keyed by
  /// `(tenant_id, db_id, sig_text)`.
  pub(crate) routine_meta_map: RefCell<RoutineMetaMap>,
  /// Creator `role_id` of registered routines, keyed by
  /// `(tenant_id, db_id, sig_text)`.
  pub(crate) routine_owner_map: RefCell<RoutineOwnerMap>,
  /// Declarative partition schemes keyed by
  /// `(tenant_id, db_id, lower-case parent table name)`.
  pub(crate) part_map: Rc<RefCell<PartMap>>,
  /// Sharded GIN indexes keyed by `(table_id, index_id)`.
  pub(crate) gin_map: Rc<RefCell<HashMap<GinKey, GinEntry>>>,
  /// KV-backed HNSW vector indexes keyed by `(table_id, index_id)`.
  pub(crate) hnsw_map: HnswMap<B>,
  /// Commit timestamp of the newest GIN mutation applied at commit.
  pub(crate) gin_applied_ts: Rc<Cell<u64>>,
}

impl<B: KvClient> Default for Tier2Catalog<B> {
  fn default() -> Self {
    Self {
      session_map: RefCell::new(HashMap::default()),
      func_map: RefCell::new(FuncMap::default()),
      func_src_map: RefCell::new(FuncSrcMap::default()),
      sql_func_map: RefCell::new(SqlFuncMap::default()),
      func_sig_index: RefCell::new(HashMap::default()),
      ret_oid_map: RefCell::new(HashMap::default()),
      trigger_map: RefCell::new(HashMap::default()),
      trigger_id_map: RefCell::new(ObjectIdMap::default()),
      policy_map: RefCell::new(HashMap::default()),
      policy_id_map: RefCell::new(ObjectIdMap::default()),
      routine_meta_map: RefCell::new(RoutineMetaMap::default()),
      routine_owner_map: RefCell::new(RoutineOwnerMap::default()),
      part_map: Rc::new(RefCell::new(PartMap::default())),
      gin_map: Rc::new(RefCell::new(HashMap::default())),
      hnsw_map: Rc::new(RefCell::new(HashMap::default())),
      gin_applied_ts: Rc::new(Cell::new(0)),
    }
  }
}

/// Process-local Tier-2 state owned by one engine core.
///
/// Field access transparently reaches [`Tier2Catalog`], so existing call sites
/// keep their borrow discipline while the core sees one cohesive catalog.
pub struct Tier2State<B: KvClient = TiKvClient> {
  /// Next session identifier handed to a new login.
  pub(crate) next_session: Cell<u64>,
  /// Whole process-local catalog of this core.
  catalog: Tier2Catalog<B>,
  /// Keeps the storage client parameter of the owning core.
  _client: PhantomData<B>,
}

impl<B: KvClient> Default for Tier2State<B> {
  fn default() -> Self {
    Self {
      next_session: Cell::new(0),
      catalog: Tier2Catalog::default(),
      _client: PhantomData,
    }
  }
}

impl<B: KvClient> Deref for Tier2State<B> {
  type Target = Tier2Catalog<B>;

  fn deref(&self) -> &Self::Target {
    &self.catalog
  }
}

impl<B: KvClient> DerefMut for Tier2State<B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.catalog
  }
}

/// One `(tenant, database, channel)` listener key.
pub(crate) type ListenKey = (TenantId, DatabaseId, Box<str>);
/// Registration-ordered listener list of one session.
pub(crate) type ListenSet = Vec<ListenKey>;

/// One staged GIN mutation applied after its SQL transaction commits.
pub(crate) enum GinOp {
  /// Index or replace the raw text of one indexed document.
  Upsert {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
    /// Indexed column values captured at statement time.
    text_li: Vec<(ColId, String)>,
  },
  /// Remove one document from every GIN index of a table.
  Delete {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
  },
}

/// Transaction-local GIN mutations discarded on rollback and applied on commit.
#[derive(Default)]
pub(crate) struct GinPending {
  /// Mutations in statement order.
  op_li: Vec<GinOp>,
  /// Savepoint name and operation length at creation.
  savepoint_li: Vec<(String, usize)>,
}

impl GinPending {
  /// Captures the indexed text of one row without touching the shared index.
  pub(crate) fn stage_upsert<B: KvClient>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) {
    let col_li = tier2.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    if !text_li.is_empty() {
      self.op_li.push(GinOp::Upsert {
        table_id,
        handle: handle.clone(),
        text_li,
      });
    }
  }

  /// Stages removal of one document handle from every GIN index of a table.
  pub(crate) fn stage_delete<B: KvClient>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
  ) {
    if tier2.has_gin(table_id) {
      self.op_li.push(GinOp::Delete {
        table_id,
        handle: handle.clone(),
      });
    }
  }

  /// Records a savepoint at the current mutation length.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations staged after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      let (_, len) = self.savepoint_li[idx].clone();
      self.op_li.truncate(len);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation is staged.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Drops every pending mutation without applying it.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation, leaving the buffer empty.
  pub(crate) fn take(&mut self) -> Vec<GinOp> {
    self.savepoint_li.clear();
    take(&mut self.op_li)
  }
}

/// Document-number context of one GIN write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GinWriteCtx {
  /// Tenant owning the document sequence.
  pub tenant_id: TenantId,
  /// Database owning the document sequence.
  pub db_id: DatabaseId,
  /// Coarse wall-clock refill hint for the adaptive allocator.
  ///
  /// Document ids are ordered by the TiKV CAS allocator, not by this value.
  pub now_ms: u64,
  /// Statement budget bounding the sequence refill and index writes.
  pub budget: TimeoutBudget,
}

/// Adapts the core auto-increment cache to the GIN document sequence.
pub(crate) struct GinDocAllocator<'a, B: KvClient = TiKvClient>(&'a AutoIdCache<B>);

impl<'a, B: KvClient> GinDocAllocator<'a, B> {
  /// Binds the adapter to one per-core cache.
  #[inline]
  pub(crate) fn new(cache: &'a AutoIdCache<B>) -> Self {
    Self(cache)
  }
}

impl<B: KvClient> GinDocAlloc for GinDocAllocator<'_, B> {
  async fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> GinResult<u64> {
    let cache = &self.0.0;
    GinDocAlloc::next_doc_id(cache, key, now_ms, budget).await
  }
}

/// Registered KV HNSW vector index runtime entry.
pub(crate) struct HnswEntry<B: KvClient = TiKvClient> {
  pub(crate) index: KvHnswIndex<B>,
  pub(crate) col_id: ColId,
  pub(crate) metric: VectorMetric,
  pub(crate) index_name: String,
}

/// Descriptor for registering a named Sharded GIN index.
pub(crate) struct GinSpec {
  /// Parent logical table identifier.
  pub table_id: u64,
  /// Index identifier.
  pub index_id: u64,
  /// Physical table identifier.
  pub phys_table_id: i64,
  /// Mode A isolation scope of the owning table.
  pub scope_id: Option<ScopeId>,
  /// Indexed column identifier.
  pub col_id: ColId,
  /// Tokenizer configuration.
  pub tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  pub expression: bool,
  /// Index name for `DROP INDEX`.
  pub index_name: String,
}

impl<B: KvClient> Tier2State<B> {
  /// Clones lightweight handle sharing partition schemes and GIN indexes for replication workers.
  pub fn clone_repl_handle(&self) -> Self {
    let catalog = &self.catalog;
    let cloned = Tier2Catalog::<B> {
      part_map: Rc::clone(&catalog.part_map),
      gin_map: Rc::clone(&catalog.gin_map),
      ..Tier2Catalog::default()
    };
    Self {
      next_session: Cell::new(0),
      catalog: cloned,
      _client: PhantomData,
    }
  }
}

/// Observation surface keeping the catalog invariants assertable from the
/// integration tests without widening the tier-2 catalog fields.
#[doc(hidden)]
impl<B: KvClient> Tier2State<B> {
  /// Whether `handle` shares the partition scheme and GIN map handles.
  pub fn shares_repl_map(&self, handle: &Self) -> bool {
    Rc::ptr_eq(&self.catalog.part_map, &handle.catalog.part_map)
      && Rc::ptr_eq(&self.catalog.gin_map, &handle.catalog.gin_map)
  }

  /// Combined entry count of two disjoint catalog maps read under
  /// simultaneous mutable borrows; a shared cell would panic here.
  pub fn disjoint_map_entry_cnt(&self) -> usize {
    let func_map = self.catalog.func_map.borrow_mut();
    let trigger_map = self.catalog.trigger_map.borrow_mut();
    let cnt = func_map.len().saturating_add(trigger_map.len());
    drop(func_map);
    drop(trigger_map);
    cnt
  }
}

/// Notification state of one session.
pub(crate) struct SessionTier2 {
  /// Channels this session listens on, scoped by `(tenant, database)`.
  pub(crate) listen: ListenSet,
  /// Notifications delivered but not yet consumed: `(pid, channel, payload)`.
  pub(crate) pending: Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Event-driven wake handle observed by the session's notification waiter.
  pub(crate) wake: Rc<Notify>,
}

impl Default for SessionTier2 {
  fn default() -> Self {
    Self {
      listen: Vec::new(),
      pending: Vec::new(),
      wake: Rc::new(Notify::new()),
    }
  }
}
