//! Process-local Tier-2 state and its index bookkeeping types.

use core::{
  cell::{Ref, RefMut},
  hash::Hash,
  marker::PhantomData,
  ops::{Deref, DerefMut},
};

use anydb_spi_kv::KvStore;

use super::*;

/// Shared HNSW index map of one core.
type HnswMap<B> = Rc<RefCell<TableScopedMap<HnswEntry<B>>>>;

pub(super) fn remove_vec_entry<K: Eq + Hash, V: PartialEq>(
  map: &mut HashMap<K, Vec<V>>,
  key: K,
  val: &V,
) {
  if let Some(li) = map.get_mut(&key) {
    li.retain(|item| item != val);
    if li.is_empty() {
      map.remove(&key);
    }
  }
}

fn remove_set_entry<K: Eq + Hash>(map: &mut HashMap<K, HashSet<String>>, key: K, val: &str) {
  if let Some(set) = map.get_mut(&key) {
    set.remove(val);
    if set.is_empty() {
      map.remove(&key);
    }
  }
}

/// Persisted metadata and ownership of one routine signature.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RoutineAux {
  pub(crate) meta: Option<(SchemaId, u64)>,
  pub(crate) owner: Option<RoleId>,
}

/// Body of one registered routine.
pub(crate) enum RoutineKind {
  /// Compiled PL/pgSQL routine.
  Pl(CompiledFunction),
  /// Parsed `LANGUAGE sql` routine.
  Sql(SqlRoutine),
}

/// One registered routine together with its persisted metadata and source.
pub(crate) struct RoutineEntry {
  pub(crate) kind: RoutineKind,
  pub(crate) src: String,
  pub(crate) meta: Option<(SchemaId, u64)>,
  pub(crate) owner: Option<RoleId>,
}

impl RoutineEntry {
  /// Returns the PL/pgSQL body when this entry is a compiled routine.
  #[inline]
  pub(crate) fn pl(&self) -> Option<&CompiledFunction> {
    match &self.kind {
      RoutineKind::Pl(func) => Some(func),
      RoutineKind::Sql(_) => None,
    }
  }

  /// Returns the SQL body when this entry is a `LANGUAGE sql` routine.
  #[inline]
  pub(crate) fn sql(&self) -> Option<&SqlRoutine> {
    match &self.kind {
      RoutineKind::Sql(routine) => Some(routine),
      RoutineKind::Pl(_) => None,
    }
  }
}

/// Routine signature candidates keyed by `(org_id, db_id, name)`.
type RoutineNameIndex = HashMap<ScopeKey, Vec<FuncSigKey>>;
/// Routine signature texts keyed by `(org_id, db_id, schema_id)`.
type RoutineSchemaIndex = HashMap<(OrgId, DatabaseId, SchemaId), HashSet<String>>;

/// Cohesive per-core routine registry indexed by database, name, schema and signature.
#[derive(Default)]
pub(crate) struct RoutineCatalog {
  entries: HashMap<(OrgId, DatabaseId, FuncSigKey), RoutineEntry>,
  sig_index: HashMap<(OrgId, DatabaseId), Vec<FuncSigKey>>,
  name_index: RoutineNameIndex,
  schema_index: RoutineSchemaIndex,
  pending_by_db: HashMap<(OrgId, DatabaseId), HashSet<String>>,
  text_key_map: HashMap<ScopeKey, FuncSigKey>,
  pending_aux: HashMap<ScopeKey, RoutineAux>,
  pub(crate) epoch: u64,
}

impl RoutineCatalog {
  /// Returns the PL/pgSQL body registered under `key`, if any.
  pub(crate) fn get(&self, key: &(OrgId, DatabaseId, FuncSigKey)) -> Option<&CompiledFunction> {
    self.entries.get(key).and_then(RoutineEntry::pl)
  }

  /// Whether any routine body exists under `key`.
  pub(crate) fn contains_key(&self, key: &(OrgId, DatabaseId, FuncSigKey)) -> bool {
    self.entries.contains_key(key)
  }

  /// Signature keys registered for one `(org, database)` pair in insertion order.
  pub(crate) fn sig_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<FuncSigKey> {
    self
      .sig_index
      .get(&(org_id, db_id))
      .cloned()
      .unwrap_or_default()
  }

  /// Candidate signature keys matching one normalized routine name.
  pub(crate) fn candidate_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Vec<FuncSigKey> {
    self
      .name_index
      .get(&(org_id, db_id, name.to_owned()))
      .cloned()
      .unwrap_or_default()
  }

  /// Looks up one entry by its database and signature key.
  pub(crate) fn entry(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &FuncSigKey,
  ) -> Option<&RoutineEntry> {
    self.entries.get(&(org_id, db_id, key.clone()))
  }

  /// Records one signature in the per-database and per-name candidate indexes.
  fn note_sig(&mut self, org_id: OrgId, db_id: DatabaseId, key: &FuncSigKey) {
    let sig_li = self.sig_index.entry((org_id, db_id)).or_default();
    if !sig_li.contains(key) {
      sig_li.push(key.clone());
    }
    let by_name = self
      .name_index
      .entry((org_id, db_id, key.name.clone()))
      .or_default();
    if !by_name.contains(key) {
      by_name.push(key.clone());
    }
  }

  /// Drops one signature from the per-database and per-name candidate indexes.
  fn drop_sig(&mut self, org_id: OrgId, db_id: DatabaseId, key: &FuncSigKey) {
    remove_vec_entry(&mut self.sig_index, (org_id, db_id), key);
    remove_vec_entry(&mut self.name_index, (org_id, db_id, key.name.clone()), key);
  }

  fn note_schema_sig(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    sig_text: String,
  ) {
    self
      .schema_index
      .entry((org_id, db_id, schema_id))
      .or_default()
      .insert(sig_text);
  }

  fn drop_schema_sig(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    sig_text: &str,
  ) {
    remove_set_entry(&mut self.schema_index, (org_id, db_id, schema_id), sig_text);
  }

  fn drop_pending_sig(&mut self, org_id: OrgId, db_id: DatabaseId, sig_text: &str) {
    remove_set_entry(&mut self.pending_by_db, (org_id, db_id), sig_text);
  }

  /// Inserts or replaces one routine body while preserving its metadata.
  pub(crate) fn put(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: FuncSigKey,
    kind: RoutineKind,
    src: String,
  ) {
    self.epoch = self.epoch.wrapping_add(1);
    let sig_text = key.sig_text();
    let aux = match self.entries.get(&(org_id, db_id, key.clone())) {
      Some(entry) => RoutineAux {
        meta: entry.meta,
        owner: entry.owner,
      },
      None => {
        let aux = self
          .pending_aux
          .remove(&(org_id, db_id, sig_text.clone()))
          .unwrap_or_default();
        self.drop_pending_sig(org_id, db_id, &sig_text);
        aux
      }
    };
    self.note_sig(org_id, db_id, &key);
    self
      .text_key_map
      .insert((org_id, db_id, sig_text), key.clone());
    self.entries.insert(
      (org_id, db_id, key),
      RoutineEntry {
        kind,
        src,
        meta: aux.meta,
        owner: aux.owner,
      },
    );
  }

  /// Removes one routine and every indexed metadata record of its signature.
  pub(crate) fn remove(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &FuncSigKey,
  ) -> Option<RoutineEntry> {
    self.epoch = self.epoch.wrapping_add(1);
    let sig_text = key.sig_text();
    self.text_key_map.remove(&(org_id, db_id, sig_text.clone()));
    if let Some(aux) = self.pending_aux.remove(&(org_id, db_id, sig_text.clone())) {
      self.drop_pending_sig(org_id, db_id, &sig_text);
      if let Some((sid, _)) = aux.meta {
        self.drop_schema_sig(org_id, db_id, sid, &sig_text);
      }
    }
    self.drop_sig(org_id, db_id, key);
    let removed = self.entries.remove(&(org_id, db_id, key.clone()))?;
    if let Some((sid, _)) = removed.meta {
      self.drop_schema_sig(org_id, db_id, sid, &sig_text);
    }
    Some(removed)
  }

  /// Removes one routine matched by its canonical signature text.
  pub(crate) fn remove_by_text(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoutineEntry> {
    let key = self
      .text_key_map
      .get(&(org_id, db_id, sig_text.to_owned()))
      .cloned()?;
    self.remove(org_id, db_id, &key)
  }

  /// Records persisted `(schema_id, object_id)` metadata for a signature.
  pub(crate) fn record_meta(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self.epoch = self.epoch.wrapping_add(1);
    let scope = (org_id, db_id, sig_text.to_owned());
    let prev_sid = if let Some(key) = self.text_key_map.get(&scope).cloned() {
      let Some(entry) = self.entries.get_mut(&(org_id, db_id, key)) else {
        return;
      };
      let old = entry.meta.map(|(sid, _)| sid);
      entry.meta = Some((schema_id, object_id));
      old
    } else {
      self
        .pending_by_db
        .entry((org_id, db_id))
        .or_default()
        .insert(sig_text.to_owned());
      let aux = self.pending_aux.entry(scope).or_default();
      let old = aux.meta.map(|(sid, _)| sid);
      aux.meta = Some((schema_id, object_id));
      old
    };
    if let Some(old_sid) = prev_sid
      && old_sid != schema_id
    {
      self.drop_schema_sig(org_id, db_id, old_sid, sig_text);
    }
    self.note_schema_sig(org_id, db_id, schema_id, sig_text.to_owned());
  }

  /// Returns the persisted `(schema_id, object_id)` metadata of a signature.
  pub(crate) fn meta_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = (org_id, db_id, sig_text.to_owned());
    if let Some(key) = self.text_key_map.get(&scope) {
      return self
        .entries
        .get(&(org_id, db_id, key.clone()))
        .and_then(|entry| entry.meta);
    }
    self.pending_aux.get(&scope).and_then(|aux| aux.meta)
  }

  /// Removes and returns the persisted metadata of a signature.
  pub(crate) fn take_meta(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = (org_id, db_id, sig_text.to_owned());
    let taken = if let Some(key) = self.text_key_map.get(&scope).cloned() {
      self
        .entries
        .get_mut(&(org_id, db_id, key))
        .and_then(|entry| entry.meta.take())
    } else {
      self
        .pending_aux
        .get_mut(&scope)
        .and_then(|aux| aux.meta.take())
    };
    if let Some((sid, _)) = taken {
      self.drop_schema_sig(org_id, db_id, sid, sig_text);
    }
    taken
  }

  /// Lists `(sig_text, schema_id, object_id)` metadata entries of one schema.
  pub(crate) fn meta_li_for_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, SchemaId, u64)> {
    let Some(sig_set) = self.schema_index.get(&(org_id, db_id, schema_id)) else {
      return Vec::new();
    };
    let mut out = Vec::with_capacity(sig_set.len());
    for sig_text in sig_set {
      if let Some((sid, oid)) = self.meta_of(org_id, db_id, sig_text)
        && sid == schema_id
      {
        out.push((sig_text.clone(), sid, oid));
      }
    }
    out
  }

  /// Records creator ownership metadata for a signature.
  pub(crate) fn record_owner(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    owner_role_id: RoleId,
  ) {
    self.epoch = self.epoch.wrapping_add(1);
    let scope = (org_id, db_id, sig_text.to_owned());
    let Some(key) = self.text_key_map.get(&scope).cloned() else {
      self
        .pending_by_db
        .entry((org_id, db_id))
        .or_default()
        .insert(sig_text.to_owned());
      self.pending_aux.entry(scope).or_default().owner = Some(owner_role_id);
      return;
    };
    if let Some(entry) = self.entries.get_mut(&(org_id, db_id, key)) {
      entry.owner = Some(owner_role_id);
    }
  }

  /// Returns the creator owner of a registered signature.
  pub(crate) fn owner_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoleId> {
    let scope = (org_id, db_id, sig_text.to_owned());
    if let Some(key) = self.text_key_map.get(&scope) {
      return self
        .entries
        .get(&(org_id, db_id, key.clone()))
        .and_then(|entry| entry.owner);
    }
    self.pending_aux.get(&scope).and_then(|aux| aux.owner)
  }

  /// Returns the source text of a registered signature.
  pub(crate) fn src_of(&self, org_id: OrgId, db_id: DatabaseId, sig_text: &str) -> Option<String> {
    let key = self
      .text_key_map
      .get(&(org_id, db_id, sig_text.to_owned()))?;
    self
      .entries
      .get(&(org_id, db_id, key.clone()))
      .map(|entry| entry.src.clone())
  }

  /// Drops every routine, signature and metadata record of one database.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.epoch = self.epoch.wrapping_add(1);
    if let Some(sig_li) = self.sig_index.remove(&(org_id, db_id)) {
      for key in sig_li {
        let sig_text = key.sig_text();
        self.name_index.remove(&(org_id, db_id, key.name.clone()));
        self.text_key_map.remove(&(org_id, db_id, sig_text.clone()));
        if let Some(entry) = self.entries.remove(&(org_id, db_id, key))
          && let Some((sid, _)) = entry.meta
        {
          self.drop_schema_sig(org_id, db_id, sid, &sig_text);
        }
      }
    }
    if let Some(pending_li) = self.pending_by_db.remove(&(org_id, db_id)) {
      for sig_text in pending_li {
        self.text_key_map.remove(&(org_id, db_id, sig_text.clone()));
        if let Some(aux) = self.pending_aux.remove(&(org_id, db_id, sig_text.clone()))
          && let Some((sid, _)) = aux.meta
        {
          self.drop_schema_sig(org_id, db_id, sid, &sig_text);
        }
      }
    }
  }

  /// Drops every routine whose persisted object metadata belongs to `schema_id`.
  pub(crate) fn evict_schema(&mut self, org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId) {
    self.epoch = self.epoch.wrapping_add(1);
    let Some(sig_set) = self.schema_index.remove(&(org_id, db_id, schema_id)) else {
      return;
    };
    for sig_text in sig_set {
      let _ = self.remove_by_text(org_id, db_id, &sig_text);
      if self
        .pending_aux
        .remove(&(org_id, db_id, sig_text.clone()))
        .is_some()
      {
        self.drop_pending_sig(org_id, db_id, &sig_text);
      }
    }
  }
}

/// Shared view of the unified routine catalog.
pub(crate) struct RoutineView {
  inner: Rc<RefCell<RoutineCatalog>>,
}

impl Default for RoutineView {
  fn default() -> Self {
    Self {
      inner: Rc::new(RefCell::new(RoutineCatalog::default())),
    }
  }
}

impl RoutineView {
  /// Borrows the shared routine catalog immutably.
  #[inline]
  pub(crate) fn borrow(&self) -> Ref<'_, RoutineCatalog> {
    self.inner.borrow()
  }

  /// Borrows the shared routine catalog mutably.
  #[inline]
  pub(crate) fn borrow_mut(&self) -> RefMut<'_, RoutineCatalog> {
    self.inner.borrow_mut()
  }
}

/// Table-indexed `(table_id, index_id) -> V` map avoiding full-catalog table scans.
#[derive(Clone)]
pub(crate) struct TableScopedMap<V> {
  entries: HashMap<GinKey, V>,
  by_table: HashMap<u64, Vec<u64>>,
}

impl<V> Default for TableScopedMap<V> {
  fn default() -> Self {
    Self {
      entries: HashMap::default(),
      by_table: HashMap::default(),
    }
  }
}

impl<V> TableScopedMap<V> {
  pub(crate) fn len(&self) -> usize {
    self.entries.len()
  }

  pub(crate) fn get(&self, key: &GinKey) -> Option<&V> {
    self.entries.get(key)
  }

  pub(crate) fn has_table(&self, table_id: u64) -> bool {
    self.by_table.contains_key(&table_id)
  }

  pub(crate) fn iter(&self) -> impl Iterator<Item = (&GinKey, &V)> {
    self.entries.iter()
  }

  pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (&GinKey, &mut V)> {
    self.entries.iter_mut()
  }

  pub(crate) fn keys(&self) -> impl Iterator<Item = &GinKey> {
    self.entries.keys()
  }

  pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
    self.entries.values()
  }

  pub(crate) fn insert(&mut self, key: GinKey, val: V) -> Option<V> {
    let prev = self.entries.insert(key, val);
    if prev.is_none() {
      self.by_table.entry(key.0).or_default().push(key.1);
    }
    prev
  }

  pub(crate) fn remove(&mut self, key: &GinKey) -> Option<V> {
    let removed = self.entries.remove(key)?;
    remove_vec_entry(&mut self.by_table, key.0, &key.1);
    Some(removed)
  }

  pub(crate) fn table_iter(&self, table_id: u64) -> impl Iterator<Item = (&u64, &V)> {
    self
      .by_table
      .get(&table_id)
      .into_iter()
      .flat_map(move |keys| {
        keys
          .iter()
          .filter_map(move |sub| self.entries.get(&(table_id, *sub)).map(|v| (sub, v)))
      })
  }

  pub(crate) fn remove_table(&mut self, table_id: u64) -> Vec<V> {
    let Some(keys) = self.by_table.remove(&table_id) else {
      return Vec::new();
    };
    keys
      .into_iter()
      .filter_map(|sub| self.entries.remove(&(table_id, sub)))
      .collect()
  }

  pub(crate) fn retain_table<F: FnMut(&u64, &mut V) -> bool>(
    &mut self,
    table_id: u64,
    mut keep: F,
  ) -> bool {
    let Some(keys) = self.by_table.get_mut(&table_id) else {
      return false;
    };
    let before = keys.len();
    keys.retain(|sub| {
      let ok = self
        .entries
        .get_mut(&(table_id, *sub))
        .is_some_and(|v| keep(sub, v));
      if !ok {
        self.entries.remove(&(table_id, *sub));
      }
      ok
    });
    let changed = keys.len() != before;
    if keys.is_empty() {
      self.by_table.remove(&table_id);
    }
    changed
  }

  pub(crate) fn retain<F: FnMut(&GinKey, &mut V) -> bool>(&mut self, mut keep: F) {
    let by_table = &mut self.by_table;
    self.entries.retain(|k, v| {
      let ok = keep(k, v);
      if !ok {
        remove_vec_entry(by_table, k.0, &k.1);
      }
      ok
    });
  }
}

/// Cohesive process-local Tier-2 catalog of one engine core.
///
/// Every process-local map lives in this one value so a core owns a single
/// catalog cell rather than a dozen independently borrowed fields. The maps
/// keep their own interior cells, so two disjoint maps remain borrowable at
/// the same time and a long-running write never blocks notification state.
/// Listener sets and pending deliveries, keyed by session identifier.
pub struct Tier2Catalog<B: KvStore> {
  /// Listener sets and pending deliveries, keyed by session identifier.
  pub(crate) session_map: RefCell<HashMap<u64, SessionTier2>>,
  /// Reverse index `(org, db, channel) -> subscribed session IDs` (`GV8_10`).
  pub(crate) listen_index:
    RefCell<HashMap<(OrgId, DatabaseId, LocalHipStr<'static>), HashSet<u64>>>,
  /// Unified routine catalog storing both PL/pgSQL and SQL routines.
  pub(crate) func_map: RoutineView,
  /// Memoized `pg_proc.prorettype` of PL function bodies, keyed by
  /// `(body digest, return shape)`.
  pub(crate) ret_oid_map: RefCell<RetOidMap>,
  /// Compiled trigger dispatch sets of one table, keyed by logical table id.
  pub(crate) trigger_map: RefCell<HashMap<u64, Rc<TriggerSet>>>,
  /// Row-security policies of one table.
  pub(crate) policy_map: RefCell<HashMap<u64, Vec<RlsPolicy>>>,
  /// Object identifiers of persisted policies, keyed by `(table_id, name)`.
  pub(crate) policy_id_map: RefCell<super::policy::IndexedObjectIdMap>,
  /// Declarative partition schemes keyed by
  /// `(org_id, db_id, parent_table_id)`.
  pub(crate) part_map: Rc<RefCell<super::partition::IndexedPartMap>>,
  /// Monotonic generation bumped on any partition scheme mutation.
  pub(crate) part_epoch: Rc<Cell<u64>>,
  /// Sharded GIN indexes keyed by `(table_id, index_id)`.
  pub(crate) gin_map: Rc<RefCell<TableScopedMap<GinEntry>>>,
  /// Write-only GIN indexes maintained by DML during online backfill.
  pub(crate) gin_backfill_map: Rc<RefCell<TableScopedMap<GinEntry>>>,
  /// KV-backed HNSW vector indexes keyed by `(table_id, index_id)`.
  pub(crate) hnsw_map: HnswMap<B>,
  /// Commit timestamp of the newest GIN mutation applied at commit.
  pub(crate) gin_applied_ts: Rc<Cell<u64>>,
}

impl<B: KvStore + Clone + 'static> Default for Tier2Catalog<B> {
  fn default() -> Self {
    Self {
      session_map: RefCell::new(HashMap::default()),
      listen_index: RefCell::new(HashMap::default()),
      func_map: RoutineView::default(),
      ret_oid_map: RefCell::new(None),
      trigger_map: RefCell::new(HashMap::default()),
      policy_map: RefCell::new(HashMap::default()),
      policy_id_map: RefCell::new(super::policy::IndexedObjectIdMap::default()),
      part_map: Rc::new(RefCell::new(super::partition::IndexedPartMap::default())),
      part_epoch: Rc::new(Cell::new(0)),
      gin_map: Rc::new(RefCell::new(TableScopedMap::default())),
      gin_backfill_map: Rc::new(RefCell::new(TableScopedMap::default())),
      hnsw_map: Rc::new(RefCell::new(TableScopedMap::default())),
      gin_applied_ts: Rc::new(Cell::new(0)),
    }
  }
}

/// Process-local Tier-2 state owned by one engine core.
///
/// Field access transparently reaches [`Tier2Catalog`], so existing call sites
/// keep their borrow discipline while the core sees one cohesive catalog.
pub struct Tier2State<B: KvStore> {
  /// Next session identifier handed to a new login.
  pub(crate) next_session: Cell<u64>,
  /// Whole process-local catalog of this core.
  catalog: Tier2Catalog<B>,
  /// Keeps the storage client parameter of the owning core.
  _client: PhantomData<B>,
}

impl<B: KvStore + Clone + 'static> Default for Tier2State<B> {
  fn default() -> Self {
    Self {
      next_session: Cell::new(0),
      catalog: Tier2Catalog::default(),
      _client: PhantomData,
    }
  }
}

impl<B: KvStore + Clone + 'static> Deref for Tier2State<B> {
  type Target = Tier2Catalog<B>;

  fn deref(&self) -> &Self::Target {
    &self.catalog
  }
}

impl<B: KvStore + Clone + 'static> DerefMut for Tier2State<B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.catalog
  }
}

/// One `(org, database, channel)` listener key.
pub(crate) type ListenKey = (OrgId, DatabaseId, Box<str>);
/// Registration-ordered listener list of one session.
pub(crate) type ListenSet = Vec<ListenKey>;

/// Registered KV HNSW vector index runtime entry.
pub(crate) struct HnswEntry<B: KvStore> {
  pub(crate) index: Rc<hio_sync::Mutex<KvHnswIndex<HnswGraphConn<B>>>>,
  /// Lock-free shared handle used by the ANN query path and usage reporting.
  pub(crate) query: Rc<KvHnswQuery<HnswGraphConn<B>>>,
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) phys_table_id: i64,
  pub(crate) col_id: ColId,
  pub(crate) metric: VectorMetric,
  /// Graph degree `m`.
  pub(crate) m: usize,
  /// Construction beam `ef_construction`.
  pub(crate) ef_construction: usize,
  pub(crate) index_name: String,
  /// Whether this index finished backfill and is visible to queries/snapshots.
  pub(crate) public: bool,
}

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Monotonic `(routine_epoch, partition_epoch)` pair governing derived sysview snapshots.
  #[inline]
  pub(crate) fn sysview_epoch(&self) -> (u64, u64) {
    (self.func_map.borrow().epoch, self.part_epoch.get())
  }

  /// Advances the partition scheme epoch on mutation.
  #[inline]
  pub(crate) fn bump_part_epoch(&self) {
    self.part_epoch.set(self.part_epoch.get().wrapping_add(1));
  }

  /// Clones lightweight handle sharing partition schemes and GIN indexes for replication workers.
  pub fn clone_repl_handle(&self) -> Self {
    let catalog = &self.catalog;
    let cloned = Tier2Catalog::<B> {
      part_map: Rc::clone(&catalog.part_map),
      part_epoch: Rc::clone(&catalog.part_epoch),
      gin_map: Rc::clone(&catalog.gin_map),
      gin_backfill_map: Rc::clone(&catalog.gin_backfill_map),
      ..Tier2Catalog::default()
    };
    Self {
      next_session: Cell::new(0),
      catalog: cloned,
      _client: PhantomData,
    }
  }
}

/// Notification state of one session.
pub(crate) struct SessionTier2 {
  /// Channels this session listens on in registration order, scoped by `(org, database)`.
  pub(crate) listen: ListenSet,
  /// Exact membership set for O(1) duplicate checks on `LISTEN` (`GV8_10`).
  pub(crate) listen_set: HashSet<ListenKey>,
  /// Notifications delivered but not yet consumed: `(pid, channel, payload)`.
  pub(crate) pending: Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Total byte footprint currently buffered inside `pending`.
  pub(crate) pending_bytes: usize,
  /// Whether `pending` hit the hard queue budget and dropped overflow entries.
  pub(crate) pending_overflow: bool,
  /// Event-driven wake handle observed by the session's notification waiter.
  pub(crate) wake: Rc<Notify>,
}

impl Default for SessionTier2 {
  fn default() -> Self {
    Self {
      listen: Vec::new(),
      listen_set: HashSet::default(),
      pending: Vec::new(),
      pending_bytes: 0,
      pending_overflow: false,
      wake: Rc::new(Notify::new()),
    }
  }
}
