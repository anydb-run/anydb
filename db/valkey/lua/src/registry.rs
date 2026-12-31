//! Script cache and function library registry.

use core::{
  cell::{Cell, RefCell},
  hash::{BuildHasher, Hash, Hasher},
  str,
};
use std::{
  rc::{Rc, Weak},
  thread_local,
};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use size_lru::{ENTRY_OVERHEAD, Lhd};

pub(crate) use crate::script_store::hex_encode;
pub use crate::script_store::{ScriptStore, bind_args};
use crate::{
  Error, LuaHost, LuaProto, LuaValue, LuaVm, Result,
  active_call::ActiveCallState,
  checkpoint, invalidation,
  rt::Value,
  script_store::{array_value, seed_arg},
  vm::{call_once, value_internal},
};

/// Scripts one resource keeps in its bounded per-core `EVALSHA` cache.
const SCRIPT_CACHE_CAP: usize = 1024;

/// Cached compiled prototype paired with its original source bytes.
#[derive(Clone)]
pub(crate) struct CachedScript {
  pub(crate) proto: Rc<LuaProto>,
  pub(crate) src: Option<Rc<[u8]>>,
}

/// Hash-addressed prototype and source cache shared by connections of one resource.
pub(crate) type ScriptCache = Lhd<[u8; 20], CachedScript>;
pub(crate) const SLOT_COST: u32 = 1;
pub(crate) const CACHE_LIMIT: usize = SCRIPT_CACHE_CAP * (ENTRY_OVERHEAD + SLOT_COST) as usize;

/// Identity of one tenant database whose scripts are cached on this core.
pub(crate) type ResourceKey = (OrgId, DatabaseId);

/// Category of cached data invalidated across cores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InvalidateKind {
  /// Compiled script prototypes.
  Scripts,
  /// Per-core function library mirrors, carrying the committed directory version.
  Functions(u64),
  /// Per-core function mirrors must reload whatever version storage holds.
  FunctionReload,
}

/// One bounded prototype cache with its function library mirror.
pub(crate) struct ResourceCacheEntry {
  pub(crate) cache: ScriptCache,
  pub(crate) functions: FunctionRegistry,
  pub(crate) active: ActiveCallState,
}

impl ResourceCacheEntry {
  pub(crate) fn new() -> Self {
    Self {
      cache: ScriptCache::new(CACHE_LIMIT),
      functions: FunctionRegistry::new(),
      active: ActiveCallState::default(),
    }
  }

  pub(crate) fn empty() -> Self {
    Self::new()
  }

  pub(crate) fn invalidate(&mut self, kind: InvalidateKind) {
    match kind {
      InvalidateKind::Scripts => self.cache = ScriptCache::new(CACHE_LIMIT),
      InvalidateKind::Functions(version) => {
        // Keep the mirror for unchanged libraries, but require the next
        // function access to reconcile with the committed directory version
        // before running any callback.
        self.functions.mark_stale(version);
      }
      InvalidateKind::FunctionReload => self.functions.mark_dirty(),
    }
  }
}

/// Maps a resource to its per-core entry while the resource stays alive.
pub(crate) type ResourceCacheMap = HashMap<ResourceKey, Weak<RefCell<ResourceCacheEntry>>>;

/// Bounded prototype cache shared by connections of one resource on this core.
pub(crate) type ResourceCache = Rc<RefCell<ResourceCacheEntry>>;

thread_local! {
  /// Weak entries so a closed resource never pins its compiled scripts.
  pub(crate) static CORE_CACHE: RefCell<ResourceCacheMap> =
    RefCell::new(HashMap::new());
  /// Function libraries compiled on this core.
  static FUNCTION_COMPILE_CNT: Cell<u64> = const { Cell::new(0) };
}

/// Number of function libraries compiled on the current core.
///
/// Recovery tests use this counter to assert unchanged libraries are reused
/// instead of compiled again.
#[must_use]
pub fn function_compile_cnt() -> u64 {
  FUNCTION_COMPILE_CNT.with(Cell::get)
}

/// Number of temporary function-name allocations performed on this core.
#[must_use]
pub fn function_name_alloc_cnt() -> usize {
  FUNCTION_NAME_ALLOC_CNT.with(Cell::get)
}

/// Drains invalidations queued for a core without a receiver task.
pub(crate) fn drain_invalidations() {
  invalidation::drain_pending();
}

/// Publishes one invalidation without waiting for remote cores.
pub(crate) fn publish_invalidation_now(resource: ResourceKey, kind: InvalidateKind) {
  invalidation::publish_now(resource, kind);
}

/// Publishes one invalidation and waits until every owning core applied it.
pub(crate) async fn publish_invalidation(resource: ResourceKey, kind: InvalidateKind) {
  invalidation::publish_confirmed(resource, kind).await;
}

pub(crate) fn core_cache(key: ResourceKey) -> ResourceCache {
  let _ = invalidation::ensure_core();
  let (entry, created) = CORE_CACHE.with(|registry| {
    let mut registry = registry.borrow_mut();
    if let Some(entry) = registry.get(&key).and_then(|entry| entry.upgrade()) {
      return (entry, false);
    }
    registry.retain(|_, entry| entry.strong_count() > 0);
    let entry = Rc::new(RefCell::new(ResourceCacheEntry::new()));
    registry.insert(key, Rc::downgrade(&entry));
    (entry, true)
  });
  if created {
    invalidation::register_holder(key);
  }
  entry
}

pub(crate) fn detach_cache(resource: ResourceKey, entry: &ResourceCache) {
  if Rc::strong_count(entry) != 1 {
    return;
  }
  let target = Rc::as_ptr(entry);
  let removed = CORE_CACHE
    .try_with(|registry| {
      let Ok(mut registry) = registry.try_borrow_mut() else {
        return false;
      };
      let stale = registry
        .get(&resource)
        .is_some_and(|cached| cached.as_ptr() == target);
      if stale {
        registry.remove(&resource);
      }
      stale
    })
    .unwrap_or(false);
  if removed {
    invalidation::unregister_holder(resource);
  }
}

/// Return shape of one library load.
type LibraryLoad = (Vec<u8>, Vec<Registration>);

/// Shebang name and remaining library body.
type Shebang<'a> = (Vec<u8>, &'a [u8]);

/// One function registered by `redis.register_function`.
#[derive(Clone)]
pub(crate) struct Registration {
  pub name: Vec<u8>,
  pub flag_li: Vec<Vec<u8>>,
  pub callback: Value,
}

/// Pre-compiled function library ready to be installed into a [`FunctionRegistry`].
#[derive(Clone)]
pub struct CompiledLibrary {
  name: Vec<u8>,
  reg_li: Vec<Registration>,
  src: Rc<[u8]>,
}

impl CompiledLibrary {
  /// Library name parsed from the `#!` header.
  #[must_use]
  pub fn name(&self) -> &[u8] {
    &self.name
  }
}

/// Arguments of one `FCALL` invocation.
#[derive(Debug, Clone, Copy)]
pub struct FcallArgs<'a> {
  /// Declared keys.
  pub key_li: &'a [Vec<u8>],
  /// Command arguments.
  pub arg_li: &'a [Vec<u8>],
  /// Whether the caller used `FCALL_RO`.
  pub read_only: bool,
}

/// One function visible through `FUNCTION LIST`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionInfo {
  /// Owning library name.
  pub library: Vec<u8>,
  /// Function name.
  pub name: Vec<u8>,
  /// Declared flags.
  pub flag_li: Vec<Vec<u8>>,
}

#[derive(Clone)]
struct LibEntry {
  name: Vec<u8>,
  func_li: Vec<Registration>,
  src: Rc<[u8]>,
}

/// Owned function name whose hash and equality ignore ASCII case.
#[derive(Clone)]
struct FunctionName(Box<[u8]>);

thread_local! {
  /// Function names copied into the index on the current thread.
  static FUNCTION_NAME_ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

impl FunctionName {
  fn new(name: &[u8]) -> Self {
    FUNCTION_NAME_ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
    Self(name.into())
  }

  fn matches(&self, name: &[u8]) -> bool {
    self.0.eq_ignore_ascii_case(name)
  }
}

impl PartialEq for FunctionName {
  fn eq(&self, other: &Self) -> bool {
    self.0.eq_ignore_ascii_case(&other.0)
  }
}

impl Eq for FunctionName {}

impl Hash for FunctionName {
  fn hash<H: Hasher>(&self, state: &mut H) {
    hash_folded(self.0.as_ref(), state);
  }
}

/// Borrowed function name for allocation-free index lookups.
struct FunctionQuery<'a>(&'a [u8]);

impl PartialEq for FunctionQuery<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.0.eq_ignore_ascii_case(other.0)
  }
}

impl Eq for FunctionQuery<'_> {}

impl Hash for FunctionQuery<'_> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    hash_folded(self.0, state);
  }
}

/// Feeds one ASCII-case-folded function name to a hasher without allocating.
fn hash_folded<H: Hasher>(name: &[u8], state: &mut H) {
  const CHUNK: usize = 64;
  state.write_usize(name.len());
  let mut buf = [0u8; CHUNK];
  for chunk in name.chunks(CHUNK) {
    let len = chunk.len();
    for (dst, src) in buf[..len].iter_mut().zip(chunk) {
      *dst = src.to_ascii_lowercase();
    }
    state.write(&buf[..len]);
  }
}

/// Library registry backing `FUNCTION` and `FCALL`.
#[derive(Clone, Default)]
pub struct FunctionRegistry {
  lib_li: Vec<LibEntry>,
  /// Function name index pointing to `(library, function)` positions.
  func_index: HashMap<FunctionName, (usize, usize)>,
  pub(crate) version: Option<u64>,
  pub(crate) required_version: Option<u64>,
  pub(crate) reload_seq: u64,
  pub(crate) synced_reload_seq: u64,
}

impl FunctionRegistry {
  /// Builds an empty registry.
  #[must_use]
  pub fn new() -> Self {
    Self {
      lib_li: Vec::new(),
      func_index: HashMap::new(),
      version: None,
      required_version: None,
      reload_seq: 0,
      synced_reload_seq: 0,
    }
  }

  /// Last committed directory version loaded on this core.
  #[must_use]
  pub fn version(&self) -> Option<u64> {
    self.version
  }

  /// Installs one pre-compiled library, optionally replacing an existing one.
  pub fn install_compiled(&mut self, lib: CompiledLibrary, replace: bool) -> Result<()> {
    self.install_entries(
      &lib.name,
      lib.reg_li,
      lib.src,
      replace,
      TimeoutBudget::empty(),
    )
  }

  /// Reuses a previously compiled library from `existing` when its raw source matches.
  pub fn reuse_lib(&mut self, existing: &Self, name: &[u8], src: &[u8]) -> Result<bool> {
    let Some(found) = existing
      .lib_li
      .iter()
      .find(|lib| lib.name == name && lib.src.as_ref() == src)
    else {
      return Ok(false);
    };
    self.install_entries(
      name,
      found.func_li.clone(),
      Rc::clone(&found.src),
      false,
      TimeoutBudget::empty(),
    )?;
    Ok(true)
  }

  /// Stores the functions registered by one library load, optionally replacing it.
  fn install_entries(
    &mut self,
    name: &[u8],
    func_li: Vec<Registration>,
    src: Rc<[u8]>,
    replace: bool,
    timeout: TimeoutBudget,
  ) -> Result<()> {
    let existing = self.lib_li.iter().position(|lib| lib.name == name);
    if existing.is_some() && !replace {
      return Err(Error::Runtime("library already exists"));
    }
    // Validate every incoming name before publishing any mutation.
    let mut incoming = HashSet::with_capacity(func_li.len());
    for func in &func_li {
      checkpoint(timeout)?;
      if !incoming.insert(FunctionQuery(func.name.as_slice())) {
        return Err(Error::Runtime("function already exists"));
      }
      if let Some((lib_idx, _)) = self.index_slot(&func.name)
        && Some(lib_idx) != existing
      {
        return Err(Error::Runtime("function already exists"));
      }
    }
    drop(incoming);
    checkpoint(timeout)?;
    if let Some(idx) = existing {
      for func in &self.lib_li[idx].func_li {
        remove_index(&mut self.func_index, &func.name);
      }
    }
    let entry = LibEntry {
      name: name.to_vec(),
      func_li,
      src,
    };
    let lib_idx = if let Some(idx) = existing {
      self.lib_li[idx] = entry;
      idx
    } else {
      self.lib_li.push(entry);
      self.lib_li.len() - 1
    };
    for (func_idx, func) in self.lib_li[lib_idx].func_li.iter().enumerate() {
      self
        .func_index
        .insert(FunctionName::new(&func.name), (lib_idx, func_idx));
    }
    Ok(())
  }

  /// Names of every registered library, including one with no function.
  pub fn lib_name_li(&self) -> impl Iterator<Item = &[u8]> {
    self.lib_li.iter().map(|lib| lib.name.as_slice())
  }

  /// Visits every registered library whose name satisfies `match_lib`.
  ///
  /// The predicate runs before touching a library's functions or source, and
  /// `with_code` controls whether the raw source slice is exposed.
  pub fn visit_libraries<M, V>(&self, mut match_lib: M, with_code: bool, mut visit: V)
  where
    M: FnMut(&[u8]) -> bool,
    V: FnMut(&[u8], &mut dyn Iterator<Item = (&[u8], &[Vec<u8>])>, Option<&[u8]>),
  {
    for lib in &self.lib_li {
      if !match_lib(&lib.name) {
        continue;
      }
      let mut func_li = lib
        .func_li
        .iter()
        .map(|func| (func.name.as_slice(), func.flag_li.as_slice()));
      let source = if with_code {
        Some(lib.src.as_ref())
      } else {
        None
      };
      visit(&lib.name, &mut func_li, source);
    }
  }

  /// Deletes one library.
  pub fn delete(&mut self, name: &[u8]) -> Result<()> {
    let Some(at) = self.lib_li.iter().position(|lib| lib.name == name) else {
      return Err(Error::Runtime("library not found"));
    };
    for func in &self.lib_li[at].func_li {
      remove_index(&mut self.func_index, &func.name);
    }
    self.lib_li.remove(at);
    for slot in self.func_index.values_mut() {
      if slot.0 > at {
        slot.0 -= 1;
      }
    }
    Ok(())
  }

  /// Lists every registered function.
  #[must_use]
  pub fn list(&self) -> Vec<FunctionInfo> {
    let mut out = Vec::new();
    for lib in &self.lib_li {
      for func in &lib.func_li {
        out.push(FunctionInfo {
          library: lib.name.clone(),
          name: func.name.clone(),
          flag_li: func.flag_li.clone(),
        });
      }
    }
    out
  }

  /// Drops every library.
  pub fn flush(&mut self) {
    self.lib_li.clear();
    self.func_index.clear();
  }

  fn index_slot(&self, name: &[u8]) -> Option<(usize, usize)> {
    let hash = self.func_index.hasher().hash_one(FunctionQuery(name));
    self
      .func_index
      .raw_entry()
      .from_hash(hash, |key| key.matches(name))
      .map(|(_, slot)| *slot)
  }

  /// Returns whether a function with `name` exists (ASCII case-insensitive).
  #[must_use]
  pub fn contains_function(&self, name: &[u8]) -> bool {
    self.find(name).is_some()
  }

  fn find(&self, name: &[u8]) -> Option<&Registration> {
    let (lib_idx, func_idx) = self.index_slot(name)?;
    self.lib_li.get(lib_idx)?.func_li.get(func_idx)
  }
}

/// Removes one function name from the lookup index without allocating.
fn remove_index(index: &mut HashMap<FunctionName, (usize, usize)>, name: &[u8]) {
  let hash = index.hasher().hash_one(FunctionQuery(name));
  index
    .raw_entry_mut()
    .from_hash(hash, |key| key.matches(name))
    .and_replace_entry_with(|_, _| None);
}

impl<H: LuaHost> LuaVm<H> {
  /// Loads one function library and returns its registered count.
  pub async fn function_load(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    abort: &AbortToken,
  ) -> Result<usize> {
    let (_, cnt) = self.load_and_install(registry, src, false, abort).await?;
    Ok(cnt)
  }

  /// Compiles and evaluates one function library without mutating any registry.
  pub async fn compile_function(
    &mut self,
    src: &[u8],
    abort: &AbortToken,
  ) -> Result<CompiledLibrary> {
    FUNCTION_COMPILE_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
    let (name, reg_li) = self.load_library(src, abort).await?;
    Ok(CompiledLibrary {
      name,
      reg_li,
      src: Rc::from(src),
    })
  }

  /// Loads one function library, optionally replacing an existing one, and returns its name.
  pub async fn function_load_opt(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    replace: bool,
    abort: &AbortToken,
  ) -> Result<Vec<u8>> {
    let (name, _) = self.load_and_install(registry, src, replace, abort).await?;
    Ok(name)
  }

  async fn load_and_install(
    &mut self,
    registry: &mut FunctionRegistry,
    src: &[u8],
    replace: bool,
    abort: &AbortToken,
  ) -> Result<(Vec<u8>, usize)> {
    let (name, reg_li) = self.load_library(src, abort).await?;
    let cnt = reg_li.len();
    registry.install_entries(&name, reg_li, Rc::from(src), replace, self.timeout)?;
    Ok((name, cnt))
  }

  async fn load_library(&mut self, src: &[u8], abort: &AbortToken) -> Result<LibraryLoad> {
    checkpoint(self.timeout)?;
    let (name, body) = split_shebang(src)?;
    let _value = self.eval(body, abort).await?;
    let reg_li = self.take_registration();
    Ok((name, reg_li))
  }

  pub(crate) fn prepare_fcall(
    &mut self,
    registry: &FunctionRegistry,
    name: &[u8],
    call: FcallArgs<'_>,
  ) -> Result<(Value, Vec<Value>)> {
    let Some(func) = registry.find(name) else {
      return Err(Error::Runtime("function not found"));
    };
    if call.read_only && !func.flag_li.iter().any(|flag| flag == b"no-writes") {
      return Err(Error::Runtime(
        "Can not execute a script with write flag using *_ro command",
      ));
    }
    seed_arg(self, call.key_li, call.arg_li);
    let key_value = value_internal(&array_value(call.key_li));
    let arg_value = value_internal(&array_value(call.arg_li));
    Ok((func.callback.clone(), vec![key_value, arg_value]))
  }

  /// Runs one registered function.
  pub async fn fcall(
    &mut self,
    registry: &FunctionRegistry,
    name: &[u8],
    call: FcallArgs<'_>,
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let (callback, arg_li) = self.prepare_fcall(registry, name, call)?;
    call_once(self, callback, arg_li, abort).await
  }
}

fn split_shebang(src: &[u8]) -> Result<Shebang<'_>> {
  let line_end = src
    .iter()
    .position(|byte| *byte == b'\n')
    .unwrap_or(src.len());
  let first = src.get(..line_end).unwrap_or(&[]);
  let Some(meta) = first.strip_prefix(b"#!") else {
    return Err(Error::Runtime("missing library metadata"));
  };
  let text = str::from_utf8(meta).map_err(|_| Error::Runtime("invalid library metadata"))?;
  let mut name = None;
  for field in text.split_whitespace().skip(1) {
    if let Some(value) = field.strip_prefix("name=") {
      name = Some(value.as_bytes().to_vec());
    }
  }
  let name = name.ok_or(Error::Runtime("missing library name"))?;
  let body_start = (line_end + 1).min(src.len());
  Ok((name, src.get(body_start..).unwrap_or(&[])))
}
