//! Resource-scoped script cache over the shared per-core resource directory.

use core::{cell::RefCell, mem};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, crypto::sha1};
use hio_sync::AbortToken;

use crate::{
  Error, LuaHost, LuaProto, LuaTable, LuaValue, LuaVm, Result, compile_source,
  compile_with_timeout,
  registry::{
    CACHE_LIMIT, CORE_CACHE, CachedScript, InvalidateKind, ResourceCache, ResourceCacheEntry,
    ResourceKey, SLOT_COST, ScriptCache, core_cache, detach_cache, drain_invalidations,
    publish_invalidation, publish_invalidation_now,
  },
};

/// Digest and prototype returned by one compiled script.
type CompiledScript = ([u8; 20], Rc<LuaProto>);

/// Prototype and raw digest prepared for `EVAL`.
type PreparedEval = (Rc<LuaProto>, [u8; 20]);

/// SHA-1 addressed `EVAL`/`EVALSHA` script cache.
///
/// A resource cache lives on one core and is shared by every connection of
/// that `(org, database)`. It evicts a cold prototype once the fixed capacity
/// is reached, so a peer can never grow it without bound. Only the immutable
/// compiled prototype is shared; arguments, permissions, transactions and VM
/// globals are rebuilt for each execution.
#[derive(Clone)]
pub struct ScriptStore {
  pub(crate) entry: ResourceCache,
  pub(crate) resource: Option<ResourceKey>,
}

impl Default for ScriptStore {
  fn default() -> Self {
    Self::new()
  }
}

impl ScriptStore {
  /// Builds an empty cache private to this handle until it binds a resource.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: Rc::new(RefCell::new(ResourceCacheEntry::empty())),
      resource: None,
    }
  }

  /// Returns the per-core cache shared by every connection of one resource.
  #[must_use]
  pub fn for_resource(org: OrgId, database: DatabaseId) -> Self {
    let resource = (org, database);
    Self {
      entry: core_cache(resource),
      resource: Some(resource),
    }
  }

  /// Switches this handle to the shared cache of one resource on this core.
  pub fn bind_resource(&mut self, org: OrgId, database: DatabaseId) {
    let resource = (org, database);
    if self.resource == Some(resource) {
      return;
    }
    let previous = self.resource.replace(resource);
    let replacement = core_cache(resource);
    let detached = mem::replace(&mut self.entry, replacement);
    if let Some(previous) = previous {
      detach_cache(previous, &detached);
    }
  }

  /// Number of live resource cache entries on this core.
  #[must_use]
  pub fn resource_count() -> usize {
    CORE_CACHE.with(|registry| registry.borrow().len())
  }

  /// Renders the SHA-1 of one script body as lowercase hex.
  #[must_use]
  pub fn sha1hex(src: &[u8]) -> Box<[u8]> {
    hex_encode(&sha1(src))
  }

  /// Returns the raw SHA-1 digest of one script body.
  #[must_use]
  pub fn digest(src: &[u8]) -> [u8; 20] {
    sha1(src)
  }

  /// Renders one raw SHA-1 digest as lowercase hexadecimal bytes.
  #[must_use]
  pub fn digest_hex(digest: &[u8; 20]) -> Box<[u8]> {
    hex_encode(digest)
  }

  /// Decodes one hexadecimal SHA-1 digest.
  #[must_use]
  pub fn digest_from_hex(raw: &[u8]) -> Option<[u8; 20]> {
    hex_digest(raw)
  }

  /// Compiles one script body without touching the cache.
  ///
  /// Persisting the digest first and installing the prototype only after the
  /// write commits keeps a failed load from leaving a dirty cache entry.
  pub fn compile(src: &[u8]) -> Result<CompiledScript> {
    Ok((sha1(src), compile_source(src)?))
  }

  /// Compiles and caches one script body.
  pub fn load(&mut self, src: &[u8]) -> Result<[u8; 20]> {
    let (digest, proto) = Self::compile(src)?;
    self.insert_digest_with_source(&digest, proto, src);
    Ok(digest)
  }

  /// Caches one already compiled script.
  pub fn insert(&mut self, src: &[u8], proto: Rc<LuaProto>) -> [u8; 20] {
    let digest = sha1(src);
    self.insert_digest_with_source(&digest, proto, src);
    digest
  }

  /// Caches one prototype under an already computed digest.
  pub fn insert_digest(&mut self, digest: &[u8; 20], proto: Rc<LuaProto>) {
    self.cache_script(digest, proto, None);
  }

  /// Caches one prototype together with its original source bytes.
  pub fn insert_digest_with_source(&mut self, digest: &[u8; 20], proto: Rc<LuaProto>, src: &[u8]) {
    self.cache_script(digest, proto, Some(Rc::from(src)));
  }

  fn cache_script(&mut self, digest: &[u8; 20], proto: Rc<LuaProto>, src: Option<Rc<[u8]>>) {
    if self.resource.is_some() {
      drain_invalidations();
    }
    let mut entry = self.entry.borrow_mut();
    entry
      .cache
      .set(*digest, CachedScript { proto, src }, SLOT_COST);
  }

  /// Whether one raw digest is cached.
  ///
  /// Callers hold the digest already, so this avoids a hex round trip and the
  /// unchecked first-slot read of the batch `exists` form.
  #[must_use]
  pub fn contains_digest(&self, digest: &[u8; 20]) -> bool {
    if self.resource.is_some() {
      drain_invalidations();
    }
    let entry = self.entry.borrow();
    entry.cache.peek(digest).is_some()
  }

  /// Reports which hex digests are cached.
  #[must_use]
  pub fn exists(&self, digest_li: &[&[u8]]) -> Vec<bool> {
    if self.resource.is_some() {
      drain_invalidations();
    }
    let entry = self.entry.borrow();
    digest_li
      .iter()
      .map(|digest| hex_digest(digest).is_some_and(|digest| entry.cache.peek(&digest).is_some()))
      .collect()
  }

  /// Returns one cached prototype or `NOSCRIPT`.
  pub fn find(&self, digest: &[u8]) -> Result<Rc<LuaProto>> {
    let digest = hex_digest(digest).ok_or(Error::NoScript)?;
    self.find_digest(&digest)
  }

  /// Returns one cached prototype by raw digest or `NOSCRIPT`.
  pub fn find_digest(&self, digest: &[u8; 20]) -> Result<Rc<LuaProto>> {
    if self.resource.is_some() {
      drain_invalidations();
    }
    let mut entry = self.entry.borrow_mut();
    entry
      .cache
      .get(digest)
      .map(|cached| Rc::clone(&cached.proto))
      .ok_or(Error::NoScript)
  }

  /// Returns the cached source bytes for one hex digest or `NOSCRIPT`.
  pub fn find_source(&self, digest: &[u8]) -> Result<Rc<[u8]>> {
    let digest = hex_digest(digest).ok_or(Error::NoScript)?;
    self.find_source_digest(&digest)
  }

  /// Returns the cached source bytes for one raw digest or `NOSCRIPT`.
  pub fn find_source_digest(&self, digest: &[u8; 20]) -> Result<Rc<[u8]>> {
    if self.resource.is_some() {
      drain_invalidations();
    }
    let mut entry = self.entry.borrow_mut();
    entry
      .cache
      .get(digest)
      .and_then(|cached| cached.src.as_ref().map(Rc::clone))
      .ok_or(Error::NoScript)
  }

  /// Drops every cached script.
  pub fn flush(&mut self) {
    self.clear_scripts();
    if let Some(resource) = self.resource {
      publish_invalidation_now(resource, InvalidateKind::Scripts);
    }
  }

  /// Drops every cached script and waits until every owning core applied it.
  pub async fn flush_confirmed(&mut self) {
    self.clear_scripts();
    if let Some(resource) = self.resource {
      publish_invalidation(resource, InvalidateKind::Scripts).await;
    }
  }

  fn clear_scripts(&mut self) {
    let mut entry = self.entry.borrow_mut();
    entry.cache = ScriptCache::new(CACHE_LIMIT);
  }

  /// Compiles and caches one source chunk, seeds `KEYS`/`ARGV` and returns
  /// the prepared prototype.
  ///
  /// This stays synchronous so the caller can drop every `ScriptStore` borrow
  /// before awaiting the script: only the returned prototype is held across
  /// the await point, never the shared cache.
  pub fn prepare_eval<H: LuaHost>(
    &mut self,
    vm: &mut LuaVm<H>,
    src: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
  ) -> Result<Rc<LuaProto>> {
    let (proto, _) = self.prepare_eval_with_digest(vm, src, key_li, arg_li)?;
    Ok(proto)
  }

  fn prepare_eval_with_digest<H: LuaHost>(
    &mut self,
    vm: &mut LuaVm<H>,
    src: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
  ) -> Result<PreparedEval> {
    let proto = compile_with_timeout(src, vm.timeout)?;
    seed_arg(vm, key_li, arg_li);
    let digest = self.insert(src, Rc::clone(&proto));
    Ok((proto, digest))
  }

  /// Looks up one cached chunk, seeds `KEYS`/`ARGV` and returns the prepared
  /// prototype without borrowing the cache across the await point.
  pub fn prepare_evalsha<H: LuaHost>(
    &self,
    vm: &mut LuaVm<H>,
    digest: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
  ) -> Result<Rc<LuaProto>> {
    let proto = self.find(digest)?;
    seed_arg(vm, key_li, arg_li);
    Ok(proto)
  }

  /// Compiles, caches and executes one script.
  pub async fn eval<H: LuaHost>(
    &mut self,
    vm: &mut LuaVm<H>,
    src: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let (proto, digest) = self.prepare_eval_with_digest(vm, src, key_li, arg_li)?;
    if self.has_active_token(abort) {
      return vm.execute(&proto, abort).await;
    }
    let name = Self::digest_hex(&digest);
    let guard = self.begin_script_call(&name, abort);
    vm.execute(&proto, guard.token()).await
  }

  /// Executes one cached script by hex digest.
  pub async fn evalsha<H: LuaHost>(
    &self,
    vm: &mut LuaVm<H>,
    digest: &[u8],
    key_li: &[Vec<u8>],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let proto = self.prepare_evalsha(vm, digest, key_li, arg_li)?;
    if self.has_active_token(abort) {
      return vm.execute(&proto, abort).await;
    }
    let guard = self.begin_script_call(digest, abort);
    vm.execute(&proto, guard.token()).await
  }
}

impl Drop for ScriptStore {
  fn drop(&mut self) {
    if let Some(resource) = self.resource {
      detach_cache(resource, &self.entry);
    }
  }
}

/// Seeds the global `KEYS`/`ARGV` tables of one prepared invocation.
pub fn bind_args<H: LuaHost>(vm: &mut LuaVm<H>, key_li: &[Vec<u8>], arg_li: &[Vec<u8>]) {
  seed_arg(vm, key_li, arg_li);
}

pub(crate) fn seed_arg<H: LuaHost>(vm: &mut LuaVm<H>, key_li: &[Vec<u8>], arg_li: &[Vec<u8>]) {
  vm.set_global("KEYS", array_value(key_li));
  vm.set_global("ARGV", array_value(arg_li));
}

pub(crate) fn array_value(item_li: &[Vec<u8>]) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(
    item_li.iter().map(|raw| LuaValue::bytes(raw)),
  )))
}

/// Renders one digest as lowercase hexadecimal bytes.
pub(crate) fn hex_encode(digest: &[u8]) -> Box<[u8]> {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = Vec::with_capacity(digest.len() * 2);
  for byte in digest {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
  out.into_boxed_slice()
}

fn hex_digest(raw: &[u8]) -> Option<[u8; 20]> {
  if raw.len() != 40 {
    return None;
  }
  let mut out = [0u8; 20];
  for (idx, slot) in out.iter_mut().enumerate() {
    let high = hex_nibble(*raw.get(idx * 2)?)?;
    let low = hex_nibble(*raw.get(idx * 2 + 1)?)?;
    *slot = (high << 4) | low;
  }
  Some(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}
