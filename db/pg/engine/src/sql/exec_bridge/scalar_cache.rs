//! Per-provider `(scope, name, argument types)` cache of static, tagged, host
//! and dynamic scalar plugin targets.

use core::{
  cell::RefCell,
  hash::{Hash, Hasher},
  mem::take,
  str::from_utf8,
};
use std::rc::Rc;

use anydb_base::OwnedDatum;
use anydb_plugin_core::{
  ErasedPlugin, PluginFuncDef, PluginFuncHandler, PluginRegistry, ScalarPluginFn, plugin_err,
};
use anydb_spi_plugin::{
  HostScalarPluginFnPtr, PluginResult, PluginScalarDispatch, PluginScope, PluginSetBuf,
  ScalarPluginFnPtr, ScalarTaggedFnPtr,
};
use anydb_spi_type::{Datum as SpiDatum, SqlType};
use hipstr::LocalHipStr;
use wsieve::WSieve;

use super::GucUpdateLi;
use crate::static_rel::{encode_base_numerics, fill_borrowed_spi_args, spi_to_base_datum};

/// Maximum number of per-(scope, name, argument types) scalar targets cached on
/// one provider.
const MAX_SCALAR_TARGET_CACHE: usize = 32;
/// Inline argument buffer width on the scalar plugin fast path before falling back to a `Vec`.
pub(super) const INLINE_SCALAR_ARG_CAP: usize = 8;
/// Inline argument-type width stored in a scalar cache key.
const INLINE_SCALAR_SIG_CAP: usize = INLINE_SCALAR_ARG_CAP;
/// Span triple `(offset, len, original_arg_idx)` into `numeric_scratch` for one `Numeric` arg.
pub(super) type NumericSpan = (usize, usize, usize);

#[derive(Clone)]
pub(super) enum CachedScalarDispatch {
  Ptr(ScalarPluginFnPtr),
  Tagged(ScalarTaggedFnPtr, u64),
  /// Host-aware static function pointer.
  Host(HostScalarPluginFnPtr),
  /// Host-aware static function pointer whose CPU cost may run off the core.
  Compute(HostScalarPluginFnPtr),
  /// External plugin instance dispatching scalar functions by name.
  ErasedHost {
    plugin: Rc<RefCell<dyn ErasedPlugin>>,
    name: LocalHipStr<'static>,
  },
  Dynamic(ScalarPluginFn),
}

impl CachedScalarDispatch {
  pub(super) fn from_def(def: &PluginFuncDef) -> Option<Self> {
    match &def.handler {
      PluginFuncHandler::Dispatch(dispatch) => Some(match dispatch {
        PluginScalarDispatch::Ptr(ptr) => Self::Ptr(*ptr),
        PluginScalarDispatch::Tagged(ptr, tag) => Self::Tagged(*ptr, *tag),
        PluginScalarDispatch::Host(ptr) => Self::Host(*ptr),
        PluginScalarDispatch::Compute(ptr) => Self::Compute(*ptr),
      }),
      PluginFuncHandler::ScalarHost(erased) => Some(Self::ErasedHost {
        plugin: Rc::clone(erased),
        name: normalize_scalar_name(def.name.as_ref()),
      }),
      PluginFuncHandler::Scalar(func) => Some(Self::Dynamic(Rc::clone(func))),
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_) => None,
    }
  }
}

/// Concrete cache key storing pre-lowercased ASCII function names inline when short.
#[derive(Clone, PartialEq, Eq, Hash)]
struct ScalarCacheKey {
  scope: PluginScope,
  name: LocalHipStr<'static>,
  /// Declared argument types of the overload the binder cast to.
  sig: ScalarSig,
}

/// Declared argument types stored inline for the common short signature.
#[derive(Clone)]
enum ScalarSig {
  Inline {
    ty_li: [SqlType; INLINE_SCALAR_SIG_CAP],
    len: u8,
  },
  Heap(Box<[SqlType]>),
}

impl ScalarSig {
  fn new(sig: &[SqlType]) -> Self {
    if sig.len() <= INLINE_SCALAR_SIG_CAP {
      let mut ty_li = [SqlType::Unknown; INLINE_SCALAR_SIG_CAP];
      ty_li[..sig.len()].copy_from_slice(sig);
      Self::Inline {
        ty_li,
        len: u8::try_from(sig.len()).unwrap_or(u8::MAX),
      }
    } else {
      Self::Heap(Box::from(sig))
    }
  }

  fn as_slice(&self) -> &[SqlType] {
    match self {
      Self::Inline { ty_li, len } => &ty_li[..usize::from(*len)],
      Self::Heap(sig) => sig,
    }
  }
}

impl PartialEq for ScalarSig {
  fn eq(&self, other: &Self) -> bool {
    self.as_slice() == other.as_slice()
  }
}

impl Eq for ScalarSig {}

impl Hash for ScalarSig {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_slice().hash(state);
  }
}

impl ScalarCacheKey {
  fn new(scope: PluginScope, name: &str, sig: &[SqlType]) -> Self {
    Self {
      scope,
      name: normalize_scalar_name(name),
      sig: ScalarSig::new(sig),
    }
  }
}

fn normalize_scalar_name(name: &str) -> LocalHipStr<'static> {
  if !name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    return LocalHipStr::from(name);
  }
  let raw = name.as_bytes();
  if raw.len() <= 64 {
    let mut buf = [0_u8; 64];
    for (dst, &src) in buf[..raw.len()].iter_mut().zip(raw) {
      *dst = src.to_ascii_lowercase();
    }
    if let Ok(lower) = from_utf8(&buf[..raw.len()]) {
      return LocalHipStr::from(lower);
    }
  }
  LocalHipStr::from(name.to_ascii_lowercase())
}

#[derive(Default)]
pub(super) struct ScalarTargetCache {
  entry_cache: Option<WSieve<ScalarCacheKey, Option<CachedScalarDispatch>>>,
}

impl Clone for ScalarTargetCache {
  fn clone(&self) -> Self {
    let mut cloned = Self { entry_cache: None };
    if let Some(src) = &self.entry_cache
      && let Ok(mut dst) = WSieve::try_new(src.max_entry(), src.max_weight())
    {
      for (key, value, weight) in src.iter() {
        if dst
          .insert_on_evict(key.clone(), value.clone(), weight, |_, _, _| {})
          .is_err()
        {
          break;
        }
      }
      cloned.entry_cache = Some(dst);
    }
    cloned
  }
}

impl ScalarTargetCache {
  fn get_key(&mut self, key: &ScalarCacheKey) -> Option<Option<CachedScalarDispatch>> {
    self.entry_cache.as_mut()?.get(key).cloned()
  }

  fn insert_key(&mut self, key: ScalarCacheKey, target: Option<CachedScalarDispatch>) {
    let cache = match &mut self.entry_cache {
      Some(cache) => cache,
      None => {
        let Ok(created) = WSieve::try_new(MAX_SCALAR_TARGET_CACHE, MAX_SCALAR_TARGET_CACHE) else {
          return;
        };
        self.entry_cache.insert(created)
      }
    };
    if let Err(err) = cache.insert_on_evict(key, target, 1, |_, _, _| {}) {
      log::debug!("scalar target cache insert skipped: {err:?}");
    }
  }

  pub(super) fn clear(&mut self) {
    if let Some(cache) = &mut self.entry_cache {
      cache.clear();
    }
  }
}

pub(super) fn resolve_or_cache_scalar(
  cache: &RefCell<ScalarTargetCache>,
  plugin_reg: Option<&Rc<RefCell<PluginRegistry>>>,
  scope: PluginScope,
  name: &str,
  sig: &[SqlType],
) -> Option<CachedScalarDispatch> {
  let key = ScalarCacheKey::new(scope, name, sig);
  if let Some(hit) = cache.borrow_mut().get_key(&key) {
    return hit;
  }
  let resolved = plugin_reg.and_then(|reg| {
    reg
      .borrow()
      .resolve_func_typed_in(scope, name, sig)
      .and_then(CachedScalarDispatch::from_def)
  });
  cache.borrow_mut().insert_key(key, resolved.clone());
  resolved
}

/// Borrows `arg_li` as SPI datums onto stack or scratch storage before running `f`.
pub(super) fn with_borrowed_spi_args<R>(
  numeric_scratch: &RefCell<Vec<u8>>,
  numeric_span_scratch: &RefCell<Vec<NumericSpan>>,
  arg_li: &[OwnedDatum],
  f: impl FnOnce(&[SpiDatum<'_>]) -> PluginResult<R>,
) -> PluginResult<R> {
  let has_numeric = arg_li
    .iter()
    .any(|datum| matches!(datum, OwnedDatum::Numeric(_)));
  let mut encode_err = None;
  let mut num_buf = if has_numeric {
    let mut buf = take(&mut *numeric_scratch.borrow_mut());
    let mut spans = take(&mut *numeric_span_scratch.borrow_mut());
    if let Err(msg) = encode_base_numerics(arg_li, &mut buf, &mut spans) {
      encode_err = Some(msg);
    }
    Some((buf, spans))
  } else {
    None
  };

  let outcome = if let Some(msg) = encode_err {
    Err(plugin_err("22000", msg))
  } else {
    let (numeric_slice, span_slice): (&[u8], &[NumericSpan]) = match num_buf.as_ref() {
      Some((buf, spans)) => (buf.as_slice(), spans.as_slice()),
      None => (&[], &[]),
    };
    if arg_li.len() <= INLINE_SCALAR_ARG_CAP {
      let mut stack_args = [SpiDatum::Null; INLINE_SCALAR_ARG_CAP];
      let borrowed = &mut stack_args[..arg_li.len()];
      match fill_borrowed_spi_args(arg_li, borrowed, numeric_slice, span_slice) {
        Ok(()) => f(borrowed),
        Err(msg) => Err(plugin_err("22000", msg)),
      }
    } else {
      let mut heap_args = vec![SpiDatum::Null; arg_li.len()];
      match fill_borrowed_spi_args(arg_li, &mut heap_args, numeric_slice, span_slice) {
        Ok(()) => f(&heap_args),
        Err(msg) => Err(plugin_err("22000", msg)),
      }
    }
  };

  if let Some((mut buf, mut spans)) = num_buf.take() {
    buf.clear();
    spans.clear();
    let mut buf_slot = numeric_scratch.borrow_mut();
    if buf.capacity() > buf_slot.capacity() {
      *buf_slot = buf;
    }
    let mut span_slot = numeric_span_scratch.borrow_mut();
    if spans.capacity() > span_slot.capacity() {
      *span_slot = spans;
    }
  }

  outcome
}

/// Converts a populated [`PluginSetBuf`] into engine-owned rows while keeping capacity reusable.
pub(super) fn drain_set_buf_rows(
  set_buf: &mut PluginSetBuf,
) -> anydb_exec::Result<Vec<Vec<OwnedDatum>>> {
  let row_cnt = set_buf.row_cnt();
  let col_cnt = set_buf.col_cnt();
  let mut rows = Vec::with_capacity(row_cnt);
  if row_cnt > 0 && col_cnt > 0 {
    let mut cells = set_buf.cell_li.drain(..);
    for _ in 0..row_cnt {
      let mut row = Vec::with_capacity(col_cnt);
      for _ in 0..col_cnt {
        if let Some(cell) = cells.next() {
          row.push(spi_to_base_datum(cell).map_err(anydb_exec::Error::Invalid)?);
        }
      }
      rows.push(row);
    }
  }
  set_buf.clear();
  Ok(rows)
}

/// Per-statement memo of parsed `float4` GUC reads.
///
/// The key is `(scope, epoch)`; parsed values are dropped whenever it changes,
/// while the name list survives so repeated reads never allocate. Unparsable
/// settings are simply not cached.
#[derive(Clone, Default)]
pub(super) struct GucF32Cache {
  key: Option<(PluginScope, u64)>,
  entry_li: Vec<(Box<str>, f32)>,
}

impl GucF32Cache {
  fn sync(&mut self, key: (PluginScope, u64)) {
    if self.key == Some(key) {
      return;
    }
    self.key = Some(key);
    self.entry_li.clear();
  }

  pub(super) fn get(&mut self, key: (PluginScope, u64), name: &str) -> Option<f32> {
    self.sync(key);
    self
      .entry_li
      .iter()
      .find(|(cached, _)| cached.eq_ignore_ascii_case(name))
      .map(|(_, value)| *value)
  }

  pub(super) fn store(&mut self, key: (PluginScope, u64), name: &str, value: f32) {
    self.sync(key);
    match self
      .entry_li
      .iter_mut()
      .find(|(cached, _)| cached.eq_ignore_ascii_case(name))
    {
      Some((_, slot)) => *slot = value,
      None => self.entry_li.push((Box::from(name), value)),
    }
  }
}

/// Length-prefixed content fingerprint of staged plugin GUC writes (`GV6_122`).
pub(super) fn guc_update_fingerprint(staged: Option<&GucUpdateLi>) -> u64 {
  let Some(staged) = staged else {
    return 0;
  };
  let staged = staged.borrow();
  if staged.is_empty() {
    return 0;
  }
  let mut buf = Vec::with_capacity(16 + staged.len() * 24);
  buf.extend_from_slice(&(staged.len() as u64).to_le_bytes());
  for write in staged.iter() {
    buf.extend_from_slice(&(write.key.len() as u32).to_le_bytes());
    buf.extend_from_slice(write.key.as_bytes());
    match write.value.as_deref() {
      Some(value) => {
        buf.push(1);
        buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
        buf.extend_from_slice(value.as_bytes());
      }
      None => buf.push(0),
    }
    buf.push(u8::from(write.is_local));
  }
  ihash::hash64(&buf)
}
