/// Maximum number of per-(scope, name, signature) plugin entries cached on one host.
const MAX_HOST_FUNC_CACHE: usize = 32;
/// Inline argument-type width stored in one host cache key.
const INLINE_FUNC_SIG_CAP: usize = 8;

/// Declared argument types stored inline for the common short signature.
#[derive(Clone)]
enum FuncSigKey {
  Inline {
    ty_li: [SqlType; INLINE_FUNC_SIG_CAP],
    len: u8,
  },
  Heap(Box<[SqlType]>),
}

impl FuncSigKey {
  fn new(sig: &[SqlType]) -> Self {
    if sig.len() <= INLINE_FUNC_SIG_CAP {
      let mut ty_li = [SqlType::Unknown; INLINE_FUNC_SIG_CAP];
      ty_li[..sig.len()].copy_from_slice(sig);
      Self::Inline {
        ty_li,
        len: sig.len() as u8,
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

impl PartialEq for FuncSigKey {
  fn eq(&self, other: &Self) -> bool {
    self.as_slice() == other.as_slice()
  }
}

impl Eq for FuncSigKey {}

impl Hash for FuncSigKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_slice().hash(state);
  }
}

/// Host cache key covering both typed scalar and name-plus-arity SRF lookups.
#[derive(Clone, PartialEq, Eq, Hash)]
enum FuncCacheKey {
  Typed {
    scope: PluginScope,
    name: LocalHipStr<'static>,
    sig: FuncSigKey,
  },
  Arity {
    scope: PluginScope,
    name: LocalHipStr<'static>,
    arg_cnt: usize,
  },
}

impl FuncCacheKey {
  /// Builds a case-folded cache name so lookups stay case-insensitive like
  /// the registry's folded function lookup. Lowercase names avoid any heap
  /// allocation by using the inline string representation directly.
  fn folded_name(name: &str) -> LocalHipStr<'static> {
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
      LocalHipStr::from(name.to_ascii_lowercase().as_str())
    } else {
      LocalHipStr::from(name)
    }
  }
}

/// Bounded SIEVE cache of resolved plugin function metadata for one host.
struct FuncCache {
  cache: WSieve<FuncCacheKey, Option<Rc<PluginFuncDef>>>,
}

impl FuncCache {
  fn new() -> Self {
    Self {
      cache: WSieve::with_const_cap::<MAX_HOST_FUNC_CACHE>(),
    }
  }

  fn get(&mut self, key: &FuncCacheKey) -> Option<Option<Rc<PluginFuncDef>>> {
    self.cache.get(key).cloned()
  }

  fn insert(&mut self, key: FuncCacheKey, def: Option<Rc<PluginFuncDef>>) {
    if let Err(err) = self.cache.insert_on_evict(key, def, 1, |_, _, _| {}) {
      log::debug!("host function cache insert skipped: {err:?}");
    }
  }
}
