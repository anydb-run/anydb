//! Runtime configuration and multi-chunk ESM bundle descriptor.

use anydb_worker_spi::{BucketBindingSpec, DbBindingSpec};
use ihash::HashMap;
use size_lru::AdaptiveCfg;

/// Plain string environment variable entry injected into `env.<KEY>`.
pub type EnvVarPair = (Box<str>, Box<str>);

/// Per-core V8 isolate and adaptive `size_lru` cache configuration.
#[derive(Debug, Clone)]
pub struct V8Cfg {
  /// V8 old-space heap hard cap in bytes.
  pub max_heap_byte: usize,
  /// Initial module cache budget in bytes.
  pub initial_cache_byte: usize,
  /// Free-memory adaptive budget controller settings.
  pub adaptive_cfg: AdaptiveCfg,
}

impl Default for V8Cfg {
  fn default() -> Self {
    Self {
      max_heap_byte: 64 * 1024 * 1024,
      initial_cache_byte: 16 * 1024 * 1024,
      adaptive_cfg: AdaptiveCfg::default(),
    }
  }
}

/// Complete immutable worker bundle loaded into a warm `v8::Context`.
#[derive(Debug, Clone)]
pub struct BundleSpec {
  /// Entry ESM module path relative to bundle root (e.g. `index.js`).
  pub entry: Box<str>,
  /// Relative path -> source/Wasm payload bytes for entry and split chunks.
  pub chunk_map: HashMap<Box<str>, Vec<u8>>,
  /// Cloudflare D1-compatible in-process SQL bindings injected into `env.<BINDING>`.
  pub db_binding_li: Vec<DbBindingSpec>,
  /// Cloudflare R2-compatible in-process object storage bindings injected into `env.<BUCKET>`.
  pub bucket_binding_li: Vec<BucketBindingSpec>,
  /// Plain string environment variables injected into `env.<NAME>`.
  pub env_var_li: Vec<EnvVarPair>,
}

impl BundleSpec {
  /// Estimates the byte weight charged to `size_lru` for this bundle.
  pub fn estimated_weight_byte(&self) -> u32 {
    let total: usize = self.chunk_map.values().map(Vec::len).sum();
    // Account for parsed AST / bytecode / context overhead conservatively.
    let weighted = total.saturating_mul(2).max(1024);
    u32::try_from(weighted).unwrap_or(u32::MAX)
  }
}
