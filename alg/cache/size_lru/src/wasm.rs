//! WebAssembly bindings for JavaScript environments.

use wasm_bindgen::prelude::{JsValue, wasm_bindgen};

use crate::{Lhd, OnRm};

struct WasmOnRm {
  cb: Option<js_sys::Function>,
}

impl OnRm<String, Lhd<String, JsValue, WasmOnRm>> for WasmOnRm {
  fn call(&mut self, key: &String, cache: &Lhd<String, JsValue, WasmOnRm>) {
    if let Some(cb) = &self.cb {
      let val = cache.peek(key).cloned().unwrap_or(JsValue::UNDEFINED);
      let this = JsValue::NULL;
      let key_js = JsValue::from_str(key);
      let _ = cb.call2(&this, &key_js, &val);
    }
  }
}

/// Size-aware cache exposed to JavaScript.
#[wasm_bindgen]
pub struct WasmCache {
  inner: Lhd<String, JsValue, WasmOnRm>,
}

#[wasm_bindgen]
impl WasmCache {
  /// Creates a cache with a byte budget and an optional eviction callback.
  #[wasm_bindgen(constructor)]
  pub fn new(max: usize, on_rm: Option<js_sys::Function>) -> WasmCache {
    WasmCache {
      inner: Lhd::with_on_rm(max, WasmOnRm { cb: on_rm }),
    }
  }

  /// Inserts or updates a value with an explicit size in bytes.
  #[wasm_bindgen]
  pub fn set(&mut self, key: String, val: JsValue, size: u32) {
    self.inner.set(key, val, size);
  }

  /// Gets a value and updates hit statistics.
  #[wasm_bindgen]
  pub fn get(&mut self, key: &str) -> Option<JsValue> {
    self.inner.get(key).cloned()
  }

  /// Removes a value by key.
  #[wasm_bindgen]
  pub fn rm(&mut self, key: &str) {
    self.inner.rm(key);
  }

  /// Peeks at a value without updating hit statistics.
  #[wasm_bindgen]
  pub fn peek(&self, key: &str) -> Option<JsValue> {
    self.inner.peek(key).cloned()
  }

  /// Returns `true` when the cache is empty.
  #[wasm_bindgen(js_name = isEmpty)]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Number of entries in the cache.
  #[wasm_bindgen]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Total bytes currently accounted.
  #[wasm_bindgen]
  pub fn size(&self) -> usize {
    self.inner.size()
  }

  /// Current maximum byte budget.
  #[wasm_bindgen]
  pub fn max(&self) -> usize {
    self.inner.max()
  }

  /// Updates the maximum byte budget, evicting entries if needed.
  #[wasm_bindgen(js_name = setMax)]
  pub fn set_max(&mut self, max: usize) {
    self.inner.set_max(max);
  }
}
