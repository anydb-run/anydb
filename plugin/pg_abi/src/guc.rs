//! PostgreSQL extension custom GUC (`DefineCustom*Variable`, `GetConfigOptionByName`, `SetConfigOption`).

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null, null_mut},
};
use std::path::{Path, PathBuf};

use anydb_plugin_spi::{PluginGucDef, PluginHost, PluginRegistry};
use ihash::{HashMap, HashMapExt};

use crate::{
  error_shim::raise_pg_error_owned,
  ffi::ffi_guard,
  memctx::{MemErr, pfree, try_memory_context_alloc},
  spi_shim::notify_host_guc,
};

unsafe extern "C" {
  fn anydb_abi_get_top_mcxt() -> *mut c_void;
}

enum GucTarget {
  Str(*mut *mut c_char),
  Int(*mut c_int),
  Real(*mut f64),
  Bool(*mut bool),
  Enum(*mut c_int),
}

struct RegisteredGuc {
  def: PluginGucDef,
  val: String,
  target: GucTarget,
  int_min: i64,
  int_max: i64,
  real_min: f64,
  real_max: f64,
  /// Top-context string buffer installed by this host (never a `.so`-static pointer).
  owned_str: *mut c_char,
  /// Library that registered this GUC, so it can be evicted before `dlclose`.
  owner: Option<PathBuf>,
}

thread_local! {
  static GUC_STORE: RefCell<HashMap<String, RegisteredGuc>> = RefCell::new(HashMap::new());
  static CURRENT_LIB: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

/// Fallible allocation of a NUL-terminated C string in `TopMemoryContext`.
///
/// Callers drop every heap local before turning the error into [`MemErr::raise`].
///
/// # Safety
/// Must be called from an initialized host thread.
unsafe fn try_cstr_in_top(value: &str) -> Result<*mut c_char, MemErr> {
  let Some(size) = value.len().checked_add(1) else {
    return Err(MemErr::ProgramLimit("configuration string size overflow"));
  };
  // SAFETY: `TopMemoryContext` is initialized by `MemRuntime::new`.
  unsafe {
    let top = anydb_abi_get_top_mcxt();
    let buf = try_memory_context_alloc(top, size)?.cast::<u8>();
    copy_nonoverlapping(value.as_ptr(), buf, value.len());
    *buf.add(value.len()) = 0;
    Ok(buf.cast::<c_char>())
  }
}

/// Records which library's `_PG_init` is currently defining GUCs.
pub fn set_current_library(path: &Path) {
  CURRENT_LIB.with(|slot| *slot.borrow_mut() = Some(path.to_path_buf()));
}

/// Clears the active library owner after `_PG_init` returns.
pub fn clear_current_library() {
  CURRENT_LIB.with(|slot| *slot.borrow_mut() = None);
}

/// Evicts every GUC registered by `path` before its `.so` is unmapped by `dlclose`.
pub fn deregister_library(path: &Path) {
  GUC_STORE.with(|store| {
    let mut map = store.borrow_mut();
    let keys: Vec<String> = map
      .iter()
      .filter(|(_, entry)| entry.owner.as_deref() == Some(path))
      .map(|(key, _)| key.clone())
      .collect();
    for key in keys {
      if let Some(entry) = map.remove(&key) {
        // SAFETY: `owned_str` always points into `TopMemoryContext`, not into the library.
        unsafe {
          if !entry.owned_str.is_null() {
            pfree(entry.owned_str.cast::<c_void>());
          }
        }
      }
    }
  });
}

unsafe fn cstr_opt(ptr: *const c_char) -> Option<String> {
  if ptr.is_null() {
    return None;
  }
  // SAFETY: Checks non-null before reading valid C string.
  Some(
    unsafe { CStr::from_ptr(ptr) }
      .to_string_lossy()
      .into_owned(),
  )
}

/// Registers the custom GUCs owned by `owner` into the active registry scope.
///
/// Only definitions are copied, and only when the scope does not already know
/// them; the value starts at the manifest default so one tenant's `SET` can
/// never seed another tenant's session state.
pub fn sync_library_guc_to_registry(owner: &Path, registry: &mut PluginRegistry) {
  sync_library_guc(owner, registry, false);
}

/// Registers a freshly opened library's GUCs, preserving values set from its
/// `_PG_init` hook instead of resetting them to the manifest default.
pub fn sync_opened_library_guc_to_registry(owner: &Path, registry: &mut PluginRegistry) {
  sync_library_guc(owner, registry, true);
}

fn sync_library_guc(owner: &Path, registry: &mut PluginRegistry, keep_current: bool) {
  let scope = registry.active_scope();
  GUC_STORE.with(|store| {
    for entry in store.borrow().values() {
      if entry.owner.as_deref() != Some(owner)
        || registry.guc_def_in(scope, &entry.def.name).is_some()
      {
        continue;
      }
      let value = if keep_current {
        entry.val.as_str()
      } else {
        entry.def.default_val.as_ref()
      };
      registry.register_guc_in(scope, entry.def.clone());
      registry.set_guc_in(scope, &entry.def.name, value);
    }
  });
}

/// Restores every registered GUC's session value into its C variable.
///
/// A single `.so` is shared by every tenant on a worker core, so the C global
/// must be re-seeded from the calling session before each native invocation.
/// Hosts with no session GUC context leave the current C value untouched.
pub fn apply_host_guc(host: &dyn PluginHost) {
  let value_li: Vec<(String, String)> = GUC_STORE.with(|store| {
    store
      .borrow()
      .values()
      .filter_map(|entry| {
        host
          .get_guc(&entry.def.name)
          .map(|value| (entry.def.name.to_string(), value.into_owned()))
      })
      .collect()
  });
  for (name, value) in value_li {
    let _ = set_abi_guc(&name, &value);
  }
}

/// Updates both `GUC_STORE` and the C extension's underlying variable pointer when set via SQL `SET`.
///
/// Returns `Ok(false)` for an unknown GUC or a value that fails type/range validation without
/// mutating the extension's C variable. A failed string allocation returns `Err` only after the
/// store borrow is released, so the caller can raise without leaving `GUC_STORE` borrowed.
pub(crate) fn set_abi_guc(name: &str, value: &str) -> Result<bool, MemErr> {
  // SAFETY: Called from an initialized host thread.
  set_abi_guc_with(name, value, |text| unsafe { try_cstr_in_top(text) })
}

fn set_abi_guc_with(
  name: &str,
  value: &str,
  allocate: impl FnOnce(&str) -> Result<*mut c_char, MemErr>,
) -> Result<bool, MemErr> {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| {
    let mut map = store.borrow_mut();
    let Some(entry) = map.get_mut(&key) else {
      return Ok(false);
    };
    match entry.target {
      GucTarget::Str(ptr) if !ptr.is_null() => {
        let buf = match allocate(value) {
          Ok(buf) => buf,
          Err(err) => {
            // `err.raise` longjmps and would skip both drops.
            drop(map);
            drop(key);
            return Err(err);
          }
        };
        // SAFETY: Frees the previous host-owned buffer and updates the extension's `char *`.
        unsafe {
          if !entry.owned_str.is_null() {
            pfree(entry.owned_str.cast::<c_void>());
          }
          entry.owned_str = buf;
          *ptr = buf;
        }
      }
      GucTarget::Int(ptr) if !ptr.is_null() => {
        let Ok(parsed) = value.trim().parse::<c_int>() else {
          return Ok(false);
        };
        if i64::from(parsed) < entry.int_min || i64::from(parsed) > entry.int_max {
          return Ok(false);
        }
        // SAFETY: Updates integer variable registered via `DefineCustomIntVariable`.
        unsafe { *ptr = parsed };
      }
      GucTarget::Real(ptr) if !ptr.is_null() => {
        let Ok(parsed) = value.trim().parse::<f64>() else {
          return Ok(false);
        };
        if !parsed.is_finite()
          || (entry.real_min != 0.0 || entry.real_max != 0.0)
            && (parsed < entry.real_min || parsed > entry.real_max)
        {
          return Ok(false);
        }
        // SAFETY: Updates double variable registered via `DefineCustomRealVariable`.
        unsafe { *ptr = parsed };
      }
      GucTarget::Bool(ptr) if !ptr.is_null() => {
        let Some(parsed) = parse_bool(value) else {
          return Ok(false);
        };
        // SAFETY: Updates boolean variable registered via `DefineCustomBoolVariable`.
        unsafe { *ptr = parsed };
      }
      GucTarget::Enum(ptr) if !ptr.is_null() => {
        let Ok(parsed) = value.trim().parse::<c_int>() else {
          return Ok(false);
        };
        // SAFETY: Updates enum integer variable registered via `DefineCustomEnumVariable`.
        unsafe { *ptr = parsed };
      }
      _ => return Ok(false),
    }
    entry.val = value.to_owned();
    Ok(true)
  })
}

/// Reads an extension GUC registered via `DefineCustom*Variable`.
#[must_use]
pub fn get_abi_guc(name: &str) -> Option<String> {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| store.borrow().get(&key).map(|e| e.val.clone()))
}

fn parse_bool(value: &str) -> Option<bool> {
  match value.trim().to_ascii_lowercase().as_str() {
    "true" | "t" | "1" | "on" | "yes" | "y" => Some(true),
    "false" | "f" | "0" | "off" | "no" | "n" => Some(false),
    _ => None,
  }
}

/// Inclusive numeric range for an int/real custom GUC.
#[derive(Clone, Copy, Default)]
struct GucLimits {
  int_min: i64,
  int_max: i64,
  real_min: f64,
  real_max: f64,
}

fn register_entry(
  name: *const c_char,
  short_desc: *const c_char,
  default_val: String,
  target: GucTarget,
  limits: GucLimits,
  owned_str: *mut c_char,
) {
  // SAFETY: `cstr_opt` guards null before reading C strings.
  let Some(name_str) = (unsafe { cstr_opt(name) }) else {
    return;
  };
  // SAFETY: `cstr_opt` guards null.
  let desc_str = unsafe { cstr_opt(short_desc) }.unwrap_or_default();
  let key = name_str.to_ascii_lowercase();
  let owner = CURRENT_LIB.with(|slot| slot.borrow().clone());
  GUC_STORE.with(|store| {
    store.borrow_mut().insert(
      key.clone(),
      RegisteredGuc {
        def: PluginGucDef {
          name: key.into(),
          default_val: default_val.clone().into(),
          short_desc: desc_str.into(),
        },
        val: default_val,
        target,
        int_min: limits.int_min,
        int_max: limits.int_max,
        real_min: limits.real_min,
        real_max: limits.real_max,
        owned_str,
        owner,
      },
    );
  });
}

/// Packed C ABI argument struct for `DefineCustom*Variable` shims.
#[repr(C)]
pub struct DefineCustomGucReq {
  kind: c_int,
  name: *const c_char,
  short_desc: *const c_char,
  value_addr: *mut c_void,
  int_boot: i64,
  real_boot: f64,
  str_boot: *const c_char,
  bool_boot: bool,
  int_min: i64,
  int_max: i64,
  real_min: f64,
  real_max: f64,
}

/// Callback invoked by C trampolines for `DefineCustom{Int,Real,Bool,String,Enum}Variable`.
///
/// # Safety
/// `req` must point to a valid [`DefineCustomGucReq`].
#[unsafe(export_name = "anydb_abi_define_custom_guc")]
pub unsafe extern "C" fn anydb_abi_define_custom_guc(req: *const DefineCustomGucReq) {
  ffi_guard((), || {
    if req.is_null() {
      return;
    }
    // SAFETY: Caller passes valid `DefineCustomGucReq` constructed on C stack.
    let r = unsafe { &*req };
    match r.kind {
      0 => {
        let ptr = r.value_addr.cast::<c_int>();
        let boot = r.int_boot as c_int;
        if !ptr.is_null() {
          // SAFETY: Seeds boot default into extension's C int variable.
          unsafe { *ptr = boot };
        }
        register_entry(
          r.name,
          r.short_desc,
          boot.to_string(),
          GucTarget::Int(ptr),
          GucLimits {
            int_min: r.int_min,
            int_max: r.int_max,
            ..GucLimits::default()
          },
          null_mut(),
        );
      }
      1 => {
        let ptr = r.value_addr.cast::<f64>();
        if !ptr.is_null() {
          // SAFETY: Seeds boot default into extension's C double variable.
          unsafe { *ptr = r.real_boot };
        }
        register_entry(
          r.name,
          r.short_desc,
          r.real_boot.to_string(),
          GucTarget::Real(ptr),
          GucLimits {
            real_min: r.real_min,
            real_max: r.real_max,
            ..GucLimits::default()
          },
          null_mut(),
        );
      }
      2 => {
        let ptr = r.value_addr.cast::<bool>();
        if !ptr.is_null() {
          // SAFETY: Seeds boot default into extension's C bool variable.
          unsafe { *ptr = r.bool_boot };
        }
        register_entry(
          r.name,
          r.short_desc,
          String::from(if r.bool_boot { "on" } else { "off" }),
          GucTarget::Bool(ptr),
          GucLimits::default(),
          null_mut(),
        );
      }
      3 => {
        let ptr = r.value_addr.cast::<*mut c_char>();
        // SAFETY: `cstr_opt` guards null.
        let boot = unsafe { cstr_opt(r.str_boot) }.unwrap_or_default();
        // SAFETY: Allocates the boot string in TopMemoryContext so it outlives the call arena.
        let owned = match unsafe { try_cstr_in_top(&boot) } {
          Ok(owned) => owned,
          Err(err) => {
            drop(boot);
            err.raise()
          }
        };
        if !ptr.is_null() {
          // SAFETY: Writes the top-context boot string pointer into the extension variable.
          unsafe { *ptr = owned };
        }
        register_entry(
          r.name,
          r.short_desc,
          boot,
          GucTarget::Str(ptr),
          GucLimits::default(),
          owned,
        );
      }
      _ => {
        let ptr = r.value_addr.cast::<c_int>();
        let boot = r.int_boot as c_int;
        if !ptr.is_null() {
          // SAFETY: Seeds boot enum value into extension's C int variable.
          unsafe { *ptr = boot };
        }
        register_entry(
          r.name,
          r.short_desc,
          boot.to_string(),
          GucTarget::Enum(ptr),
          GucLimits::default(),
          null_mut(),
        );
      }
    }
  });
}

/// Exported PostgreSQL `GetConfigOptionByName`.
///
/// # Safety
/// `name` must be a valid C string; `varname_out` may be null or writable.
#[unsafe(export_name = "GetConfigOptionByName")]
pub unsafe extern "C" fn get_config_option_by_name(
  name: *const c_char,
  varname_out: *mut *const c_char,
  missing_ok: bool,
) -> *const c_char {
  ffi_guard(null(), || {
    // SAFETY: `cstr_opt` validates non-null pointer.
    let Some(name_str) = (unsafe { cstr_opt(name) }) else {
      return null();
    };
    let Some(val) = get_abi_guc(&name_str) else {
      if !missing_ok {
        let message = format!("unrecognized configuration parameter \"{name_str}\"");
        drop(name_str);
        // SAFETY: Raised inside the enclosing C trampoline frame.
        unsafe { raise_pg_error_owned("42704", message) }
      }
      return null();
    };
    if !varname_out.is_null() {
      let canonical = name_str.to_ascii_lowercase();
      // SAFETY: Canonical lower-case name allocated in TopMemoryContext so it outlives the call.
      let ptr = match unsafe { try_cstr_in_top(&canonical) } {
        Ok(ptr) => ptr,
        Err(err) => {
          drop(canonical);
          drop(val);
          drop(name_str);
          err.raise()
        }
      };
      // SAFETY: `varname_out` was checked non-null and is writable per the C ABI contract.
      unsafe { *varname_out = ptr };
    }
    drop(name_str);
    // SAFETY: Allocates NUL-terminated copy in TopMemoryContext.
    match unsafe { try_cstr_in_top(&val) } {
      Ok(ptr) => ptr,
      Err(err) => {
        drop(val);
        err.raise()
      }
    }
  })
}

/// Exported PostgreSQL `SetConfigOption` / `set_config_option`.
///
/// # Safety
/// `name` and `value` must be valid C strings when non-null.
#[unsafe(export_name = "set_config_option")]
pub unsafe extern "C" fn set_config_option(
  name: *const c_char,
  value: *const c_char,
  _context: c_int,
  _source: c_int,
  _action: c_int,
  _change_val: bool,
  _elevel: c_int,
  _is_reload: bool,
) -> c_int {
  ffi_guard(0, || {
    // SAFETY: `cstr_opt` checks non-null.
    let Some(name_str) = (unsafe { cstr_opt(name) }) else {
      return 0;
    };
    // SAFETY: `cstr_opt` checks non-null.
    let val_str = unsafe { cstr_opt(value) }.unwrap_or_default();
    match set_abi_guc(&name_str, &val_str) {
      Ok(updated) => {
        if updated {
          notify_host_guc(&name_str, &val_str);
        }
        c_int::from(updated)
      }
      Err(err) => {
        // `err.raise` longjmps and would skip both drops.
        drop(name_str);
        drop(val_str);
        err.raise()
      }
    }
  })
}

/// Exported PostgreSQL `SetConfigOption` (legacy backend spelling).
///
/// # Safety
/// `name` and `value` must be valid C strings when non-null.
#[unsafe(export_name = "SetConfigOption")]
pub unsafe extern "C" fn set_config_option_legacy(
  name: *const c_char,
  value: *const c_char,
  context: c_int,
  source: c_int,
) {
  ffi_guard((), || {
    // SAFETY: Forwards the legacy four-argument call to the full PostgreSQL 19 entry point.
    let _ = unsafe { set_config_option(name, value, context, source, 0, true, 0, false) };
  });
}

/// Exported PostgreSQL `EmitWarningsOnPlaceholders` no-op shim.
///
/// # Safety
/// `prefix` may be null or a valid C string.
#[unsafe(export_name = "EmitWarningsOnPlaceholders")]
pub unsafe extern "C" fn emit_warnings_on_placeholders(_prefix: *const c_char) {
  ffi_guard((), || {});
}

/// Exported PostgreSQL `MarkGUCPrefixReserved` no-op shim.
///
/// # Safety
/// `prefix` may be null or a valid C string.
#[unsafe(export_name = "MarkGUCPrefixReserved")]
pub unsafe extern "C" fn mark_guc_prefix_reserved(_prefix: *const c_char) {
  ffi_guard((), || {});
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn failed_string_allocation_releases_the_store_borrow() {
    let mut slot: *mut c_char = null_mut();
    let target = GucTarget::Str(&raw mut slot);
    GUC_STORE.with(|store| {
      store.borrow_mut().insert(
        String::from("demo.flag"),
        RegisteredGuc {
          def: PluginGucDef {
            name: "demo.flag".into(),
            default_val: String::new().into(),
            short_desc: String::new().into(),
          },
          val: String::new(),
          target,
          int_min: 0,
          int_max: 0,
          real_min: 0.0,
          real_max: 0.0,
          owned_str: null_mut(),
          owner: None,
        },
      );
    });
    let error = set_abi_guc_with("demo.flag", "value", |_| {
      Err(MemErr::ProgramLimit("injected allocation failure"))
    })
    .expect_err("allocation must fail");
    assert!(matches!(error, MemErr::ProgramLimit(_)));
    // A live `RefMut` would make this `try_borrow_mut` fail, and a real
    // `siglongjmp` would leave it live for every later call.
    GUC_STORE.with(|store| {
      assert!(store.try_borrow_mut().is_ok(), "store remained borrowed");
    });
    GUC_STORE.with(|store| store.borrow_mut().clear());
  }
}
