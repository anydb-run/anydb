//! PostgreSQL extension custom GUC (`DefineCustom*Variable`, `GetConfigOptionByName`, `set_config_option`).

mod store;

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{null, null_mut},
};
use std::path::Path;

use anydb_base::parse_pg_bool;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_plugin::{PluginGucDef, PluginHost, PluginScope};
use store::{
  CURRENT_LIB, GUC_STORE, GucDefEntry, GucTarget, active_scope, try_cstr_in_top_host,
  try_palloc_cstr,
};
pub use store::{
  clear_current_library, clear_db_guc, clear_scope_guc, deregister_library, guc_scope_cnt,
  set_current_library, set_guc_max_scope_cnt,
};

use crate::{
  error::AbiError, error_shim::raise_pg_error_owned, ffi::ffi_guard, memctx::MemErr,
  spi_shim::notify_host_guc,
};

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
/// them; the value starts at the manifest default so one org's `SET` can
/// never seed another org's session state.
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
  let active = active_scope();
  GUC_STORE.with(|store| {
    let store = store.borrow();
    for entry in store.def_map.values() {
      if entry.owner.as_deref() != Some(owner)
        || registry.guc_def_in(scope, &entry.def.name).is_some()
      {
        continue;
      }
      let value = if keep_current {
        store
          .current_val(active, entry.def.name.as_ref())
          .unwrap_or(entry.def.default_val.as_ref())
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
/// A single `.so` is shared by every org on a worker core, so the C global
/// must be re-seeded from the calling session (or that scope's default) before
/// each native invocation.
pub fn apply_host_guc<H: PluginHost + ?Sized>(host: &H) -> Result<(), AbiError> {
  let scope = active_scope();
  let value_li: Vec<(String, String, bool)> = GUC_STORE.with(|store| {
    let store = store.borrow();
    store
      .def_map
      .values()
      .map(|entry| {
        let name = entry.def.name.to_string();
        if let Some(value) = host.get_guc(&name) {
          (name, value.into_owned(), true)
        } else {
          let fallback = store
            .current_val(scope, &name)
            .unwrap_or(entry.def.default_val.as_ref())
            .to_owned();
          (name, fallback, false)
        }
      })
      .collect()
  });
  for (name, value, from_host) in value_li {
    let res = if from_host {
      set_abi_guc_for(scope, &name, &value)
    } else {
      sync_c_guc_only(&name, &value)
    };
    match res {
      Ok(true) => {}
      Ok(false) => {
        return Err(AbiError::Guc(format!(
          "GUC \"{name}\" rejected value \"{value}\""
        )));
      }
      Err(err) => return Err(err.into()),
    }
  }
  Ok(())
}

/// Updates both the current scope's `GUC_STORE` slot and the C extension's underlying variable.
pub(crate) fn set_abi_guc(name: &str, value: &str) -> Result<bool, MemErr> {
  set_abi_guc_for(active_scope(), name, value)
}

/// Updates both `scope`'s `GUC_STORE` slot and the C extension's underlying variable.
pub(crate) fn set_abi_guc_in(scope: PluginScope, name: &str, value: &str) -> Result<bool, MemErr> {
  set_abi_guc_for(Some(scope), name, value)
}

fn set_abi_guc_for(scope: Option<PluginScope>, name: &str, value: &str) -> Result<bool, MemErr> {
  // SAFETY: Called from an initialized host thread.
  set_abi_guc_with(scope, name, value, true, |text| unsafe {
    try_cstr_in_top_host(text)
  })
}

fn sync_c_guc_only(name: &str, value: &str) -> Result<bool, MemErr> {
  // SAFETY: Called from an initialized host thread.
  set_abi_guc_with(None, name, value, false, |text| unsafe {
    try_cstr_in_top_host(text)
  })
}

fn set_abi_guc_with(
  scope: Option<PluginScope>,
  name: &str,
  value: &str,
  persist_scope: bool,
  allocate: impl FnOnce(&str) -> Result<*mut c_char, MemErr>,
) -> Result<bool, MemErr> {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| {
    let mut store = store.borrow_mut();
    let Some(entry) = store.def_map.get(&key) else {
      return Ok(false);
    };
    let str_target = match entry.target {
      GucTarget::Str(ptr) if !ptr.is_null() => Some(ptr),
      GucTarget::Str(_) => return Ok(false),
      _ => None,
    };
    if let Some(ptr) = str_target {
      let pool_key = (key.clone(), value.to_owned());
      let buf = if let Some(&cached) = store.pinned_str_map.get(&pool_key) {
        cached
      } else {
        let allocated = match allocate(value) {
          Ok(buf) => buf,
          Err(err) => {
            // `err.raise` longjmps and would skip heap drops.
            drop(pool_key);
            drop(store);
            drop(key);
            return Err(err);
          }
        };
        store.pinned_str_map.insert(pool_key, allocated);
        allocated
      };
      if let Some(entry) = store.def_map.get_mut(&key) {
        entry.owned_str = buf;
      }
      // SAFETY: `buf` stays pinned for `.so` process lifetime and `*ptr` points to `.so` GUC slot.
      unsafe { *ptr = buf };
      if persist_scope {
        store.set_scoped_val(scope, &key, value.to_owned());
      }
      return Ok(true);
    }
    let Some(entry) = store.def_map.get_mut(&key) else {
      return Ok(false);
    };
    match entry.target {
      GucTarget::Str(_) => return Ok(false),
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
        let Some(parsed) = parse_pg_bool(value) else {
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
    if persist_scope {
      store.set_scoped_val(scope, &key, value.to_owned());
    }
    Ok(true)
  })
}

/// Reads an extension GUC registered via `DefineCustom*Variable` in the active scope.
#[must_use]
pub fn get_abi_guc(name: &str) -> Option<String> {
  get_abi_guc_for(active_scope(), name)
}

/// Reads an extension GUC registered via `DefineCustom*Variable` for `scope`.
#[must_use]
pub fn get_abi_guc_in(scope: PluginScope, name: &str) -> Option<String> {
  get_abi_guc_for(Some(scope), name)
}

fn get_abi_guc_for(scope: Option<PluginScope>, name: &str) -> Option<String> {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| store.borrow().current_val(scope, &key).map(str::to_owned))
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
  limit: GucLimits,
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
    let mut store = store.borrow_mut();
    store.def_map.insert(
      key.clone(),
      GucDefEntry {
        def: PluginGucDef {
          name: key.into(),
          default_val: default_val.into(),
          short_desc: desc_str.into(),
          check: None,
        },
        target,
        int_min: limit.int_min,
        int_max: limit.int_max,
        real_min: limit.real_min,
        real_max: limit.real_max,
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
        let Some(name_raw) = (unsafe { cstr_opt(r.name) }) else {
          return;
        };
        let guc_key = name_raw.to_ascii_lowercase();
        drop(name_raw);
        // SAFETY: `cstr_opt` guards null.
        let boot = match unsafe { cstr_opt(r.str_boot) } {
          Some(s) => s,
          None => String::new(),
        };
        let cached = GUC_STORE.with(|store| {
          store
            .borrow()
            .pinned_str_map
            .get(&(guc_key.clone(), boot.clone()))
            .copied()
        });
        let owned = if let Some(cached_ptr) = cached {
          cached_ptr
        } else {
          // SAFETY: Allocates the boot string in host TopMemoryContext so it outlives the call arena.
          let alloc = match unsafe { try_cstr_in_top_host(&boot) } {
            Ok(owned) => owned,
            Err(err) => {
              drop(guc_key);
              drop(boot);
              err.raise()
            }
          };
          GUC_STORE.with(|store| {
            store
              .borrow_mut()
              .pinned_str_map
              .insert((guc_key, boot.clone()), alloc);
          });
          alloc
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
      // SAFETY: Canonical lower-case name allocated in active call arena (or top context).
      let ptr = match unsafe { try_palloc_cstr(&canonical) } {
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
    // SAFETY: Allocates NUL-terminated copy in active call arena (or top context).
    match unsafe { try_palloc_cstr(&val) } {
      Ok(ptr) => ptr,
      Err(err) => {
        drop(val);
        err.raise()
      }
    }
  })
}

/// Exported PostgreSQL `set_config_option`.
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
        // `err.raise` longjmps and would skip all heap locals.
        drop(name_str);
        drop(val_str);
        err.raise()
      }
    }
  })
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
