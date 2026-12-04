//! PostgreSQL extension custom GUC (`DefineCustom*Variable`, `GetConfigOptionByName`, `SetConfigOption`).

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null},
};

use anydb_plugin_spi::{PluginGucDef, PluginRegistry};
use ihash::{HashMap, HashMapExt};

use crate::memctx::palloc;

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
}

thread_local! {
  static GUC_STORE: RefCell<HashMap<String, RegisteredGuc>> = RefCell::new(HashMap::new());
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

/// Synchronizes all custom C-extension GUCs into `registry` after `_PG_init()`.
pub fn sync_gucs_to_registry(registry: &mut PluginRegistry) {
  GUC_STORE.with(|store| {
    for entry in store.borrow().values() {
      registry.register_guc(entry.def.clone());
      registry.set_guc(&entry.def.name, &entry.val);
    }
  });
}

/// Updates both `GUC_STORE` and the C extension's underlying variable pointer when set via SQL `SET`.
pub fn set_abi_guc(name: &str, value: &str) -> bool {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| {
    let mut map = store.borrow_mut();
    let Some(entry) = map.get_mut(&key) else {
      return false;
    };
    entry.val = value.to_owned();
    match entry.target {
      GucTarget::Str(ptr) if !ptr.is_null() => {
        // SAFETY: Allocates NUL-terminated string in top context and updates `*ptr`.
        unsafe {
          let buf = palloc(value.len() + 1).cast::<u8>();
          if !buf.is_null() {
            copy_nonoverlapping(value.as_ptr(), buf, value.len());
            *buf.add(value.len()) = 0;
            *ptr = buf.cast::<c_char>();
          }
        }
      }
      GucTarget::Int(ptr) if !ptr.is_null() => {
        if let Ok(parsed) = value.trim().parse::<c_int>() {
          // SAFETY: Updates integer variable registered via `DefineCustomIntVariable`.
          unsafe { *ptr = parsed };
        }
      }
      GucTarget::Real(ptr) if !ptr.is_null() => {
        if let Ok(parsed) = value.trim().parse::<f64>() {
          // SAFETY: Updates double variable registered via `DefineCustomRealVariable`.
          unsafe { *ptr = parsed };
        }
      }
      GucTarget::Bool(ptr) if !ptr.is_null() => {
        let lower = value.trim().to_ascii_lowercase();
        let parsed = matches!(lower.as_str(), "true" | "t" | "1" | "on" | "yes");
        // SAFETY: Updates boolean variable registered via `DefineCustomBoolVariable`.
        unsafe { *ptr = parsed };
      }
      GucTarget::Enum(ptr) if !ptr.is_null() => {
        if let Ok(parsed) = value.trim().parse::<c_int>() {
          // SAFETY: Updates enum integer variable registered via `DefineCustomEnumVariable`.
          unsafe { *ptr = parsed };
        }
      }
      _ => {}
    }
    true
  })
}

/// Reads an extension GUC registered via `DefineCustom*Variable`.
#[must_use]
pub fn get_abi_guc(name: &str) -> Option<String> {
  let key = name.to_ascii_lowercase();
  GUC_STORE.with(|store| store.borrow().get(&key).map(|e| e.val.clone()))
}

fn register_entry(
  name: *const c_char,
  short_desc: *const c_char,
  default_val: String,
  target: GucTarget,
) {
  // SAFETY: `cstr_opt` guards null before reading C strings.
  let Some(name_str) = (unsafe { cstr_opt(name) }) else {
    return;
  };
  // SAFETY: `cstr_opt` guards null.
  let desc_str = unsafe { cstr_opt(short_desc) }.unwrap_or_default();
  let key = name_str.to_ascii_lowercase();
  GUC_STORE.with(|store| {
    store.borrow_mut().insert(
      key.clone(),
      RegisteredGuc {
        def: PluginGucDef {
          name: key,
          default_val: default_val.clone(),
          short_desc: desc_str,
        },
        val: default_val,
        target,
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
}

/// Callback invoked by C trampolines for `DefineCustom{Int,Real,Bool,String,Enum}Variable`.
///
/// # Safety
/// `req` must point to a valid [`DefineCustomGucReq`].
#[unsafe(export_name = "anydb_abi_define_custom_guc")]
pub unsafe extern "C" fn anydb_abi_define_custom_guc(req: *const DefineCustomGucReq) {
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
      register_entry(r.name, r.short_desc, boot.to_string(), GucTarget::Int(ptr));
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
      );
    }
    3 => {
      let ptr = r.value_addr.cast::<*mut c_char>();
      // SAFETY: `cstr_opt` guards null.
      let boot = unsafe { cstr_opt(r.str_boot) }.unwrap_or_default();
      if !ptr.is_null() {
        // SAFETY: Copies boot string into `palloc` memory and writes `*ptr`.
        unsafe {
          let buf = palloc(boot.len() + 1).cast::<u8>();
          if !buf.is_null() {
            copy_nonoverlapping(boot.as_ptr(), buf, boot.len());
            *buf.add(boot.len()) = 0;
            *ptr = buf.cast::<c_char>();
          }
        }
      }
      register_entry(r.name, r.short_desc, boot, GucTarget::Str(ptr));
    }
    _ => {
      let ptr = r.value_addr.cast::<c_int>();
      let boot = r.int_boot as c_int;
      if !ptr.is_null() {
        // SAFETY: Seeds boot enum value into extension's C int variable.
        unsafe { *ptr = boot };
      }
      register_entry(r.name, r.short_desc, boot.to_string(), GucTarget::Enum(ptr));
    }
  }
}

/// Exported PostgreSQL `GetConfigOptionByName`.
///
/// # Safety
/// `name` must be a valid C string.
#[unsafe(export_name = "GetConfigOptionByName")]
pub unsafe extern "C" fn get_config_option_by_name(
  name: *const c_char,
  _varname_out: *mut *const c_char,
  _missing_ok: bool,
) -> *const c_char {
  // SAFETY: `cstr_opt` validates non-null pointer.
  let Some(name_str) = (unsafe { cstr_opt(name) }) else {
    return null();
  };
  let Some(val) = get_abi_guc(&name_str) else {
    return null();
  };
  // SAFETY: Allocates NUL-terminated copy in current `MemoryContext`.
  unsafe {
    let buf = palloc(val.len() + 1).cast::<u8>();
    if !buf.is_null() {
      copy_nonoverlapping(val.as_ptr(), buf, val.len());
      *buf.add(val.len()) = 0;
    }
    buf.cast::<c_char>()
  }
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
  // SAFETY: `cstr_opt` checks non-null.
  let Some(name_str) = (unsafe { cstr_opt(name) }) else {
    return 0;
  };
  // SAFETY: `cstr_opt` checks non-null.
  let val_str = unsafe { cstr_opt(value) }.unwrap_or_default();
  c_int::from(set_abi_guc(&name_str, &val_str))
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
  // SAFETY: Forwards the legacy four-argument call to the full PostgreSQL 19 entry point.
  let _ = unsafe { set_config_option(name, value, context, source, 0, true, 0, false) };
}

/// Exported PostgreSQL `EmitWarningsOnPlaceholders` no-op shim.
///
/// # Safety
/// `prefix` may be null or a valid C string.
#[unsafe(export_name = "EmitWarningsOnPlaceholders")]
pub unsafe extern "C" fn emit_warnings_on_placeholders(_prefix: *const c_char) {}

/// Exported PostgreSQL `MarkGUCPrefixReserved` no-op shim.
///
/// # Safety
/// `prefix` may be null or a valid C string.
#[unsafe(export_name = "MarkGUCPrefixReserved")]
pub unsafe extern "C" fn mark_guc_prefix_reserved(_prefix: *const c_char) {}
