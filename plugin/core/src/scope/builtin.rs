//! Shared compiled-in extension descriptors and immutable catalog state.

use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginSetBuf, PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{PluginFuncDef, normalize_ext_name},
  name::{ExtName, NameFold},
  registry::FuncSig,
};

/// Object-safe erasure adapter over generic [`PgPlugin`] providers stored in [`BuiltinCatalog`].
pub trait ErasedPlugin {
  /// Extension manifest metadata.
  fn manifest(&self) -> &PluginManifest;
  /// SQL functions exported on install.
  fn func_li(&self) -> &[SpiPluginFuncDef];
  /// SQL operators exported on install.
  fn op_li(&self) -> &[PluginOpDef];
  /// Custom SQL types exported on install.
  fn type_li(&self) -> &[PluginTypeDef];
  /// Custom GUCs exported on install.
  fn guc_li(&self) -> &[PluginGucDef];
  /// Custom index access methods exported on install.
  fn index_am_li(&self) -> &[PluginIndexAmDef];
  /// Lifecycle hook executed during `CREATE EXTENSION`.
  fn on_install(&mut self, host: &mut dyn PluginHost) -> PluginResult<()>;
  /// Lifecycle hook executed during `DROP EXTENSION`.
  fn on_drop(&mut self, host: &mut dyn PluginHost) -> PluginResult<()>;
  /// Optional static scalar dispatch target for `func_li()[func_idx]`.
  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch>;
  /// Invokes one exported scalar function by canonical name.
  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum>;
  /// Invokes one exported set-returning function into `out`.
  fn invoke_set(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()>;
}

impl<P: PgPlugin + ?Sized> ErasedPlugin for P {
  fn manifest(&self) -> &PluginManifest {
    PgPlugin::manifest(self)
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    PgPlugin::func_li(self)
  }

  fn op_li(&self) -> &[PluginOpDef] {
    PgPlugin::op_li(self)
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    PgPlugin::type_li(self)
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    PgPlugin::guc_li(self)
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    PgPlugin::index_am_li(self)
  }

  fn on_install(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    PgPlugin::on_install(self, host)
  }

  fn on_drop(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    PgPlugin::on_drop(self, host)
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    PgPlugin::scalar_dispatch(self, func_idx)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    PgPlugin::invoke_scalar(self, name, arg_li, host)
  }

  fn invoke_set(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    PgPlugin::invoke_set(self, name, arg_li, host, out)
  }
}

/// Shared read-only runtime lookup maps built once per compiled-in extension.
#[derive(Clone, Debug, Default)]
pub struct BuiltinExtState {
  pub(crate) func_map: HashMap<ExtName, Vec<Rc<PluginFuncDef>>>,
  pub(crate) op_map: HashMap<ExtName, Vec<Rc<PluginOpDef>>>,
  pub(crate) type_map: HashMap<ExtName, PluginTypeDef>,
  pub(crate) guc_map: HashMap<ExtName, String>,
  pub(crate) guc_def_map: HashMap<ExtName, PluginGucDef>,
  pub(crate) index_am_map: HashMap<ExtName, PluginIndexAmDef>,
}

/// Single compiled-in extension entry backed by a shared [`PgPlugin`] instance.
#[derive(Clone)]
pub struct BuiltinEntry {
  /// Extension manifest metadata.
  pub manifest: PluginManifest,
  /// Shared functions contributed by the extension.
  pub func_li: Vec<Rc<PluginFuncDef>>,
  /// Shared operators contributed by the extension.
  pub op_li: Vec<Rc<PluginOpDef>>,
  /// Custom types contributed by the extension.
  pub type_li: Vec<PluginTypeDef>,
  /// Custom GUC parameters contributed by the extension.
  pub guc_li: Vec<PluginGucDef>,
  /// Index access methods and operator classes contributed by the extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Canonical SPI plugin instance supplying lifecycle hooks and handlers.
  pub plugin: Rc<RefCell<dyn ErasedPlugin>>,
  /// Shared read-only descriptor sets recorded by installed extensions.
  pub contribution: Rc<BuiltinContribution>,
  /// Pre-indexed read-only runtime maps shared across database scopes.
  pub shared_state: Rc<BuiltinExtState>,
}

/// Shared read-only descriptor sets contributed by one compiled-in extension.
#[derive(Debug, PartialEq, Eq)]
pub struct BuiltinContribution {
  /// Lower-case function names registered by the extension.
  pub func_name_li: Rc<[String]>,
  /// Exact function signatures owned by the extension.
  pub func_sig_li: Rc<[FuncSig]>,
  /// Lower-case type names registered by the extension.
  pub type_name_li: Rc<[String]>,
  /// Shared operator descriptors owned by the extension.
  pub op_def_li: Rc<[Rc<PluginOpDef>]>,
  /// Lower-case GUC names registered by the extension.
  pub guc_name_li: Rc<[String]>,
  /// Index access methods and opclasses contributed by the extension.
  pub index_am_li: Rc<[PluginIndexAmDef]>,
}

/// Shared catalog of compiled-in extensions, cloned cheaply across query views.
#[derive(Clone, Default)]
pub struct BuiltinCatalog {
  entry_map: Rc<HashMap<ExtName, BuiltinEntry>>,
}

impl BuiltinCatalog {
  /// Empty catalog.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry_map: Rc::new(HashMap::new()),
    }
  }

  /// Registers or replaces a compiled-in [`PgPlugin`] instance in the catalog.
  pub fn register(&mut self, plugin: Rc<RefCell<dyn ErasedPlugin>>) {
    let borrowed = plugin.borrow();
    let mut manifest = borrowed.manifest().clone();
    let key = normalize_ext_name(manifest.name.as_ref());
    manifest.name = Cow::Owned(key.clone());
    let func_li = borrowed
      .func_li()
      .iter()
      .enumerate()
      .map(|(idx, spi_fn)| {
        let dispatch = if spi_fn.returns_set {
          None
        } else {
          borrowed.scalar_dispatch(idx)
        };
        Rc::new(PluginFuncDef::from_spi_plugin(spi_fn, dispatch, &plugin))
      })
      .collect::<Vec<_>>();
    let op_li = borrowed
      .op_li()
      .iter()
      .cloned()
      .map(Rc::new)
      .collect::<Vec<_>>();
    let type_li = borrowed
      .type_li()
      .iter()
      .map(|ty| {
        let mut owned = ty.clone();
        owned.name = Cow::Owned(ty.name.to_ascii_lowercase());
        owned
      })
      .collect::<Vec<_>>();
    let guc_li = borrowed
      .guc_li()
      .iter()
      .map(|guc| {
        let mut owned = guc.clone();
        owned.name = Cow::Owned(guc.name.to_ascii_lowercase());
        owned
      })
      .collect::<Vec<_>>();
    let index_am_li = borrowed.index_am_li().to_vec();
    drop(borrowed);
    let mut func_name_li = Vec::new();
    let mut func_sig_li = Vec::with_capacity(func_li.len());
    for func in &func_li {
      if !func_name_li
        .iter()
        .any(|name: &String| name == func.name.as_ref())
      {
        func_name_li.push(func.name.to_string());
      }
      func_sig_li.push(FuncSig {
        name: func.name.to_string(),
        arg_ty_li: func.arg_ty_li.to_vec(),
        variadic: func.variadic,
      });
    }
    let contribution = Rc::new(BuiltinContribution {
      func_name_li: Rc::from(func_name_li),
      func_sig_li: Rc::from(func_sig_li),
      type_name_li: Rc::from(
        type_li
          .iter()
          .map(|ty| ty.name.to_string())
          .collect::<Vec<_>>(),
      ),
      op_def_li: Rc::from(op_li.as_slice()),
      guc_name_li: Rc::from(
        guc_li
          .iter()
          .map(|guc| guc.name.to_string())
          .collect::<Vec<_>>(),
      ),
      index_am_li: Rc::from(index_am_li.as_slice()),
    });
    let mut shared = BuiltinExtState::default();
    for func in &func_li {
      let entry = shared
        .func_map
        .entry(ExtName::lower(func.name.as_ref()))
        .or_default();
      if !entry
        .iter()
        .any(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
      {
        entry.push(Rc::clone(func));
      }
    }
    for op in &op_li {
      let entry = shared
        .op_map
        .entry(ExtName::lower(op.symbol.as_ref()))
        .or_default();
      if !entry
        .iter()
        .any(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
      {
        entry.push(Rc::clone(op));
      }
    }
    for ty in &type_li {
      shared.type_map.insert(ExtName::lower(&ty.name), ty.clone());
    }
    for guc in &guc_li {
      let guc_key = ExtName::lower(&guc.name);
      shared
        .guc_map
        .entry(guc_key.clone())
        .or_insert_with(|| guc.default_val.to_string());
      shared.guc_def_map.insert(guc_key, guc.clone());
    }
    for am in &index_am_li {
      let am_key = ExtName::lower(&am.name);
      let entry = shared
        .index_am_map
        .entry(am_key.clone())
        .or_insert_with(|| PluginIndexAmDef {
          name: Cow::Owned(am_key.as_str().to_owned()),
          opclass_li: Cow::Owned(Vec::new()),
        });
      for opclass in am.opclass_li.iter() {
        if !entry.opclass_li.contains(opclass) {
          entry.opclass_li.to_mut().push(opclass.clone());
        }
      }
    }
    let entry = BuiltinEntry {
      manifest,
      func_li,
      op_li,
      type_li,
      guc_li,
      index_am_li,
      plugin,
      contribution,
      shared_state: Rc::new(shared),
    };
    Rc::make_mut(&mut self.entry_map).insert(ExtName::new(&key), entry);
  }

  /// Looks up a built-in extension entry by normalized name.
  #[must_use]
  pub fn get(&self, key: &str) -> Option<&BuiltinEntry> {
    let folded = NameFold::canonical(key);
    self.entry_map.get(folded.as_str())
  }

  /// Whether `key` exists in the catalog.
  #[must_use]
  pub fn contains(&self, key: &str) -> bool {
    self.get(key).is_some()
  }

  /// Number of compiled-in extension entries.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry_map.len()
  }

  /// Whether no built-in extensions are registered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }

  /// Iterates every `(ExtName, &BuiltinEntry)` pair.
  pub fn iter(&self) -> impl Iterator<Item = (&ExtName, &BuiltinEntry)> {
    self.entry_map.iter()
  }
}
