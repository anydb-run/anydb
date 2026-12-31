//! Conformance checks sharing one canonical `PluginSet` and `PluginRegistry` across
//! `anydb_mock_plugin` doubles and compiled-in `PgPlugin` implementations.

mod catalog;

use std::{cell::RefCell, rc::Rc};

use anydb_mock_plugin::{
  MockPlugin, MockPluginHost,
  conformance::{check_plugin_catalog_view, check_plugin_host, check_plugin_registry_view},
};
use anydb_plugin_core::{
  ErasedPlugin, ExtName, LocalPluginCallCtx, PluginFuncDef, PluginFuncHandler, PluginRegistry,
  PluginSet, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_UNDEFINED_FUNCTION, ScalarPluginFn, err_sqlstate,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginManifest,
  PluginResult, PluginScalarDispatch, PluginScope, PluginSetBuf, PluginVolatility,
  ScalarPluginFnPtr,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};

const SAMPLE_FUNC_LI: &[SpiPluginFuncDef] =
  &[
    SpiPluginFuncDef::static_scalar("sample_echo", &[SqlType::Text], SqlType::Text)
      .with_volatility(PluginVolatility::Immutable),
  ];
const SAMPLE_GUC_LI: &[PluginGucDef] =
  &[PluginGucDef::static_def("sample.guc", "on", "sample guc")];

#[derive(Clone)]
struct SamplePlugin {
  manifest: PluginManifest,
}

impl Default for SamplePlugin {
  fn default() -> Self {
    Self {
      manifest: PluginManifest::static_simple("sample", "1.0.0", "sample plugin"),
    }
  }
}

impl PgPlugin for SamplePlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    SAMPLE_FUNC_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    SAMPLE_GUC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("sample_echo") {
      return Ok(arg_li.first().map_or(OwnedDatum::Null, Datum::to_owned));
    }
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

fn mock_add_i32(arg_li: &[Datum<'_>], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  match (arg_li.first(), arg_li.get(1)) {
    (Some(Datum::Int4(a)), Some(Datum::Int4(b))) => Ok(OwnedDatum::Int4(a + b)),
    _ => Err(PluginErr::UnsupportedType(
      "expected two int4 values".into(),
    )),
  }
}

fn build_mock_plugin() -> PluginResult<MockPlugin> {
  let manifest = PluginManifest::static_simple("mock_demo", "1.0.0", "mock plugin");
  let add_fn =
    SpiPluginFuncDef::static_scalar("mock_add", &[SqlType::Int4, SqlType::Int4], SqlType::Int4)
      .with_volatility(PluginVolatility::Immutable);
  Ok(
    MockPlugin::new(manifest)
      .with_scalar(add_fn, mock_add_i32)
      .with_guc(PluginGucDef::static_def("mock_demo.flag", "on", "mock guc")),
  )
}

#[test]
fn registry_and_local_ctx_satisfy_spi_conformance() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let tenant_id = TenantId::new(1).expect("non-zero");
  let db_id = DatabaseId::new(2);
  let scope = PluginScope::new(tenant_id, db_id);
  let mut ctx = LocalPluginCallCtx::new(&mut guc_map).with_scope(scope);
  PluginHost::set_guc(&mut ctx, "sample.guc", "on");
  assert_eq!(
    PluginHost::get_guc(&ctx, "sample.guc").as_deref(),
    Some("on")
  );
  assert_eq!(PluginHost::tenant_id(&ctx), tenant_id);
  assert_eq!(PluginHost::db_id(&ctx), db_id);
  assert!(matches!(
    PluginHost::exec_sql(&mut ctx, "SELECT 1", true, 1),
    Err(PluginErr::Diag(diag)) if diag.sqlstate == "0A000"
  ));

  let mut mock_host = MockPluginHost::new(tenant_id, db_id);
  check_plugin_host(&mut mock_host, tenant_id, db_id).expect("host conformance");

  // Both SamplePlugin and MockPlugin populate the same real PluginRegistry via PluginSet.
  let set = PluginSet::new()
    .with_plugin(SamplePlugin::default())
    .with_plugin_factory(|| build_mock_plugin().expect("build mock plugin"));
  let mut reg = PluginRegistry::new();
  set.populate(&mut reg).expect("populate shared plugin set");
  reg.set_scope(scope);

  assert!(
    reg
      .install_builtin_with_host("sample", Default::default(), Some(&mut mock_host))
      .expect("install sample")
  );
  assert!(
    reg
      .install_builtin_with_host("mock_demo", Default::default(), Some(&mut mock_host))
      .expect("install mock_demo")
  );

  let sample_def = reg.resolve_func("sample_echo", 1).expect("sample_echo");
  assert_eq!(
    sample_def
      .invoke_scalar(&[Datum::Text("ok")], &mut ctx)
      .expect("invoke sample_echo"),
    OwnedDatum::Text("ok".into())
  );

  let mock_def = reg.resolve_func("mock_add", 2).expect("mock_add");
  assert_eq!(
    mock_def
      .invoke_scalar(&[Datum::Int4(10), Datum::Int4(32)], &mut mock_host)
      .expect("invoke mock_add"),
    OwnedDatum::Int4(42)
  );
  assert_eq!(mock_host.get_guc("mock_demo.flag").as_deref(), Some("on"));

  check_plugin_catalog_view(
    &reg,
    "sample",
    "sample_echo",
    &[SqlType::Text],
    "sample.guc",
  )
  .expect("sample catalog view conformance");
  check_plugin_catalog_view(
    &reg,
    "mock_demo",
    "mock_add",
    &[SqlType::Int4, SqlType::Int4],
    "mock_demo.flag",
  )
  .expect("mock catalog view conformance");
  check_plugin_registry_view(
    &mut reg,
    "sample",
    "sample_echo",
    &[SqlType::Text],
    "sample.guc",
    scope,
  )
  .expect("registry view conformance");

  assert!(
    reg
      .drop_extension_with_host("mock_demo", false, Some(&mut mock_host))
      .expect("drop mock_demo")
  );
}

const PARITY_ADD: &str = "parity_add";
const PARITY_ADD_NON_STRICT: &str = "parity_add_ns";
const PARITY_FAIL: &str = "parity_fail";
const PARITY_GHOST: &str = "parity_ghost";

const PARITY_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar(PARITY_ADD, &[SqlType::Int4, SqlType::Int4], SqlType::Int4),
  SpiPluginFuncDef::static_scalar(
    PARITY_ADD_NON_STRICT,
    &[SqlType::Int4, SqlType::Int4],
    SqlType::Int4,
  )
  .with_strict(false),
  SpiPluginFuncDef::static_scalar(PARITY_FAIL, &[SqlType::Int4], SqlType::Int4),
  SpiPluginFuncDef::static_scalar(PARITY_GHOST, &[SqlType::Int4], SqlType::Int4),
];

/// Hostless pointer table aligned one-to-one with `PARITY_FUNC_LI`.
const PARITY_PTR_LI: [Option<ScalarPluginFnPtr>; PARITY_FUNC_LI.len()] = [
  Some(scalar_add),
  Some(scalar_add),
  Some(scalar_fail),
  None, // parity_ghost only resolves through the host-dependent path.
];

/// Pure hostless scalar mirrored by the mock double and the pointer closure paths.
fn scalar_add(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  match (arg_li.first(), arg_li.get(1)) {
    (Some(Datum::Int4(a)), Some(Datum::Int4(b))) => Ok(OwnedDatum::Int4(a + b)),
    _ => Err(PluginErr::UnsupportedType(
      "expected two int4 values".into(),
    )),
  }
}

/// Pure hostless scalar raising one SQLSTATE-tagged diagnostic.
fn scalar_fail(_arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Err(PluginErr::diag(
    SQLSTATE_DIVISION_BY_ZERO,
    "parity division by zero",
  ))
}

/// Mock handler mirroring `scalar_add` under the host abort contract.
pub(crate) fn mock_parity_add(arg_li: &[Datum<'_>], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  scalar_add(arg_li)
}

/// Mock handler mirroring `scalar_fail` under the host abort contract.
fn mock_parity_fail(arg_li: &[Datum<'_>], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  scalar_fail(arg_li)
}

/// Resolves one parity descriptor by canonical function name.
fn parity_spi(name: &str) -> SpiPluginFuncDef {
  PARITY_FUNC_LI
    .iter()
    .find(|spi| spi.name.as_ref() == name)
    .cloned()
    .expect("parity function descriptor registered")
}

/// Builds the mock double exporting every parity function it can resolve;
/// `parity_ghost` stays unregistered so unknown names resolve to `NotFound`.
fn build_parity_mock() -> MockPlugin {
  let manifest = PluginManifest::static_simple("parity_mock", "1.0.0", "parity double");
  MockPlugin::new(manifest)
    .with_scalar(parity_spi(PARITY_ADD), mock_parity_add)
    .with_scalar(parity_spi(PARITY_ADD_NON_STRICT), mock_parity_add)
    .with_scalar(parity_spi(PARITY_FAIL), mock_parity_fail)
}

/// Resolves the pure scalar handler backing `name`, ignoring ASCII case.
fn parity_handler(name: &str) -> Option<ScalarPluginFnPtr> {
  if name.eq_ignore_ascii_case(PARITY_ADD) || name.eq_ignore_ascii_case(PARITY_ADD_NON_STRICT) {
    return Some(scalar_add);
  }
  if name.eq_ignore_ascii_case(PARITY_FAIL) {
    return Some(scalar_fail);
  }
  None
}

/// `PgPlugin` exporting the parity functions with hostless static dispatch when
/// `hostless` is set, and host-dependent dispatch through `invoke_scalar` otherwise.
struct ParityPlugin {
  manifest: PluginManifest,
  hostless: bool,
}

impl ParityPlugin {
  fn new(name: &'static str, hostless: bool) -> Self {
    Self {
      manifest: PluginManifest::static_simple(name, "1.0.0", "parity plugin"),
      hostless,
    }
  }
}

impl PgPlugin for ParityPlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    PARITY_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    if !self.hostless {
      return None;
    }
    PARITY_PTR_LI
      .get(func_idx)
      .copied()
      .flatten()
      .map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    match parity_handler(name) {
      Some(handler) => handler(arg_li),
      None => Err(PluginErr::NotFound(name.into())),
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

/// Erases a parity plugin into the shared registry handle type.
fn erase_parity(plugin: ParityPlugin) -> Rc<RefCell<dyn ErasedPlugin>> {
  Rc::new(RefCell::new(plugin))
}

/// Builds the executable definition for `name` exactly as registry registration does.
fn parity_def(plugin: &Rc<RefCell<dyn ErasedPlugin>>, name: &str) -> PluginFuncDef {
  let (idx, spi) = PARITY_FUNC_LI
    .iter()
    .enumerate()
    .find(|(_, spi)| spi.name.as_ref() == name)
    .expect("parity function descriptor registered");
  let dispatch = if spi.returns_set {
    None
  } else {
    plugin.borrow().scalar_dispatch(idx)
  };
  PluginFuncDef::from_spi_plugin(spi, dispatch, plugin)
}

/// Builds a closure-backed definition mirroring the host-aware `invoke_scalar` contract.
fn parity_closure_def(
  name: &str,
  arg_ty_li: Vec<SqlType>,
  handler: ScalarPluginFnPtr,
) -> PluginFuncDef {
  let closure: ScalarPluginFn = Rc::new(move |arg_li, host| {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    handler(arg_li)
  });
  PluginFuncDef::scalar(name, arg_ty_li, SqlType::Int4, closure)
}

/// Scalar invocation surface compared for behavioral parity.
enum ScalarSurface<'a> {
  /// Mock double resolved by canonical function name.
  Mock {
    plugin: &'a MockPlugin,
    name: &'a str,
  },
  /// Executable definition built by `PluginFuncDef`.
  Def(&'a PluginFuncDef),
}

impl ScalarSurface<'_> {
  fn invoke(&self, arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
    match self {
      Self::Mock { plugin, name } => {
        <MockPlugin as PgPlugin>::invoke_scalar(*plugin, name, arg_li, host)
      }
      Self::Def(def) => def.invoke_scalar(arg_li, host),
    }
  }
}

/// Invokes every surface and asserts all of them agree with the first one.
fn invoke_all(
  surface_li: &[(&str, ScalarSurface<'_>)],
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let mut it = surface_li.iter();
  let (base_label, base) = it.next().expect("at least one parity surface");
  let base_out = base.invoke(arg_li, host);
  for (label, surface) in it {
    assert_eq!(
      surface.invoke(arg_li, host),
      base_out,
      "{label} diverged from {base_label} for {arg_li:?}"
    );
  }
  base_out
}

#[test]
fn scalar_dispatch_surfaces_match_mock_values() {
  let mock = build_parity_mock();
  let hostless_plugin = erase_parity(ParityPlugin::new("parity_ptr", true));
  let host_plugin = erase_parity(ParityPlugin::new("parity_host", false));

  let ptr_add = parity_def(&hostless_plugin, PARITY_ADD);
  let host_add = parity_def(&host_plugin, PARITY_ADD);
  let closure_add = parity_closure_def(PARITY_ADD, vec![SqlType::Int4, SqlType::Int4], scalar_add);
  assert!(matches!(
    ptr_add.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Ptr(_))
  ));
  assert!(matches!(host_add.handler, PluginFuncHandler::ScalarHost(_)));
  assert!(matches!(closure_add.handler, PluginFuncHandler::Scalar(_)));

  let add_surface_li = [
    (
      "mock",
      ScalarSurface::Mock {
        plugin: &mock,
        name: PARITY_ADD,
      },
    ),
    ("scalar_ptr", ScalarSurface::Def(&ptr_add)),
    ("scalar_host", ScalarSurface::Def(&host_add)),
    ("scalar_closure", ScalarSurface::Def(&closure_add)),
  ];
  let mut ctx = LocalPluginCallCtx::default();
  assert_eq!(
    invoke_all(
      &add_surface_li,
      &[Datum::Int4(20), Datum::Int4(22)],
      &mut ctx
    ),
    Ok(OwnedDatum::Int4(42))
  );
  assert_eq!(
    invoke_all(
      &add_surface_li,
      &[Datum::Text("x"), Datum::Text("y")],
      &mut ctx
    ),
    Err(PluginErr::UnsupportedType(
      "expected two int4 values".into()
    ))
  );
  assert_eq!(
    invoke_all(&add_surface_li, &[Datum::Null, Datum::Int4(3)], &mut ctx),
    Ok(OwnedDatum::Null)
  );

  let ptr_add_ns = parity_def(&hostless_plugin, PARITY_ADD_NON_STRICT);
  let host_add_ns = parity_def(&host_plugin, PARITY_ADD_NON_STRICT);
  let closure_add_ns = parity_closure_def(
    PARITY_ADD_NON_STRICT,
    vec![SqlType::Int4, SqlType::Int4],
    scalar_add,
  )
  .with_strict(false);
  let add_ns_surface_li = [
    (
      "mock",
      ScalarSurface::Mock {
        plugin: &mock,
        name: PARITY_ADD_NON_STRICT,
      },
    ),
    ("scalar_ptr", ScalarSurface::Def(&ptr_add_ns)),
    ("scalar_host", ScalarSurface::Def(&host_add_ns)),
    ("scalar_closure", ScalarSurface::Def(&closure_add_ns)),
  ];
  assert_eq!(
    invoke_all(&add_ns_surface_li, &[Datum::Null, Datum::Int4(3)], &mut ctx),
    Err(PluginErr::UnsupportedType(
      "expected two int4 values".into()
    ))
  );

  let ptr_fail = parity_def(&hostless_plugin, PARITY_FAIL);
  let host_fail = parity_def(&host_plugin, PARITY_FAIL);
  let closure_fail = parity_closure_def(PARITY_FAIL, vec![SqlType::Int4], scalar_fail);
  assert!(matches!(
    ptr_fail.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Ptr(_))
  ));
  let fail_surface_li = [
    (
      "mock",
      ScalarSurface::Mock {
        plugin: &mock,
        name: PARITY_FAIL,
      },
    ),
    ("scalar_ptr", ScalarSurface::Def(&ptr_fail)),
    ("scalar_host", ScalarSurface::Def(&host_fail)),
    ("scalar_closure", ScalarSurface::Def(&closure_fail)),
  ];
  assert_eq!(
    invoke_all(&fail_surface_li, &[Datum::Int4(1)], &mut ctx),
    Err(PluginErr::diag(
      SQLSTATE_DIVISION_BY_ZERO,
      "parity division by zero"
    ))
  );
}

#[test]
fn scalar_dispatch_surfaces_match_mock_errors() {
  let mock = build_parity_mock();
  let hostless_plugin = erase_parity(ParityPlugin::new("parity_ptr", true));
  let host_plugin = erase_parity(ParityPlugin::new("parity_host", false));
  let ptr_add = parity_def(&hostless_plugin, PARITY_ADD);
  let host_add = parity_def(&host_plugin, PARITY_ADD);
  let closure_add = parity_closure_def(PARITY_ADD, vec![SqlType::Int4, SqlType::Int4], scalar_add);
  let mut ctx = LocalPluginCallCtx::default();

  // MockPlugin surfaces a typed arity error; PluginFuncDef normalizes the same
  // rejection into an undefined-function diagnostic.
  assert_eq!(
    <MockPlugin as PgPlugin>::invoke_scalar(&mock, PARITY_ADD, &[Datum::Int4(1)], &mut ctx),
    Err(PluginErr::arity_mismatch(2, 1))
  );
  for (label, def) in [
    ("scalar_ptr", &ptr_add),
    ("scalar_host", &host_add),
    ("scalar_closure", &closure_add),
  ] {
    let err = def
      .invoke_scalar(&[Datum::Int4(1)], &mut ctx)
      .expect_err("arity mismatch must be rejected");
    assert_eq!(err_sqlstate(&err), SQLSTATE_UNDEFINED_FUNCTION, "{label}");
    assert!(
      err.to_string().contains("does not accept 1 arguments"),
      "{label} arity diagnostic: {err}"
    );
  }

  // Unknown names surface the same NotFound error, including hostless plugins
  // that fall back to ScalarHost when scalar_dispatch returns None.
  let ghost_host = parity_def(&host_plugin, PARITY_GHOST);
  let ghost_fallback = parity_def(&hostless_plugin, PARITY_GHOST);
  assert!(matches!(
    ghost_fallback.handler,
    PluginFuncHandler::ScalarHost(_)
  ));
  assert_eq!(
    ScalarSurface::Mock {
      plugin: &mock,
      name: PARITY_GHOST,
    }
    .invoke(&[Datum::Int4(1)], &mut ctx),
    Err(PluginErr::NotFound(PARITY_GHOST.into()))
  );
  for (label, def) in [
    ("scalar_host", &ghost_host),
    ("hostless_fallback", &ghost_fallback),
  ] {
    assert_eq!(
      ScalarSurface::Def(def).invoke(&[Datum::Int4(1)], &mut ctx),
      Err(PluginErr::NotFound(PARITY_GHOST.into())),
      "{label}"
    );
  }

  // Cancellation is honored by every host-aware surface.
  let source = AbortSource::new();
  source.abort();
  let mut aborted_ctx = LocalPluginCallCtx::default().with_abort_token(source.token());
  assert!(PluginHost::is_aborted(&aborted_ctx));
  let abort_arg_li = [Datum::Int4(20), Datum::Int4(22)];
  assert_eq!(
    ScalarSurface::Mock {
      plugin: &mock,
      name: PARITY_ADD,
    }
    .invoke(&abort_arg_li, &mut aborted_ctx),
    Err(PluginErr::Aborted)
  );
  for (label, surface) in [
    ("scalar_host", ScalarSurface::Def(&host_add)),
    ("scalar_closure", ScalarSurface::Def(&closure_add)),
  ] {
    assert_eq!(
      surface.invoke(&abort_arg_li, &mut aborted_ctx),
      Err(PluginErr::Aborted),
      "{label}"
    );
  }
  // The hostless pointer never observes `PluginHost`, so callers enforce
  // cancellation before dispatching into `ScalarPtr`.
  assert_eq!(
    ScalarSurface::Def(&ptr_add).invoke(&abort_arg_li, &mut aborted_ctx),
    Ok(OwnedDatum::Int4(42))
  );
}
