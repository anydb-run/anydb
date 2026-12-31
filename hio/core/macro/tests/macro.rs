//! Integration and compile-diagnostic verification for `hio_macro`.

#![expect(
  clippy::disallowed_methods,
  clippy::disallowed_macros,
  reason = "the macro test compiles and runs snippets with the real rustc binary and reports a skipped host"
)]

use std::{
  env::{consts::EXE_SUFFIX, temp_dir, var_os},
  ffi::OsString,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::{Command, Output, id},
  sync::OnceLock,
};

/// Stub `hio` / `hio_mock` facade used to compile macro expansions without the runtime crates.
///
/// The macro emits absolute `::hio` paths for hygiene and reaches the mock
/// driver through the facade runtime module, so the stub publishes itself under
/// those extern-prelude names through `extern crate self` aliases instead of
/// local modules.
const STUB_SRC: &str = r#"
extern crate self as hio;
extern crate self as hio_alt;
extern crate self as hio_mock;

use std::{
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

#[derive(Clone, Copy)]
pub struct CoreCtx {
  pub core_idx: usize,
}

pub struct DriverCfg;

pub trait IoDriver {}

pub trait Clock {}

/// Minimal single-poll executor for futures that never suspend.
pub fn __block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(val) = fut.as_mut().poll(&mut cx) {
      return val;
    }
  }
}

/// Runtime helpers the macro entry points call, reachable as `<krate>::rt`.
pub mod rt {
  use std::{future::Future, io, rc::Rc};

  use super::{Clock, CoreCtx, DriverCfg, IoDriver};

  #[derive(Clone, Copy)]
  pub enum Spec {
    Cnt(usize),
    All,
    Perf,
  }

  pub const fn __macro_core_cnt(cnt: usize) -> Spec {
    Spec::Cnt(cnt)
  }

  pub const fn __macro_core_all() -> Spec {
    Spec::All
  }

  pub const fn __macro_core_perf() -> Spec {
    Spec::Perf
  }

  pub fn __macro_mock_cfg() -> DriverCfg {
    DriverCfg
  }

  pub fn __macro_mock_driver(
    cfg: &DriverCfg,
  ) -> io::Result<(Rc<super::MockDriver>, ())> {
    super::MockDriver::new(cfg)
  }

  pub fn __macro_mock_block_on<D, F>(_driver: Rc<D>, fut: F) -> F::Output
  where
    D: IoDriver + Clock,
    F: Future,
  {
    super::__block_on(fut)
  }

  pub fn __macro_run_master<F, Fut, R>(_perf_core: bool, f: F) -> R
  where
    F: FnOnce(CoreCtx) -> Fut,
    Fut: Future<Output = R>,
  {
    super::__block_on(f(CoreCtx { core_idx: 0 }))
  }

  pub fn __macro_run_each<F, Fut, R>(spec: Spec, f: F) -> io::Result<Vec<R>>
  where
    F: Fn(CoreCtx) -> Fut + Sync,
    Fut: Future<Output = R>,
    R: Send,
  {
    let cnt = match spec {
      Spec::Cnt(cnt) => cnt,
      Spec::All => 2,
      Spec::Perf => 1,
    };
    Ok(
      (0..cnt)
        .map(|idx| super::__block_on(f(CoreCtx { core_idx: idx })))
        .collect(),
    )
  }
}

/// Deterministic mock driver the `mock = true` snippets link as `::hio_mock::MockDriver`.
pub struct MockDriver;

impl IoDriver for MockDriver {}

impl Clock for MockDriver {}

impl MockDriver {
  pub fn new(_cfg: &DriverCfg) -> std::io::Result<(Rc<Self>, ())> {
    Ok((Rc::new(Self), ()))
  }
}
"#;

/// Returns the configured `rustc` executable, falling back to `PATH` lookup.
fn rustc_bin() -> OsString {
  var_os("RUSTC").unwrap_or_else(|| OsString::from("rustc"))
}

/// Whether this host can run the compiler the snippet tests drive.
///
/// A cross-compiled test binary also runs on pure run hosts without a Rust
/// toolchain, where compiling a snippet is impossible rather than failing.
fn rustc_ready() -> bool {
  Command::new(rustc_bin())
    .arg("--version")
    .output()
    .is_ok_and(|out| out.status.success())
}

/// Reports `test` as skipped when no compiler is present.
fn skip_without_rustc(test: &str) -> bool {
  if rustc_ready() {
    return false;
  }
  eprintln!("skip {test}: rustc is not available on this host");
  true
}

/// One rejected attribute case: name, source, expected diagnostic, expected span.
type DiagnosticCase = (&'static str, &'static str, &'static str, &'static str);

/// Platform suffix of a procedural-macro dynamic library.
fn macro_lib_suffix() -> &'static str {
  if cfg!(target_os = "macos") {
    "dylib"
  } else if cfg!(target_os = "windows") {
    "dll"
  } else {
    "so"
  }
}

/// Resolves the `rust-lld.exe` bundled with the active toolchain.
///
/// Standalone `rustc` linking through MSVC's `link.exe` needs BuildTools DLLs such as
/// `mspdbcore.dll` on `PATH`; the bundled linker does not.
#[cfg(all(target_os = "windows", target_env = "msvc"))]
fn msvc_rust_lld() -> Option<&'static Path> {
  static CACHE: OnceLock<Option<PathBuf>> = OnceLock::new();
  CACHE
    .get_or_init(|| {
      let out = Command::new(rustc_bin())
        .arg("--print")
        .arg("sysroot")
        .output()
        .ok()?;
      let sysroot = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
      let out = Command::new(rustc_bin()).arg("-vV").output().ok()?;
      let ver = String::from_utf8_lossy(&out.stdout);
      let host = ver
        .lines()
        .find_map(|line| line.strip_prefix("host: "))?
        .trim();
      let path = sysroot
        .join("lib")
        .join("rustlib")
        .join(host)
        .join("bin")
        .join("rust-lld.exe");
      path.is_file().then_some(path)
    })
    .as_deref()
}

/// Makes `rustc` link through its bundled `lld-link`.
#[cfg(all(target_os = "windows", target_env = "msvc"))]
fn apply_linker(cmd: &mut Command) {
  if let Some(lld) = msvc_rust_lld() {
    cmd
      .arg("-C")
      .arg("linker-flavor=lld-link")
      .arg("-C")
      .arg(format!("linker={}", lld.display()));
  }
}

/// No-op: every other target links correctly with the default toolchain linker.
#[cfg(not(all(target_os = "windows", target_env = "msvc")))]
fn apply_linker(_cmd: &mut Command) {}

/// Builds `hio_macro` from source once per test process so snippets never link a stale artifact.
fn build_macro_lib() -> PathBuf {
  static CACHE: OnceLock<PathBuf> = OnceLock::new();
  CACHE
    .get_or_init(|| {
      let manifest_dir =
        var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR is set for integration tests");
      let src_path = PathBuf::from(manifest_dir).join("src").join("lib.rs");
      let dir = temp_dir().join(format!("hio-macro-lib-{}", id()));
      let _ = remove_dir_all(&dir);
      create_dir_all(&dir).expect("create macro scratch dir");
      let out_path = dir.join(format!("libhio_macro.{}", macro_lib_suffix()));
      let mut cmd = Command::new(rustc_bin());
      apply_linker(&mut cmd);
      let output = cmd
        .arg("--crate-name")
        .arg("hio_macro")
        .arg("--edition")
        .arg("2024")
        .arg("--crate-type")
        .arg("proc-macro")
        .arg("--extern")
        .arg("proc_macro")
        .arg("-o")
        .arg(&out_path)
        .arg(&src_path)
        .output()
        .expect("invoke rustc on hio_macro sources");
      assert!(
        output.status.success(),
        "failed to build hio_macro for tests:\n{}",
        String::from_utf8_lossy(&output.stderr)
      );
      out_path
    })
    .clone()
}

/// Compiles `src` with `hio_macro` linked as an extern crate, returning the rustc output.
fn run_rustc_snippet(macro_lib: &Path, src: &str, name: &str) -> Output {
  let (output, _, dir) = compile_snippet(macro_lib, src, name, "lib");
  let _ = remove_dir_all(&dir);
  output
}

/// Compiles `src` and returns `(rustc output, artifact path, scratch dir)`.
fn compile_snippet(
  macro_lib: &Path,
  src: &str,
  name: &str,
  crate_type: &str,
) -> (Output, PathBuf, PathBuf) {
  let dir = temp_dir().join(format!("hio-macro-test-{}-{name}", id()));
  let _ = remove_dir_all(&dir);
  create_dir_all(&dir).expect("create scratch dir");
  let src_path = dir.join(format!("{name}.rs"));
  let out_path = dir.join(if crate_type == "bin" {
    format!("{name}{EXE_SUFFIX}")
  } else {
    format!("lib{name}.rlib")
  });
  write(&src_path, src).expect("write snippet");

  let mut cmd = Command::new(rustc_bin());
  apply_linker(&mut cmd);
  let output = cmd
    .arg("--edition")
    .arg("2024")
    .arg("--crate-type")
    .arg(crate_type)
    .arg("--extern")
    .arg(format!("hio_macro={}", macro_lib.display()))
    .arg("-o")
    .arg(&out_path)
    .arg(&src_path)
    .output()
    .expect("invoke rustc");
  (output, out_path, dir)
}

/// Compiles every valid attribute combination against the stub facade.
#[test]
fn macro_valid_attr_combo_expands_and_compiles() {
  if skip_without_rustc("macro_valid_attr_combo_expands_and_compiles") {
    return;
  }
  let macro_lib = build_macro_lib();
  let src = format!(
    r##"{STUB_SRC}

// core_cnt omitted + mode omitted (master), no parameter, unit return.
#[hio_macro::main]
async fn v_default() {{}}

// Mode selected while `core_cnt` stays omitted.
#[hio_macro::main(mode = "each")]
async fn v_default_each() {{}}

// Explicit count in symmetric per-core mode.
#[hio_macro::main(core_cnt = 3, mode = "each")]
pub(crate) async fn v_cnt_each(ctx: hio::CoreCtx) -> std::io::Result<()> {{
  let _ = ctx;
  Ok(())
}}

#[hio_macro::main(core_cnt = "all", mode = "each")]
async fn v_all_each(ctx: hio::CoreCtx) {{
  let _ = ctx;
}}

// `"p_core"` in both modes with a generic error payload.
#[hio_macro::main(core_cnt = "p_core", mode = "master")]
async fn v_perf_master() -> Result<usize, &'static str> {{
  Ok(1)
}}

#[hio_macro::main(core_cnt = "p_core", mode = "each")]
async fn v_perf_each(ctx: hio::CoreCtx) -> Result<usize, &'static str> {{
  Ok(ctx.core_idx)
}}

// Non-unit, non-`Result` return in per-core mode.
#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn v_each_other() -> usize {{
  7
}}

// Unit return without parameter in per-core mode.
#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn v_each_unit() {{}}

// Renamed facade crate, including raw-identifier and raw-string syntax.
#[hio_macro::main(crate = hio_alt, core_cnt = 1, mode = "each")]
async fn v_alt_crate() {{}}

#[hio_macro::main(crate = r#hio_alt, core_cnt = r#"all"#, mode = "each")]
async fn v_raw_syntax() {{}}

// Restricted visibility (`pub(in ...)`) form.
#[hio_macro::main]
pub(in crate) async fn v_vis_in() {{}}

// Test macro variants: implicit master, per-core, mock on/off, renamed crate.
#[hio_macro::test]
async fn v_test_default() {{}}

#[hio_macro::test(core_cnt = 2, mode = "each")]
async fn v_test_each(ctx: hio::CoreCtx) {{
  let _ = ctx;
}}

#[hio_macro::test(mock = true)]
async fn v_test_mock_unit() {{}}

#[hio_macro::test(mock = true)]
async fn v_test_mock_driver(driver: std::rc::Rc<hio_mock::MockDriver>) {{
  let _ = driver;
}}

#[hio_macro::test(mock = true, mode = "master")]
async fn v_test_mock_master() {{}}

#[hio_macro::test(mock = true, crate = hio_alt)]
async fn v_test_mock_alt_crate() {{}}

#[hio_macro::test(mock = false)]
async fn v_test_mock_off(ctx: hio::CoreCtx) -> Result<(), ()> {{
  let _ = ctx;
  Ok(())
}}

#[hio_macro::test(crate = hio_alt, core_cnt = "p_core")]
async fn v_test_alt_crate() {{}}

// A caller-supplied `#[test]` must not be duplicated by the macro.
#[hio_macro::test]
#[test]
async fn v_test_existing_attr() {{}}

// Reference every `#[main]` wrapper so the compiled library reports no dead code.
// The `#[test]` wrappers are stripped outside `--test`, so they need no reference.
pub fn __use_all() {{
  v_default();
  v_default_each();
  let _ = v_cnt_each();
  v_all_each();
  let _ = v_perf_master();
  let _ = v_perf_each();
  let _ = v_each_other();
  v_each_unit();
  v_alt_crate();
  v_raw_syntax();
  v_vis_in();
}}
"##
  );
  let out = run_rustc_snippet(&macro_lib, &src, "valid_combo");
  assert!(
    out.status.success(),
    "expected clean compile, stderr:\n{}",
    String::from_utf8_lossy(&out.stderr)
  );
}

/// Verifies `Result` errors returned by the async body propagate through both execution modes.
#[test]
fn macro_async_error_return_propagates() {
  if skip_without_rustc("macro_async_error_return_propagates") {
    return;
  }
  let macro_lib = build_macro_lib();
  let src = format!(
    r#"{STUB_SRC}

#[hio_macro::main]
async fn master_err() -> Result<(), &'static str> {{
  Err("master-boom")
}}

#[hio_macro::main(core_cnt = 3, mode = "each")]
async fn each_err(ctx: hio::CoreCtx) -> Result<(), String> {{
  if ctx.core_idx == 1 {{
    Err(format!("each-boom-{{}}", ctx.core_idx))
  }} else {{
    Ok(())
  }}
}}

#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn each_ok(ctx: hio::CoreCtx) -> Result<usize, String> {{
  Ok(ctx.core_idx + 41)
}}

#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn each_std_err(ctx: hio::CoreCtx) -> ::std::result::Result<(), String> {{
  if ctx.core_idx == 1 {{
    Err("std-boom-1".to_owned())
  }} else {{
    Ok(())
  }}
}}

#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn each_turbofish(ctx: hio::CoreCtx) -> std::result::Result::<(), &'static str> {{
  if ctx.core_idx == 1 {{ Err("second") }} else {{ Ok(()) }}
}}

#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn each_raw(ctx: hio::CoreCtx) -> std::result::r#Result::<(), &'static str> {{
  if ctx.core_idx == 1 {{ Err("second") }} else {{ Ok(()) }}
}}

// A tuple whose first element is a `Result` is not a result type, so `each`
// must return the raw tuple instead of applying `?` to it.
#[hio_macro::main(core_cnt = 2, mode = "each")]
async fn each_tuple(ctx: hio::CoreCtx) -> (Result<(), &'static str>, usize) {{
  (Ok(()), ctx.core_idx)
}}

fn main() {{
  assert_eq!(master_err().unwrap_err(), "master-boom");
  assert_eq!(each_err().unwrap_err(), "each-boom-1");
  assert_eq!(each_ok().expect("each success"), 41);
  assert_eq!(each_std_err().unwrap_err(), "std-boom-1");
  assert_eq!(each_turbofish(), Err("second"));
  assert_eq!(each_raw(), Err("second"));
  assert_eq!(each_tuple(), (Ok(()), 0));
  println!("propagated");
}}
"#
  );
  let (out, bin_path, dir) = compile_snippet(&macro_lib, &src, "err_prop", "bin");
  assert!(
    out.status.success(),
    "expected clean compile, stderr:\n{}",
    String::from_utf8_lossy(&out.stderr)
  );
  let run = Command::new(&bin_path)
    .output()
    .expect("run compiled propagation check");
  let _ = remove_dir_all(&dir);
  assert!(
    run.status.success(),
    "propagation check failed:\nstdout:\n{}\nstderr:\n{}",
    String::from_utf8_lossy(&run.stdout),
    String::from_utf8_lossy(&run.stderr)
  );
  assert!(String::from_utf8_lossy(&run.stdout).contains("propagated"));
}

/// Verifies an error returned from an async `main` becomes a failing process exit code.
#[test]
fn macro_main_error_sets_exit_code() {
  if skip_without_rustc("macro_main_error_sets_exit_code") {
    return;
  }
  let macro_lib = build_macro_lib();
  let src = format!(
    r#"{STUB_SRC}

#[hio_macro::main]
async fn main() -> Result<(), &'static str> {{
  Err("exit-boom")
}}
"#
  );
  let (out, bin_path, dir) = compile_snippet(&macro_lib, &src, "exit_code", "bin");
  assert!(
    out.status.success(),
    "expected clean compile, stderr:\n{}",
    String::from_utf8_lossy(&out.stderr)
  );
  let run = Command::new(&bin_path)
    .output()
    .expect("run compiled exit-code check");
  let _ = remove_dir_all(&dir);
  assert!(
    !run.status.success(),
    "error return from `main` should yield a failing exit status"
  );
  assert!(String::from_utf8_lossy(&run.stderr).contains("exit-boom"));
}

/// Verifies each rejected attribute/signature points rustc at the exact offending token.
#[test]
fn macro_invalid_attr_diagnostic_has_exact_span() {
  if skip_without_rustc("macro_invalid_attr_diagnostic_has_exact_span") {
    return;
  }
  let macro_lib = build_macro_lib();
  let case_li: &[DiagnosticCase] = &[
    (
      "non_async_fn",
      "#[hio_macro::main]\nfn sync_main() {}\n",
      "requires the `async` keyword",
      "2:1",
    ),
    (
      "mock_on_main",
      "#[hio_macro::main(mock = true)]\nasync fn bad() {}\n",
      "only supported on `#[hio::test]`",
      "1:19",
    ),
    (
      "mock_with_each",
      "#[hio_macro::test(mock = true, mode = \"each\")]\nasync fn bad() {}\n",
      "cannot be combined",
      "1:32",
    ),
    (
      "mock_with_core",
      "#[hio_macro::test(mock = true, core_cnt = 2)]\nasync fn bad() {}\n",
      "cannot set `core_cnt`",
      "1:32",
    ),
    (
      "zero_core_cnt",
      "#[hio_macro::main(core_cnt = 0)]\nasync fn bad() {}\n",
      "greater than 0",
      "1:30",
    ),
    (
      "bad_core_str",
      "#[hio_macro::main(core_cnt = \"4\")]\nasync fn bad() {}\n",
      "invalid string for `core_cnt`",
      "1:30",
    ),
    (
      "core_cnt_master_count",
      "#[hio_macro::main(core_cnt = 4)]\nasync fn bad() {}\n",
      "`core_cnt` only applies to `mode = \"each\"`",
      "1:19",
    ),
    (
      "core_cnt_master_all",
      "#[hio_macro::main(core_cnt = \"all\")]\nasync fn bad() {}\n",
      "`core_cnt` only applies to `mode = \"each\"`",
      "1:19",
    ),
    (
      "bad_core_ident",
      "#[hio_macro::main(core_cnt = four)]\nasync fn bad() {}\n",
      "expected positive integer literal",
      "1:30",
    ),
    (
      "core_missing_eq",
      "#[hio_macro::main(core_cnt 4)]\nasync fn bad() {}\n",
      "expected `=` after attribute name",
      "1:28",
    ),
    (
      "core_missing_val",
      "#[hio_macro::main(core_cnt =)]\nasync fn bad() {}\n",
      "missing value for `core_cnt`",
      "1:19",
    ),
    (
      "bad_mode",
      "#[hio_macro::main(mode = \"worker\")]\nasync fn bad() {}\n",
      "invalid `mode`",
      "1:26",
    ),
    (
      "missing_comma",
      "#[hio_macro::main(core_cnt = 1 mode = \"each\")]\nasync fn bad() {}\n",
      "expected `,` between attribute arguments",
      "1:32",
    ),
    (
      "unknown_attr",
      "#[hio_macro::test(threads = 4)]\nasync fn bad() {}\n",
      "unknown attribute `threads`",
      "1:19",
    ),
    (
      "nonident_arg",
      "#[hio_macro::main(4)]\nasync fn bad() {}\n",
      "expected attribute name",
      "1:19",
    ),
    (
      "dup_core",
      "#[hio_macro::main(core_cnt = 1, core_cnt = 2)]\nasync fn bad() {}\n",
      "duplicate attribute `core_cnt`",
      "1:33",
    ),
    (
      "dup_mode",
      "#[hio_macro::main(mode = \"master\", mode = \"each\")]\nasync fn bad() {}\n",
      "duplicate attribute `mode`",
      "1:36",
    ),
    (
      "dup_mock",
      "#[hio_macro::test(mock, mock)]\nasync fn bad() {}\n",
      "duplicate attribute `mock`",
      "1:25",
    ),
    (
      "dup_crate",
      "#[hio_macro::main(crate = a, crate = b)]\nasync fn bad() {}\n",
      "duplicate attribute `crate`",
      "1:30",
    ),
    (
      "mock_non_bool",
      "#[hio_macro::test(mock = 1)]\nasync fn bad() {}\n",
      "expects boolean `true` or `false`",
      "1:26",
    ),
    (
      "mock_missing_val",
      "#[hio_macro::test(mock =)]\nasync fn bad() {}\n",
      "missing boolean value for `mock`",
      "1:19",
    ),
    (
      "crate_non_ident",
      "#[hio_macro::main(crate = \"hio\")]\nasync fn bad() {}\n",
      "expects a crate identifier",
      "1:27",
    ),
    (
      "too_many_param",
      "#[hio_macro::test]\nasync fn bad(_a: u8, _b: u8) {}\n",
      "at most one context parameter",
      "2:22",
    ),
    (
      "self_param",
      "#[hio_macro::test]\nasync fn bad(self) {}\n",
      "cannot take `self`",
      "2:14",
    ),
    (
      "generic_fn",
      "#[hio_macro::main]\nasync fn generic<T>() {}\n",
      "cannot declare generic parameters",
      "2:17",
    ),
    (
      "const_fn",
      "#[hio_macro::main]\nconst async fn bad() {}\n",
      "cannot decorate a `const fn`",
      "2:1",
    ),
    (
      "unsafe_fn",
      "#[hio_macro::main]\nasync unsafe fn bad() {}\n",
      "cannot decorate an `unsafe fn`",
      "2:7",
    ),
    (
      "extern_fn",
      "#[hio_macro::main]\nasync extern \"C\" fn bad() {}\n",
      "cannot decorate an `extern fn`",
      "2:7",
    ),
    (
      "where_clause",
      "#[hio_macro::main]\nasync fn bad() where u8: Copy {}\n",
      "cannot have a `where` clause",
      "2:16",
    ),
    (
      "test_then_main",
      "#[hio_macro::test]\n#[hio_macro::main]\nasync fn bad() {}\n",
      "cannot be combined with `#[hio_macro::main]`",
      "2:3",
    ),
    (
      "main_then_test",
      "#[hio_macro::main]\n#[hio_macro::test]\nasync fn bad() {}\n",
      "cannot be combined with `#[hio_macro::test]`",
      "2:3",
    ),
    (
      "main_then_abs_test",
      "#[hio_macro::main]\n#[::hio_macro::test]\nasync fn bad() {}\n",
      "cannot be combined with `#[::hio_macro::test]`",
      "2:3",
    ),
    (
      "test_then_abs_main",
      "#[hio_macro::test]\n#[::hio_macro::main(core_cnt = 1)]\nasync fn bad() {}\n",
      "cannot be combined with `#[::hio_macro::main]`",
      "2:3",
    ),
  ];

  for (name, src, expected_msg, expected_loc) in case_li {
    let out = run_rustc_snippet(&macro_lib, src, name);
    assert!(
      !out.status.success(),
      "case `{name}` unexpectedly compiled cleanly"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
      stderr.contains(expected_msg),
      "case `{name}` missing diagnostic `{expected_msg}`, got:\n{stderr}"
    );
    let loc = format!("{name}.rs:{expected_loc}");
    assert!(
      stderr.contains(&loc),
      "case `{name}` diagnostic not anchored at `{loc}`, got:\n{stderr}"
    );
  }
}
