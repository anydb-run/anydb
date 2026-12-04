//! Build script compiling C `sigsetjmp`/`siglongjmp` & variadic shims plus the native `.so` test fixture.

use std::{
  env::var,
  io::{Write, stdout},
  path::PathBuf,
};

use cc::Build;

fn emit(line: &str) {
  let _ = writeln!(stdout().lock(), "{line}");
}

fn main() {
  emit("cargo:rerun-if-changed=csrc/pg_trampoline.c");
  emit("cargo:rerun-if-changed=tests/c_ext_fixture.c");

  Build::new()
    .file("csrc/pg_trampoline.c")
    .flag_if_supported("-std=c11")
    .flag_if_supported("-fPIC")
    .compile("anydb_abi_trampoline");

  if cfg!(target_os = "linux") {
    emit("cargo:rustc-link-arg-tests=-Wl,--export-dynamic");
  }

  if let Ok(out_dir) = var("OUT_DIR") {
    let so_path = PathBuf::from(out_dir).join("c_ext_fixture.so");
    let compiler = Build::new().get_compiler();
    let mut cmd = compiler.to_command();
    let status = cmd
      .arg("-shared")
      .arg("-fPIC")
      .arg("-std=c11")
      .arg("tests/c_ext_fixture.c")
      .arg("-o")
      .arg(&so_path)
      .status();
    if let Ok(st) = status
      && st.success()
    {
      // Only flag that the fixture exists. `OUT_DIR` is an absolute path that
      // goes stale whenever the shared `target` directory is reused from
      // another worktree, so `PgAbiHost::fixture_so_path` resolves it next to
      // the running test binary instead.
      emit("cargo:rustc-env=PG_ABI_TEST_FIXTURE=1");
    }
  }
}
