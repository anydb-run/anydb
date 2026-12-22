//! Export dynamic symbols on Linux when the PostgreSQL C-ABI plugin feature is enabled.

use std::{
  env,
  ffi::OsStr,
  io::{Write, stdout},
};

fn main() {
  let mut out = stdout().lock();
  let _ = writeln!(out, "cargo:rerun-if-changed=build.rs");
  drop(out);
  let target_linux = env::var_os("CARGO_CFG_TARGET_OS").as_deref() == Some(OsStr::new("linux"));
  if target_linux && env::var_os("CARGO_FEATURE_PG_ABI").is_some() {
    let mut out = stdout().lock();
    let _ = writeln!(out, "cargo:rustc-link-arg-bins=-Wl,--export-dynamic");
    let _ = writeln!(out, "cargo:rustc-link-arg-examples=-Wl,--export-dynamic");
    let _ = writeln!(out, "cargo:rustc-link-arg-tests=-Wl,--export-dynamic");
  }
  if env::var_os("CARGO_FEATURE_WORKER_WORKERD").is_some() {
    let mut out = stdout().lock();
    let _ = writeln!(out, "cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
  }
}
