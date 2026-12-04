//! Export dynamic symbols on Linux so runtime-loaded PostgreSQL C-ABI `.so` plugins can resolve host symbols.

use std::io::{Write, stdout};

fn main() {
  if cfg!(target_os = "linux") {
    let mut out = stdout().lock();
    let _ = writeln!(out, "cargo:rustc-link-arg-bins=-Wl,--export-dynamic");
    let _ = writeln!(out, "cargo:rustc-link-arg-examples=-Wl,--export-dynamic");
    let _ = writeln!(out, "cargo:rustc-link-arg-tests=-Wl,--export-dynamic");
  }
}
