//! Exports host ABI symbols from Linux test binaries for dynamically loaded `.so` extensions.

use std::io::{Write, stdout};

fn main() {
  if cfg!(target_os = "linux") {
    let _ = writeln!(
      stdout().lock(),
      "cargo:rustc-link-arg-tests=-Wl,--export-dynamic"
    );
  }
}
