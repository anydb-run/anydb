//! Linker arguments for the PostgreSQL C-ABI plugin and the worker runtime.

use std::{
  env,
  ffi::OsStr,
  io::{Error, Result, Write, stdout},
  path::Path,
  process::Command,
};

fn main() -> Result<()> {
  let mut out = stdout().lock();
  for name in [
    "CARGO_FEATURE_PG_ABI",
    "CARGO_FEATURE_WORKER_WORKERD",
    "CARGO_CFG_TARGET_OS",
    "CARGO_CFG_TARGET_ARCH",
  ] {
    writeln!(out, "cargo:rerun-if-env-changed={name}")?;
  }
  writeln!(out, "cargo:rerun-if-changed=build.rs")?;
  let target_os = env::var_os("CARGO_CFG_TARGET_OS");
  let target_os = target_os.as_deref();
  if target_os == Some(OsStr::new("linux")) && env::var_os("CARGO_FEATURE_PG_ABI").is_some() {
    writeln!(out, "cargo:rustc-link-arg-bins=-Wl,--export-dynamic")?;
    writeln!(out, "cargo:rustc-link-arg-examples=-Wl,--export-dynamic")?;
    writeln!(out, "cargo:rustc-link-arg-tests=-Wl,--export-dynamic")?;
  }
  if env::var_os("CARGO_FEATURE_WORKER_WORKERD").is_some() && target_os == Some(OsStr::new("linux"))
  {
    // Bazel's `anydb_workerd_static` embeds Rust `std` (`rust_eh_personality`), and
    // Cargo does not propagate `rustc-link-arg` from dependency build scripts to downstream targets.
    writeln!(
      out,
      "cargo:rustc-link-arg-bins=-Wl,--allow-multiple-definition"
    )?;
    writeln!(
      out,
      "cargo:rustc-link-arg-examples=-Wl,--allow-multiple-definition"
    )?;
    writeln!(
      out,
      "cargo:rustc-link-arg-tests=-Wl,--allow-multiple-definition"
    )?;
  }
  if env::var_os("CARGO_FEATURE_WORKER_WORKERD").is_some() && target_os == Some(OsStr::new("macos"))
  {
    writeln!(out, "cargo:rustc-link-lib=c++")?;
    // Rust links with -nodefaultlibs. V8 needs compiler-rt for ARM SME helpers.
    if env::var_os("CARGO_CFG_TARGET_ARCH").as_deref() == Some(OsStr::new("aarch64")) {
      let path = find_clang_rt()?;
      writeln!(out, "cargo:rustc-link-arg={path}")?;
    }
  }
  Ok(())
}

// Locate the compiler-rt archive that provides the ARM SME helper symbols.
fn find_clang_rt() -> Result<String> {
  let probes: [(&str, &[&str]); 2] = [
    ("xcrun", &["clang", "--print-libgcc-file-name"]),
    ("clang", &["-print-file-name=libclang_rt.osx.a"]),
  ];
  for (program, args) in probes {
    let Ok(output) = Command::new(program).args(args).output() else {
      continue;
    };
    let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if output.status.success() && Path::new(&path).is_file() {
      return Ok(path);
    }
  }
  Err(Error::other("missing macOS clang runtime"))
}
