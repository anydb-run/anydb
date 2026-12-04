//! Build script compiling C `sigsetjmp`/`siglongjmp` & variadic shims plus the native `.so` fixtures.
//!
//! Two fixture families are produced:
//! - `c_ext_fixture.so`, the crate-local ABI exerciser;
//! - real upstream PostgreSQL 19 `contrib` extensions (`ltree`, `citext`, `isn`,
//!   `earthdistance`, `uuid-ossp`) compiled from the mirrored upstream sources against a
//!   local PostgreSQL 19 server include tree. The upstream corpus is optional: when no
//!   PG 19 headers are found the build still succeeds and the live tests skip.

use std::{
  env::var,
  fs::{copy, create_dir_all, read_dir, read_to_string},
  io::{Write, stdout},
  path::{Path, PathBuf},
  process::ExitStatus,
};

use cc::Build;

fn emit(line: &str) {
  let _ = writeln!(stdout().lock(), "{line}");
}

/// One upstream `contrib` module: output name, C sources, and extra compiler defines.
struct ContribSpec {
  name: &'static str,
  src_li: &'static [&'static str],
  define_li: &'static [&'static str],
  lib_li: &'static [&'static str],
}

const CONTRIB_SPEC_LI: &[ContribSpec] = &[
  ContribSpec {
    name: "ltree",
    src_li: &[
      "crc32.c",
      "_ltree_gist.c",
      "_ltree_op.c",
      "lquery_op.c",
      "ltree_gist.c",
      "ltree_io.c",
      "ltree_op.c",
      "ltxtquery_io.c",
      "ltxtquery_op.c",
    ],
    define_li: &[],
    lib_li: &[],
  },
  ContribSpec {
    name: "citext",
    src_li: &["citext.c"],
    define_li: &[],
    lib_li: &[],
  },
  ContribSpec {
    name: "isn",
    src_li: &["isn.c"],
    define_li: &[],
    lib_li: &[],
  },
  ContribSpec {
    name: "earthdistance",
    src_li: &["earthdistance.c"],
    define_li: &[],
    lib_li: &["m"],
  },
  ContribSpec {
    name: "uuid-ossp",
    src_li: &["uuid-ossp.c"],
    define_li: &["HAVE_UUID_E2FS", "HAVE_UUID_UUID_H"],
    lib_li: &["uuid"],
  },
];

fn main() {
  emit("cargo:rerun-if-changed=csrc/pg_trampoline.c");
  emit("cargo:rerun-if-changed=tests/c_ext_fixture.c");
  emit("cargo:rerun-if-env-changed=PG_ABI_PG19_INCLUDE");
  emit("cargo:rerun-if-env-changed=PG_ABI_PG19_CONTRIB");
  emit("cargo:rustc-check-cfg=cfg(pg_popcount_fnptr)");

  Build::new()
    .file("csrc/pg_trampoline.c")
    .flag_if_supported("-std=c11")
    .flag_if_supported("-fPIC")
    .compile("anydb_abi_trampoline");

  if cfg!(target_os = "linux") {
    emit("cargo:rustc-link-arg-tests=-Wl,--export-dynamic");
  }
  if cfg!(target_os = "macos") {
    // ld64 keeps `dlsym` visible host shims only when the executable exports its symbols.
    emit("cargo:rustc-link-arg-tests=-Wl,-export_dynamic");
  }

  let Some(out_dir) = var_os_path("OUT_DIR") else {
    return;
  };
  compile_local_fixture(&out_dir);
  compile_upstream_contrib(&out_dir);
}

fn var_os_path(key: &str) -> Option<PathBuf> {
  var(key).ok().map(PathBuf::from)
}

fn compile_local_fixture(out_dir: &Path) {
  let so_path = out_dir.join("c_ext_fixture.so");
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
    // Only flag that the fixture exists. `OUT_DIR` is absolute and goes stale when a shared
    // `target` directory is reused from another worktree, so `PgAbiHost::fixture_so_path`
    // resolves it next to the running test binary instead.
    emit("cargo:rustc-env=PG_ABI_TEST_FIXTURE=1");
  }
}

fn compile_upstream_contrib(out_dir: &Path) {
  let Some(contrib_dir) = upstream_contrib_dir() else {
    return;
  };
  let Some(include_dir) = pg19_include_dir() else {
    emit(
      "cargo:warning=PostgreSQL 19 server headers not found; upstream contrib live tests are skipped",
    );
    return;
  };

  if popcount_uses_fnptr(&include_dir) {
    emit("cargo:rustc-cfg=pg_popcount_fnptr");
  }

  let ext_dir = out_dir.join("upstream");
  let share_dir = ext_dir.join("share");
  if create_dir_all(&share_dir).is_err() {
    return;
  }

  let mut compiled_any = false;
  for spec in CONTRIB_SPEC_LI {
    let src_dir = contrib_dir.join(spec.name);
    if !src_dir.is_dir() {
      continue;
    }
    emit(&format!("cargo:rerun-if-changed={}", src_dir.display()));
    if compile_contrib_module(spec, &src_dir, &include_dir, &ext_dir).is_some() {
      compiled_any = true;
      copy_extension_assets(spec.name, &src_dir, &share_dir);
    }
  }
  if compiled_any {
    emit("cargo:rustc-env=PG_ABI_UPSTREAM_EXT=1");
  }
}

/// Locates the mirrored upstream `contrib` tree, allowing an explicit override.
fn upstream_contrib_dir() -> Option<PathBuf> {
  if let Some(path) = var_os_path("PG_ABI_PG19_CONTRIB")
    && path.is_dir()
  {
    return Some(path);
  }
  let manifest_dir = var_os_path("CARGO_MANIFEST_DIR")?;
  // `anydb/plugin/pg_abi` -> repository root -> `ref/protocol/postgres/contrib`.
  let candidate = manifest_dir
    .join("..")
    .join("..")
    .join("..")
    .join("ref")
    .join("protocol")
    .join("postgres")
    .join("contrib");
  candidate.is_dir().then_some(candidate)
}

/// Locates a PostgreSQL 19 server include directory (`postgres.h` + `pg_config.h`).
fn pg19_include_dir() -> Option<PathBuf> {
  let mut candidate_li = Vec::new();
  for key in ["PG_ABI_PG19_INCLUDE", "PG19_INCLUDE", "PG_INCLUDE_SERVER"] {
    if let Some(path) = var_os_path(key) {
      candidate_li.push(path);
    }
  }
  if let Some(home) = var_os_path("HOME") {
    candidate_li.push(
      home
        .join(".jcode")
        .join("scratch")
        .join("pg19")
        .join("include")
        .join("postgresql")
        .join("server"),
    );
    candidate_li.push(home.join("pgsql19").join("include").join("server"));
    candidate_li.push(
      home
        .join(".local")
        .join("pgsql19")
        .join("include")
        .join("server"),
    );
  }
  candidate_li.extend(
    [
      "/usr/include/postgresql/19/server",
      "/usr/local/pgsql/include/server",
      "/usr/local/include/postgresql/server",
      "/opt/homebrew/opt/postgresql@19/include/server",
      "/opt/postgresql/19/include/server",
    ]
    .map(PathBuf::from),
  );
  candidate_li
    .into_iter()
    .find(|path| path.join("postgres.h").is_file() && path.join("pg_config.h").is_file())
}

/// Whether the discovered `pg_config.h` selects runtime CPU dispatch for popcount.
fn popcount_uses_fnptr(include_dir: &Path) -> bool {
  let Ok(raw) = read_to_string(include_dir.join("pg_config.h")) else {
    return false;
  };
  raw.lines().any(|line| {
    let trimmed = line.trim_start();
    trimmed.starts_with("#define HAVE_X86_64_POPCNTQ")
      || trimmed.starts_with("#define USE_SVE_POPCNT_WITH_RUNTIME_CHECK")
  })
}

fn compile_contrib_module(
  spec: &ContribSpec,
  src_dir: &Path,
  include_dir: &Path,
  ext_dir: &Path,
) -> Option<ExitStatus> {
  let so_path = ext_dir.join(format!("{}.so", spec.name));
  let compiler = Build::new().get_compiler();
  let mut cmd = compiler.to_command();
  cmd
    .arg("-shared")
    .arg("-fPIC")
    .arg("-O2")
    .arg("-std=gnu11")
    .arg("-I")
    .arg(include_dir)
    .arg("-I")
    .arg(src_dir);
  if cfg!(target_os = "macos") {
    cmd.arg("-Wl,-undefined,dynamic_lookup");
  }
  for define in spec.define_li {
    cmd.arg(format!("-D{define}"));
  }
  for src in spec.src_li {
    cmd.arg(src_dir.join(src));
  }
  cmd.arg("-o").arg(&so_path);
  for lib in spec.lib_li {
    cmd.arg(format!("-l{lib}"));
  }
  match cmd.status() {
    Ok(status) if status.success() => Some(status),
    Ok(status) => {
      emit(&format!(
        "cargo:warning=failed to compile upstream contrib `{}` ({status})",
        spec.name
      ));
      None
    }
    Err(err) => {
      emit(&format!(
        "cargo:warning=could not spawn C compiler for upstream contrib `{}`: {err}",
        spec.name
      ));
      None
    }
  }
}

/// Copies `.control` plus versioned install/upgrade scripts next to the compiled `.so`.
fn copy_extension_assets(name: &str, src_dir: &Path, share_dir: &Path) {
  let Ok(entry_li) = read_dir(src_dir) else {
    return;
  };
  for entry in entry_li.flatten() {
    let path = entry.path();
    let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
      continue;
    };
    let is_control = file_name == format!("{name}.control");
    let is_script = file_name.starts_with(&format!("{name}--")) && file_name.ends_with(".sql");
    if is_control || is_script {
      let _ = copy(&path, share_dir.join(file_name));
    }
  }
}
