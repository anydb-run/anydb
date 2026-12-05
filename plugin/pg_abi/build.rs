//! Build script compiling C `sigsetjmp`/`siglongjmp` & variadic shims plus the native `.so` fixtures.
//!
//! Two fixture families are produced:
//! - `c_ext_fixture.so`, the crate-local ABI exerciser;
//! - real upstream PostgreSQL 19 `contrib` extensions (`ltree`, `citext`, `isn`,
//!   `earthdistance`, `uuid-ossp`, `btree_gin`, `pg_stat_statements`) compiled from the
//!   mirrored upstream sources against a local PostgreSQL 19 server include tree.
//!
//! When both the mirrored `contrib` tree and PG 19 server headers are present the upstream
//! build is mandatory: every expected module must produce a `.so`, otherwise the build
//! script panics instead of silently leaving the live tests to skip. Only a host without
//! PG 19 headers downgrades the upstream suite to a skip.

use std::{
  env::var,
  fs::{copy, create_dir_all, read_dir, read_to_string},
  io::{Write, stdout},
  path::{Path, PathBuf},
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
  ContribSpec {
    name: "btree_gin",
    src_li: &["btree_gin.c"],
    define_li: &[],
    lib_li: &[],
  },
  ContribSpec {
    name: "pg_stat_statements",
    src_li: &["pg_stat_statements.c"],
    define_li: &[],
    lib_li: &["m"],
  },
];

fn main() {
  emit("cargo:rerun-if-changed=csrc/pg_trampoline.c");
  emit("cargo:rerun-if-changed=tests/c_ext_fixture.c");
  emit("cargo:rerun-if-env-changed=PG_ABI_PG19_INCLUDE");
  emit("cargo:rerun-if-env-changed=PG_ABI_PG19_CONTRIB");
  emit("cargo:rerun-if-env-changed=PG19_INCLUDE");
  emit("cargo:rerun-if-env-changed=PG_INCLUDE_SERVER");
  emit("cargo:rustc-check-cfg=cfg(pg_popcount_fnptr)");
  // PostgreSQL 19 x86_64 builds select runtime popcount dispatch by default, so export the
  // function-pointer symbol kind even when no server headers can be inspected.
  if var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86_64") {
    emit("cargo:rustc-cfg=pg_popcount_fnptr");
  }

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
  // Test fixtures are only compiled for debug/test builds: release binaries must not embed
  // absolute `OUT_DIR` paths or reach outside the standalone `anydb/` tree.
  if cfg!(debug_assertions) {
    compile_local_fixture(&out_dir);
    compile_upstream_contrib(&out_dir);
  }
}

fn var_os_path(key: &str) -> Option<PathBuf> {
  var(key).ok().map(PathBuf::from)
}

fn compile_local_fixture(out_dir: &Path) {
  let so_path = out_dir.join("c_ext_fixture.so");
  let compiler = Build::new().get_compiler();
  let source = var_os_path("CARGO_MANIFEST_DIR")
    .map(|dir| dir.join("tests/c_ext_fixture.c"))
    .unwrap_or_else(|| PathBuf::from("tests/c_ext_fixture.c"));
  let mut cmd = compiler.to_command();
  let status = cmd
    .arg("-shared")
    .arg("-fPIC")
    .arg("-std=c11")
    .arg(source)
    .arg("-o")
    .arg(&so_path)
    .status();
  if let Ok(st) = status
    && st.success()
  {
    // Only flag that the fixture exists. Prefer the recorded `OUT_DIR` but keep the
    // running-binary lookup as a fallback, because a shared `target` directory can be
    // reused from another worktree whose absolute paths no longer exist.
    emit("cargo:rustc-env=PG_ABI_TEST_FIXTURE=1");
    emit(&format!(
      "cargo:rustc-env=PG_ABI_FIXTURE_DIR={}",
      out_dir.display()
    ));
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
  create_dir_all(&share_dir).unwrap_or_else(|err| {
    panic!(
      "could not create upstream extension output directory {}: {err}",
      share_dir.display()
    )
  });

  for spec in CONTRIB_SPEC_LI {
    let src_dir = contrib_dir.join(spec.name);
    if !src_dir.is_dir() {
      panic!(
        "expected upstream contrib module `{}` is missing from {}",
        spec.name,
        contrib_dir.display()
      );
    }
    emit(&format!("cargo:rerun-if-changed={}", src_dir.display()));
    compile_contrib_module(spec, &src_dir, &include_dir, &ext_dir);
    copy_extension_assets(spec.name, &src_dir, &share_dir);
  }
  emit("cargo:rustc-env=PG_ABI_UPSTREAM_EXT=1");
  emit(&format!(
    "cargo:rustc-env=PG_ABI_UPSTREAM_DIR={}",
    ext_dir.display()
  ));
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
      "/usr/include/postgresql/server",
      "/usr/local/pgsql/include/server",
      "/usr/local/include/postgresql/server",
      "/opt/homebrew/opt/postgresql@19/include/server",
      "/opt/postgresql/19/include/server",
    ]
    .map(PathBuf::from),
  );
  candidate_li.into_iter().find(|path| {
    path.join("postgres.h").is_file() && path.join("pg_config.h").is_file() && is_pg19(path)
  })
}

/// Whether `pg_config.h` under `include_dir` targets PostgreSQL 19 or newer.
fn is_pg19(include_dir: &Path) -> bool {
  let Ok(raw) = read_to_string(include_dir.join("pg_config.h")) else {
    return false;
  };
  raw.lines().any(|line| {
    line
      .trim()
      .strip_prefix("#define PG_VERSION_NUM")
      .and_then(|rest| rest.trim().parse::<u32>().ok())
      .is_some_and(|version| version >= 190_000)
  })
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

fn compile_contrib_module(spec: &ContribSpec, src_dir: &Path, include_dir: &Path, ext_dir: &Path) {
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
    Ok(status) if status.success() => {}
    Ok(status) => panic!(
      "failed to compile upstream contrib `{}` from {} ({status})",
      spec.name,
      src_dir.display()
    ),
    Err(err) => panic!(
      "could not spawn the C compiler for upstream contrib `{}`: {err}",
      spec.name
    ),
  }
}

/// Copies `.control` plus versioned install/upgrade scripts next to the compiled `.so`.
fn copy_extension_assets(name: &str, src_dir: &Path, share_dir: &Path) {
  let entry_li = read_dir(src_dir).unwrap_or_else(|err| {
    panic!(
      "could not read upstream contrib directory {}: {err}",
      src_dir.display()
    )
  });
  let mut copied_control = false;
  for entry in entry_li.flatten() {
    let path = entry.path();
    let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
      continue;
    };
    let is_control = file_name == format!("{name}.control");
    let is_script = file_name.starts_with(&format!("{name}--")) && file_name.ends_with(".sql");
    if is_control || is_script {
      let dest = share_dir.join(file_name);
      copy(&path, &dest).unwrap_or_else(|err| {
        panic!(
          "could not copy upstream extension asset {} to {}: {err}",
          path.display(),
          dest.display()
        )
      });
      copied_control |= is_control;
    }
  }
  assert!(
    copied_control,
    "upstream contrib module `{name}` has no {name}.control manifest"
  );
}
