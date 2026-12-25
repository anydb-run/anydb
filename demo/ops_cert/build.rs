use std::{
  env,
  io::{Write, stdout},
};

fn main() {
  let mut out = stdout().lock();
  let _ = writeln!(
    out,
    "cargo:rerun-if-env-changed=CARGO_FEATURE_WORKER_WORKERD"
  );
  if env::var_os("CARGO_FEATURE_WORKER_WORKERD").is_some() {
    let _ = writeln!(out, "cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
  }
}
