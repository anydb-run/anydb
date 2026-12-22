fn main() {
  println!("cargo:rerun-if-env-changed=CARGO_FEATURE_WORKER_WORKERD");
  if std::env::var_os("CARGO_FEATURE_WORKER_WORKERD").is_some() {
    // The merged workerd archive carries the workerd Rust standard library.
    println!("cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
  }
}
