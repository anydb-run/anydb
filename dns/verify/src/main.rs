//! `anydb-dns-verify` standalone configuration validation entry point.

use std::{env, path::Path, process::ExitCode};

use anydb_dns_verify::load_verify_config;

fn main() -> ExitCode {
  let args: Vec<String> = env::args().collect();
  let path = args
    .get(1)
    .map_or_else(|| "/etc/anydb/dns-verify.nt".to_owned(), Clone::clone);
  match load_verify_config(Path::new(&path)) {
    Ok(_) => ExitCode::SUCCESS,
    Err(_) => ExitCode::FAILURE,
  }
}
