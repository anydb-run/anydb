//! `anydb-dns` standalone configuration validation entry point.

use std::{env, path::Path, process::ExitCode};

use anydb_dns_server::load_dns_config;

fn main() -> ExitCode {
  let args: Vec<String> = env::args().collect();
  let path = args
    .get(1)
    .map_or_else(|| "/etc/anydb/dns.nt".to_owned(), Clone::clone);
  match load_dns_config(Path::new(&path)) {
    Ok(_) => ExitCode::SUCCESS,
    Err(_) => ExitCode::FAILURE,
  }
}
