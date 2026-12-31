#![cfg(any(feature = "dns", feature = "mail_send"))]

//! Regression tests for `LA5_52` service configuration snapshots.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use anydb_srv::{
  config::{self, OptionalNtText},
  role::CompiledRoleMask,
  service::{PreloadedServices, validate_startup_for_cfg},
};
use clap_args::clap::{ArgMatches, Command};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("la5_52_{tag}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn dir_matches() -> ArgMatches {
  config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches")
}

#[test]
fn la5_52_load_with_snapshot_distinguishes_unread_and_missing() {
  let tmp = TempDir::new("states");
  fs::write(tmp.path().join("dns.nt"), ":::poisoned_dns:::\n").expect("write dns.nt");
  fs::write(tmp.path().join("mail.nt"), ":::poisoned_mail:::\n").expect("write mail.nt");

  let missing = PreloadedServices::load_with_snapshot(
    tmp.path(),
    true,
    true,
    OptionalNtText::Missing,
    OptionalNtText::Missing,
  )
  .expect("known-missing snapshot must not read poisoned files");
  assert!(missing.is_empty());

  let unread = PreloadedServices::load_with_snapshot(
    tmp.path(),
    true,
    true,
    OptionalNtText::Unread,
    OptionalNtText::Unread,
  );
  assert!(
    unread.is_err(),
    "unread state must read and reject bad files"
  );
}

#[cfg(feature = "dns")]
#[test]
fn la5_52_dns_nt_reads_once_and_keeps_the_snapshot() {
  let tmp = TempDir::new("dns_snapshot");
  fs::write(tmp.path().join("node.nt"), "node_id: 9\n").expect("write node.nt");

  let missing =
    config::build_cfg_from_dir_with_mask(&dir_matches(), tmp.path(), CompiledRoleMask::current())
      .expect("build cfg without dns.nt");
  assert!(missing.dir_services.dns_nt.is_none());
  assert!(missing.dir_services.dir_text_snapshot);
  fs::create_dir(tmp.path().join("dns.nt")).expect("add dns.nt directory after load");
  validate_startup_for_cfg(&missing, true, false)
    .expect("missing snapshot must not probe a later directory");
  assert!(
    PreloadedServices::from_cfg(&missing, true, false)
      .expect("missing snapshot preload")
      .dns
      .is_none()
  );
  fs::remove_dir(tmp.path().join("dns.nt")).expect("remove dns.nt directory");

  fs::write(tmp.path().join("dns.nt"), "listen_port: 5305\n").expect("write dns.nt");
  let snap =
    config::build_cfg_from_dir_with_mask(&dir_matches(), tmp.path(), CompiledRoleMask::current())
      .expect("build cfg with dns.nt");
  assert_eq!(
    snap.dir_services.dns_nt.as_deref(),
    Some("listen_port: 5305\n")
  );

  fs::remove_file(tmp.path().join("dns.nt")).expect("remove dns.nt");
  fs::create_dir(tmp.path().join("dns.nt")).expect("replace dns.nt with directory");
  let preloaded =
    PreloadedServices::from_cfg(&snap, true, false).expect("snapshot text must be used");
  assert_eq!(
    preloaded.dns.as_ref().expect("dns config").listen_port,
    5305
  );
  validate_startup_for_cfg(&snap, true, false).expect("snapshot validation must bypass disk");
}

#[cfg(feature = "dns")]
#[test]
fn la5_52_dns_nt_entrypoints_report_directory_and_encoding_errors() {
  use anydb_srv::{config::read_optional_nt_text, service::validate_startup_for};

  let tmp = TempDir::new("dns_errors");
  let dns_path = tmp.path().join("dns.nt");
  fs::write(&dns_path, [0xff_u8, 0xfe]).expect("write invalid UTF-8");
  let read_err = read_optional_nt_text(&dns_path, "dns.nt").expect_err("invalid encoding");
  assert!(read_err.to_string().contains("failed to read"));
  let load_err = PreloadedServices::load(tmp.path(), true, false).expect_err("invalid encoding");
  assert!(load_err.to_string().contains("failed to read"));
  let validate_err = validate_startup_for(tmp.path(), true, false).expect_err("invalid encoding");
  assert!(validate_err.to_string().contains("failed to read"));

  fs::remove_file(&dns_path).expect("remove dns.nt");
  fs::create_dir(&dns_path).expect("create dns.nt directory");
  let read_err = read_optional_nt_text(&dns_path, "dns.nt").expect_err("directory path");
  assert!(read_err.to_string().contains("failed to read"));
  let load_err = PreloadedServices::load(tmp.path(), true, false).expect_err("directory path");
  assert!(load_err.to_string().contains("failed to read"));
  let validate_err = validate_startup_for(tmp.path(), true, false).expect_err("directory path");
  assert!(validate_err.to_string().contains("failed to read"));
}

#[cfg(feature = "mail_send")]
#[test]
fn la5_52_mail_nt_reads_once_and_keeps_the_snapshot() {
  let tmp = TempDir::new("mail_snapshot");
  fs::write(tmp.path().join("node.nt"), "node_id: 9\n").expect("write node.nt");
  fs::write(
    tmp.path().join("mail.nt"),
    "hostname: mx.la5.test\nports: 2525\nbucket_resource_id: 7\n",
  )
  .expect("write mail.nt");
  fs::write(
    tmp.path().join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .expect("write dkim.nt");
  let snap =
    config::build_cfg_from_dir_with_mask(&dir_matches(), tmp.path(), CompiledRoleMask::current())
      .expect("build cfg with mail.nt");
  assert_eq!(
    snap.dir_services.mail_nt.as_deref(),
    Some("hostname: mx.la5.test\nports: 2525\nbucket_resource_id: 7\n")
  );

  fs::remove_file(tmp.path().join("mail.nt")).expect("remove mail.nt");
  fs::create_dir(tmp.path().join("mail.nt")).expect("replace mail.nt with directory");
  let preloaded =
    PreloadedServices::from_cfg(&snap, false, true).expect("snapshot text must be used");
  let mail = preloaded.mail.as_ref().expect("mail config");
  assert_eq!(mail.hostname, "mx.la5.test");
  assert_eq!(mail.port_li, vec![2525]);
  validate_startup_for_cfg(&snap, false, true).expect("snapshot validation must bypass disk");
}
