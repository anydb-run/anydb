//! Regression tests for fail-closed config-dir (`UL1_42`) and `RawDevCache` checks.

#[cfg(unix)]
use std::os::unix::{ffi::OsStringExt, fs::symlink};
use std::{ffi::OsString, fs, net::SocketAddr, path::PathBuf};

use anydb_srv::{
  config::{
    ConfDirServicesCfg, OptionalNtText, build_cfg_from_dir_with_mask, load_conf_dir, load_dir_cfg,
    read_optional_nt_text, resolve_conf_dir, resolve_conf_dir_from_args,
  },
  error::Error,
  reload::ConfReloadGuard,
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, RawDevCache},
};

use super::{
  TempDir, TestResult, build_err, cli_parse, empty_matches, full_mask, require_invalid, write_nt,
};

#[test]
fn resolve_conf_dir_rejects_empty_missing_tail_and_non_utf8_cli_args() -> TestResult {
  for empty_args in [
    &["anydbd", "--conf-dir", ""][..],
    &["anydbd", "--conf-dir", "   "][..],
    &["anydbd", "--config-dir="][..],
  ] {
    let matches = cli_parse(empty_args)?;
    let res_err = resolve_conf_dir(&matches)
      .err()
      .ok_or("empty --conf-dir must fail resolve_conf_dir")?;
    require_invalid(&res_err, "--conf-dir")?;
    let load_err = load_conf_dir(&matches)
      .err()
      .ok_or("empty --conf-dir must fail load_conf_dir")?;
    require_invalid(&load_err, "--conf-dir")?;
  }

  for tail_args in [
    vec![OsString::from("--conf-dir")],
    vec![OsString::from("--config-dir")],
    vec![OsString::from("--conf-dir"), OsString::new()],
    vec![OsString::from("--conf-dir=   ")],
    vec![OsString::from("--config-dir=")],
  ] {
    let err = resolve_conf_dir_from_args(&tail_args)
      .err()
      .ok_or("invalid --conf-dir arg list must fail")?;
    require_invalid(&err, "--conf-dir")?;
  }

  #[cfg(unix)]
  {
    let non_utf8_val = OsString::from_vec(b"/tmp/\xffbad".to_vec());
    let pair_err =
      resolve_conf_dir_from_args(&[OsString::from("--conf-dir"), non_utf8_val.clone()])
        .err()
        .ok_or("non-UTF-8 --conf-dir value must fail")?;
    require_invalid(&pair_err, "UTF-8")?;

    let alias_err = resolve_conf_dir_from_args(&[OsString::from("--config-dir"), non_utf8_val])
      .err()
      .ok_or("non-UTF-8 --config-dir value must fail")?;
    require_invalid(&alias_err, "UTF-8")?;

    let mut eq_bytes = b"--conf-dir=/tmp/".to_vec();
    eq_bytes.push(0xff);
    let eq_err = resolve_conf_dir_from_args(&[OsString::from_vec(eq_bytes)])
      .err()
      .ok_or("non-UTF-8 --conf-dir= must fail")?;
    require_invalid(&eq_err, "UTF-8")?;

    let mut alias_eq_bytes = b"--config-dir=/tmp/".to_vec();
    alias_eq_bytes.push(0xff);
    let alias_eq_err = resolve_conf_dir_from_args(&[OsString::from_vec(alias_eq_bytes)])
      .err()
      .ok_or("non-UTF-8 --config-dir= must fail")?;
    require_invalid(&alias_eq_err, "UTF-8")?;

    let guard_err = ConfReloadGuard::capture_from_args(
      &[OsString::from("--conf-dir")],
      CompiledRoleMask::current(),
    )
    .err()
    .ok_or("capture_from_args must fail closed on tail --conf-dir")?;
    require_invalid(&guard_err, "--conf-dir")?;
  }
  Ok(())
}

#[test]
fn load_dir_cfg_and_optional_nt_distinguish_io_errors_and_disabled_states() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();

  let file_as_dir = dir.join("not_a_dir");
  fs::write(&file_as_dir, b"file")?;
  let not_dir_err = load_dir_cfg(&file_as_dir)
    .err()
    .ok_or("file path as conf_dir must fail")?;
  require_invalid(&not_dir_err, "not a directory")?;

  #[cfg(unix)]
  {
    let loop_a = dir.join("loop_a");
    let loop_b = dir.join("loop_b");
    symlink(&loop_b, &loop_a)?;
    symlink(&loop_a, &loop_b)?;
    let loop_dir_err = load_dir_cfg(&loop_a)
      .err()
      .ok_or("symlink loop conf_dir must fail")?;
    require_invalid(&loop_dir_err, "failed to inspect")?;

    let node_loop_dir = TempDir::new();
    let nd = node_loop_dir.path();
    let node_a = nd.join("node.nt");
    let node_b = nd.join("node_b.nt");
    symlink(&node_b, &node_a)?;
    symlink(&node_a, &node_b)?;
    let node_loop_err = load_dir_cfg(nd)
      .err()
      .ok_or("symlink loop node.nt must fail with read error")?;
    require_invalid(&node_loop_err, "failed to read")?;

    let dangling_dir = TempDir::new();
    write_nt(dangling_dir.path(), "node.nt", "node_id: 1\n")?;
    let dns_dangling = dangling_dir.path().join("dns.nt");
    symlink(dangling_dir.path().join("missing_target.nt"), &dns_dangling)?;
    let opt_err = read_optional_nt_text(&dns_dangling, "dns.nt")
      .err()
      .ok_or("dangling optional symlink must fail")?;
    require_invalid(&opt_err, "dangling symlink")?;
    assert!(
      OptionalNtText::Unread.is_present(&dns_dangling),
      "OptionalNtText::Unread must fail closed on dangling symlink"
    );

    let dangling_node_dir = TempDir::new();
    let node_dangling = dangling_node_dir.path().join("node.nt");
    symlink(
      dangling_node_dir.path().join("missing_node.nt"),
      &node_dangling,
    )?;
    let guard_dangle_err = ConfReloadGuard::capture_from_args(
      &[
        OsString::from("--conf-dir"),
        dangling_node_dir.path().as_os_str().to_os_string(),
      ],
      CompiledRoleMask::current(),
    )
    .err()
    .ok_or("dangling node.nt must fail ConfReloadGuard::capture_from_args")?;
    require_invalid(&guard_dangle_err, "dangling symlink")?;
  }

  write_nt(dir, "node.nt", "node_id: 1\n")?;
  let dns_path = dir.join("dns.nt");
  assert!(!OptionalNtText::Missing.is_present(&dns_path));
  assert!(!OptionalNtText::Unread.is_present(&dns_path));
  assert!(!OptionalNtText::Text("").is_present(&dns_path));
  assert!(!OptionalNtText::Text("# comment\n").is_present(&dns_path));
  assert!(!OptionalNtText::Text("enabled: false\nlisten_port: 5353\n").is_present(&dns_path));
  assert!(OptionalNtText::Text("listen_port: 5353\n").is_present(&dns_path));
  assert!(OptionalNtText::Text(":::malformed:::").is_present(&dns_path));

  write_nt(dir, "dns.nt", "enabled: false\nlisten_port: 5353\n")?;
  assert!(!OptionalNtText::Unread.is_present(&dns_path));
  write_nt(dir, "dns.nt", "")?;
  assert!(!OptionalNtText::Unread.is_present(&dns_path));
  write_nt(dir, "dns.nt", "listen_port: 5353\n")?;
  assert!(OptionalNtText::Unread.is_present(&dns_path));

  fs::write(&dns_path, [0xff_u8, 0xfe])?;
  assert!(
    OptionalNtText::Unread.is_present(&dns_path),
    "OptionalNtText::Unread must fail closed on invalid UTF-8"
  );
  Ok(())
}

#[test]
fn assemble_dir_cfg_rejects_peer_endpoint_and_empty_consensus_peer_conflicts() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();

  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 1\n",
      "peer_endpoint_li: 127.0.0.1:19001\n",
      "storage:\n",
      "  peer_endpoint_li: 127.0.0.1:19002\n",
    ),
  )?;
  let peer_err = build_err(
    dir,
    full_mask(),
    "conflicting peer_endpoint_li and storage.peer_endpoint_li must fail",
  )?;
  require_invalid(&peer_err, "storage.peer_endpoint_li")?;

  // Matching top-level and storage.peer_endpoint_li succeeds.
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 1\n",
      "peer_endpoint_li: 127.0.0.1:19001,127.0.0.1:19002\n",
      "storage:\n",
      "  peer_endpoint_li: 127.0.0.1:19001, 127.0.0.1:19002\n",
    ),
  )?;
  let ok_cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert_eq!(
    ok_cfg.engine.shared.peer_endpoint_li,
    vec![
      String::from("127.0.0.1:19001"),
      String::from("127.0.0.1:19002")
    ]
  );

  // Explicit empty `consensus_peer_li` (`[]` on its own indented line in NestedText)
  // combined with non-empty `witness_li` must fail.
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 1\n",
      "consensus:\n",
      "  cluster_id: 1\n",
      "  consensus_peer_li:\n",
      "    []\n",
      "  witness_li:\n",
      "    - 1@127.0.0.1:19002\n",
    ),
  )?;
  let witness_err = build_err(
    dir,
    full_mask(),
    "explicit empty consensus_peer_li with non-empty witness_li must fail",
  )?;
  require_invalid(&witness_err, "conflicting consensus_peer_li and witness_li")?;
  Ok(())
}

#[test]
fn empty_dns_mail_and_malformed_disabled_sections_behave_fail_closed() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 1\n")?;

  // 0-byte, comment-only, and `{}` dns.nt / mail.nt stay disabled.
  for (dns_body, mail_body) in [
    ("", ""),
    ("# placeholder\n\n", "# placeholder\n"),
    ("{}", "{}"),
  ] {
    write_nt(dir, "dns.nt", dns_body)?;
    write_nt(dir, "mail.nt", mail_body)?;
    let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Dns));
    assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Mail));
    assert_eq!(cfg.node.dns_enabled, Some(false));
    assert_eq!(cfg.node.mail_enabled, Some(false));
  }

  // Malformed dns.nt / mail.nt are rejected even when disabled or without feature flags.
  write_nt(dir, "dns.nt", "enabled: false\nunknown_dns_field: 1\n")?;
  let dns_err = build_err(
    dir,
    CompiledRoleMask {
      dns: false,
      ..full_mask()
    },
    "unknown field in disabled dns.nt must fail",
  )?;
  require_invalid(&dns_err, "dns.nt")?;
  fs::remove_file(dir.join("dns.nt"))?;

  write_nt(dir, "mail.nt", "enabled: false\nports: bad_port\n")?;
  let mail_err = build_err(
    dir,
    CompiledRoleMask {
      mail: false,
      ..full_mask()
    },
    "malformed port in disabled mail.nt must fail",
  )?;
  require_invalid(&mail_err, "mail.nt")?;
  Ok(())
}

#[test]
fn effective_advertise_endpoints_rejects_u8_index_overflow() -> TestResult {
  let mut svc = ConfDirServicesCfg::default();
  for idx in 0..=256_u16 {
    let oct3 = idx / 256;
    let oct4 = idx % 256;
    let addr: SocketAddr = format!("10.0.{oct3}.{oct4}:9000").parse()?;
    svc.peer_listen_li.push(addr);
  }
  let err = svc
    .effective_advertise_endpoints(None)
    .err()
    .ok_or("257 peer listeners must fail u8 nic_group conversion")?;
  assert!(
    matches!(err, Error::Invalid(ref msg) if msg.contains("u8")),
    "expected u8 overflow error, got {err:?}"
  );
  Ok(())
}

#[test]
fn raw_dev_cache_fails_closed_on_probe_errors_and_overflow() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  let file_path = dir.join("raw.img");
  let sub_dir = dir.join("dir_target");
  let missing_path = dir.join("missing.img");
  fs::write(&file_path, b"img")?;
  fs::create_dir(&sub_dir)?;

  let list = vec![
    NvmeDeviceCfg {
      path: file_path.clone(),
      ..NvmeDeviceCfg::default()
    },
    NvmeDeviceCfg {
      path: sub_dir.clone(),
      ..NvmeDeviceCfg::default()
    },
    NvmeDeviceCfg {
      path: missing_path.clone(),
      ..NvmeDeviceCfg::default()
    },
  ];
  let ok_cache = RawDevCache::try_preload(&list)?;
  assert!(ok_cache.try_is_raw_dev_path(&file_path)?);
  assert!(!ok_cache.try_is_raw_dev_path(&sub_dir)?);
  assert!(!ok_cache.try_is_raw_dev_path(&missing_path)?);
  assert!(ok_cache.try_is_raw_dev_path(&PathBuf::from("/dev/null"))?);

  #[cfg(unix)]
  {
    let dangling = dir.join("dangling.img");
    symlink(dir.join("absent.img"), &dangling)?;
    let dangle_err = RawDevCache::try_preload(&[NvmeDeviceCfg {
      path: dangling.clone(),
      ..NvmeDeviceCfg::default()
    }])
    .err()
    .ok_or("dangling symlink raw dev path must fail")?;
    require_invalid(&dangle_err, "dangling symlink")?;

    let fail_closed = RawDevCache::preload(&[NvmeDeviceCfg {
      path: dangling.clone(),
      ..NvmeDeviceCfg::default()
    }]);
    assert!(fail_closed.is_raw_dev_path(&dangling));
    assert!(fail_closed.try_is_raw_dev_path(&dangling).is_err());

    let loop_a = dir.join("raw_loop_a");
    let loop_b = dir.join("raw_loop_b");
    symlink(&loop_b, &loop_a)?;
    symlink(&loop_a, &loop_b)?;
    let loop_err = RawDevCache::try_preload(&[NvmeDeviceCfg {
      path: loop_a.clone(),
      ..NvmeDeviceCfg::default()
    }])
    .err()
    .ok_or("symlink loop raw dev path must fail")?;
    require_invalid(&loop_err, "failed to inspect")?;
    assert!(
      RawDevCache::preload(&[NvmeDeviceCfg {
        path: loop_a.clone(),
        ..NvmeDeviceCfg::default()
      }])
      .is_raw_dev_path(&loop_a)
    );
  }

  let mut many = Vec::with_capacity(257);
  for idx in 0..257_usize {
    many.push(NvmeDeviceCfg {
      path: dir.join(format!("missing_{idx}.img")),
      ..NvmeDeviceCfg::default()
    });
  }
  let cap_err = RawDevCache::try_preload(&many)
    .err()
    .ok_or("257 distinct non-/dev/ paths must exceed RAW_DEV_CACHE_CAP")?;
  require_invalid(&cap_err, "capacity")?;

  let overflow_cache = RawDevCache::preload(&many);
  assert!(!overflow_cache.is_raw_dev_path(&many[0].path));
  assert!(overflow_cache.is_raw_dev_path(&many[256].path));
  assert!(overflow_cache.try_is_raw_dev_path(&many[256].path).is_err());
  Ok(())
}
