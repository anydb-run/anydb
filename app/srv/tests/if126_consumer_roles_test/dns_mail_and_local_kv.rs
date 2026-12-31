#[cfg(any(feature = "dns", feature = "mail_send"))]
use core::time::Duration;
#[cfg(feature = "mail_send")]
use std::net::TcpStream;
#[cfg(feature = "dns")]
use std::net::UdpSocket;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvRpcErr, KvScanReq, KvTxnAbortReq, KvTxnCommitReq,
  KvTxnDeleteRangeReq, KvTxnGetReq, KvTxnLockReq, KvTxnPrepareReq, KvTxnScanReq, KvTxnStatusReq,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
#[cfg(feature = "mail_send")]
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::ShardId;
use hio::Runtime;
use hlc_clock::HlcTs;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use {
  anydb_mock_kv::MemKvStore,
  anydb_spi_kv::{KeyRange, KvStore},
  anydb_spi_type::EngineMask,
  anydb_srv::{error::Error, role::NodeRole, server::run_generic_topology_until_unpinned},
  anydb_tenant::TenantPlane,
  hio_chan::mpmc,
};

#[cfg(any(feature = "dns", feature = "mail_send"))]
use super::support::{base_consumer_cfg, drain_cnt, spawn_remote_kv_srv, unique_dir};
#[cfg(feature = "mail_send")]
use super::support::{free_tcp_port, spawn_remote_obj_srv};

#[cfg(feature = "dns")]
#[test]
fn if126_dns_single_feature_remote_kv_wire_query_and_readiness_check() {
  use anydb_dns_core::{DnsPlane, RecordReq};
  use anydb_spi_type::TenantId;

  let dir = unique_dir("dns");
  let dns_port = UdpSocket::bind("127.0.0.1:0")
    .unwrap()
    .local_addr()
    .unwrap()
    .port();
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: example.test\n"
    ),
  )
  .expect("dns.nt");
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("dns-verify.nt");
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .expect("dkim.nt");

  let mut cfg_no_kv = base_consumer_cfg(&dir, vec![NodeRole::Dns]);
  cfg_no_kv.node.dns_enabled = Some(true);
  let no_kv_err = run_generic_topology_until_unpinned(cfg_no_kv.clone(), mpmc::null_async().1)
    .expect_err("dns without kv_peer_li must fail readiness");
  assert!(
    matches!(no_kv_err, Error::Invalid(ref msg) if msg.contains("kv_peer_li")),
    "unexpected dns readiness error: {no_kv_err:?}"
  );

  let seed_pairs = Runtime::new().expect("rt seed").block_on(Box::pin(async {
    let seed_kv = MemKvStore::new();
    let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
    plane
      .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
      .await
      .expect("root");
    let dns_plane = DnsPlane::new(seed_kv.clone()).expect("dns plane");
    let zone = dns_plane
      .create_zone(TenantId::ROOT, "example.test", false, 1)
      .await
      .expect("zone");
    dns_plane
      .put_record(&RecordReq {
        tenant_id: TenantId::ROOT,
        zone_id: zone.zone_id,
        owner_name: "a.example.test",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[192, 0, 2, 42],
        now_ms: 2,
      })
      .await
      .expect("put A record");
    seed_kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("dump seed")
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect::<Vec<_>>()
  }));

  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);
  cfg_no_kv.node.kv_peer_li = vec![kv_addr];
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_no_kv, stop_rx))
    .expect("spawn dns");

  let mut pkt = vec![
    0xAB, 0xCD, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  ];
  for lbl in ["a", "example", "test"] {
    pkt.push(u8::try_from(lbl.len()).unwrap());
    pkt.extend_from_slice(lbl.as_bytes());
  }
  pkt.extend_from_slice(&[0x00, 0x00, 0x01, 0x00, 0x01]);
  let client = UdpSocket::bind("127.0.0.1:0").expect("udp cli");
  client
    .set_read_timeout(Some(Duration::from_millis(200)))
    .expect("timeout");
  let mut reply = [0_u8; 512];
  let mut got = 0;
  for _ in 0..40 {
    let _ = client.send_to(
      &pkt,
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), dns_port),
    );
    if let Ok((n, _)) = client.recv_from(&mut reply)
      && n >= 16
      && reply[0] == 0xAB
      && reply[1] == 0xCD
    {
      got = n;
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  assert!(got >= 16 && (reply[3] & 0x0F) == 0 && u16::from_be_bytes([reply[6], reply[7]]) >= 1);
  assert!(
    reply[..got].windows(4).any(|w| w == [192, 0, 2, 42]),
    "missing A RDATA in reply"
  );
  assert!(drain_cnt(&kv_ops) >= 1);
  assert!(
    !dir.join("obj-core-0").exists(),
    "dns role must create 0 local drives"
  );
  drop((stop_tx, kv_stop));
  h.join().unwrap().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "mail_send")]
#[test]
fn if126_mail_send_single_feature_remote_kv_obj_smtp_and_readiness_check() {
  use std::io::{BufRead, BufReader, Write};

  use anydb_mail_core::{ACTION_MAILBOX, CreateAccountReq, MailPlane, ROUTE_EXACT, RouteRuleReq};
  use anydb_spi_type::TenantId;

  let dir = unique_dir("mail");
  let smtp_port = free_tcp_port();
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx.example.test\nbucket_resource_id: 1\nports:\n  - {smtp_port}\n"),
  )
  .expect("mail.nt");
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .expect("dkim.nt");

  let mut cfg = base_consumer_cfg(&dir, vec![NodeRole::Mail]);
  cfg.node.mail_enabled = Some(true);
  let no_kv_err = run_generic_topology_until_unpinned(cfg.clone(), mpmc::null_async().1)
    .expect_err("mail_send without kv_peer_li must fail readiness");
  assert!(
    matches!(no_kv_err, Error::Invalid(ref msg) if msg.contains("KV and Object")),
    "unexpected mail readiness error without kv_peer_li: {no_kv_err:?}"
  );
  let (kv_addr_dummy, _, kv_stop_dummy, kv_h_dummy) = spawn_remote_kv_srv(Vec::new());
  cfg.node.kv_peer_li = vec![kv_addr_dummy];
  let no_obj_err = run_generic_topology_until_unpinned(cfg.clone(), mpmc::null_async().1)
    .expect_err("mail_send without obj_peer_li must fail readiness");
  assert!(
    matches!(no_obj_err, Error::Invalid(ref msg) if msg.contains("KV and Object")),
    "unexpected mail readiness error without obj_peer_li: {no_obj_err:?}"
  );
  drop(kv_stop_dummy);
  kv_h_dummy.join().unwrap();

  let seed_pairs = Runtime::new().expect("rt seed").block_on(Box::pin(async {
    let seed_kv = MemKvStore::new();
    let seed_obj = MemObjStore::new();
    let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
    plane
      .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
      .await
      .expect("root");
    let mp = MailPlane::new(seed_kv.clone(), seed_obj).expect("mail plane");
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = mp
      .create_domain(TenantId::ROOT, "example.test", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    mp.verify_domain(TenantId::ROOT, dom.domain_id, 2)
      .await
      .expect("verify");
    let account = mp
      .create_account(&CreateAccountReq {
        tenant_id: TenantId::ROOT,
        domain_id: dom.domain_id,
        local_part: "user",
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    mp.create_route_rule(&RouteRuleReq {
      tenant_id: TenantId::ROOT,
      domain_id: dom.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "user",
      action: ACTION_MAILBOX,
      action_target: &account.account_id.to_string(),
      stop_on_match: true,
    })
    .await
    .expect("route rule");
    seed_kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("dump seed")
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect::<Vec<_>>()
  }));

  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);
  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  cfg.node.kv_peer_li = vec![kv_addr];
  cfg.node.obj_peer_li = vec![obj_addr];
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn mail");

  let smtp_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), smtp_port);
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(s) = TcpStream::connect(smtp_addr) {
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let s = stream.expect("smtp port bound");
  s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
  let mut w = s.try_clone().unwrap();
  let mut r = BufReader::new(s);
  let mut line = String::new();
  r.read_line(&mut line).unwrap();
  assert!(line.starts_with("220 "), "{line}");
  for cmd in [
    "EHLO client.test\r\n",
    "MAIL FROM:<sender@outside.test>\r\n",
    "RCPT TO:<user@example.test>\r\n",
    "DATA\r\n",
  ] {
    w.write_all(cmd.as_bytes()).unwrap();
    line.clear();
    r.read_line(&mut line).unwrap();
    while line.len() >= 4 && line.as_bytes()[3] == b'-' {
      line.clear();
      r.read_line(&mut line).unwrap();
    }
    assert!(
      line.starts_with("250 ") || line.starts_with("354 "),
      "cmd `{cmd}` -> `{line}`"
    );
  }
  w.write_all(b"From: <sender@outside.test>\r\nTo: <user@example.test>\r\nSubject: if126\r\n\r\nhello remote\r\n.\r\n").unwrap();
  line.clear();
  r.read_line(&mut line).unwrap();
  assert!(line.starts_with("250 "), "DATA end -> `{line}`");
  w.write_all(b"QUIT\r\n").unwrap();

  assert!(
    drain_cnt(&obj_cnt.puts) >= 1,
    "mail_send must store message via remote ObjStore"
  );
  assert!(drain_cnt(&kv_ops) >= 2);
  assert!(
    !dir.join("obj-core-0").exists(),
    "mail_send role must create 0 local drives"
  );
  drop((stop_tx, kv_stop, obj_stop));
  h.join().unwrap().unwrap();
  kv_h.join().unwrap();
  obj_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if153_absent_local_kv_returns_exact_shard_not_held() {
  use anydb_srv::server::kv_adapter::NodeLocalKv;

  let local = NodeLocalKv::default();
  assert!(matches!(local, NodeLocalKv::Absent));
  let target = ShardId(7);
  let prep = KvTxnPrepareReq {
    shard_id: target.0,
    epoch: None,
    txn_id: 1,
    start_ms: 1,
    start_log: 0,
    primary_key: b"k".to_vec(),
    is_primary: true,
    lock_ttl_ms: 1000,
    item_li: Vec::new(),
  };
  Runtime::new().expect("rt").block_on(Box::pin(async {
    assert_eq!(
      local.get(target, None, b"k").await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.put(target, None, b"k".to_vec(), b"v".to_vec()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.delete(target, None, b"k".to_vec()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .scan(
          target,
          None,
          &KvScanReq {
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            reverse: false,
            limit: 1
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.txn_prepare(target, None, prep.clone()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_commit(
          target,
          None,
          KvTxnCommitReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            commit_ms: 2,
            commit_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_abort(
          target,
          None,
          KvTxnAbortReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            primary_key: b"k".to_vec()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_status(
          target,
          None,
          KvTxnStatusReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_unlock(
          target,
          None,
          KvTxnUnlockReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            decision_kind: 0,
            commit_ms: 0,
            commit_log: 0,
            key_li: Vec::new()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_get(
          target,
          None,
          KvTxnGetReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            key: b"k".to_vec(),
            read_ms: 1,
            read_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_single_commit(target, None, prep, HlcTs::new(2, 0))
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_scan(
          target,
          None,
          KvTxnScanReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            reverse: false,
            key_only: false,
            limit: 1,
            read_ms: 1,
            read_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_lock(
          target,
          None,
          KvTxnLockReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            key_li: Vec::new(),
            primary_key: b"k".to_vec(),
            mode: 1,
            wait: 1,
            lease_ttl_ms: 1000
          },
          None
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_unlock_pess(
          target,
          None,
          KvTxnUnlockPessReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            key_li: Vec::new()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_delete_range(
          target,
          None,
          KvTxnDeleteRangeReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            check_only: true
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .poll_cdc(
          target,
          None,
          KvPollCdcReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            after_ms: 0,
            after_log: 0,
            after_seq: 0,
            limit: 8,
            include_same_ts: false
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
  }));
}
