//! Dynamic `MailDynamic` synthesis, DKIM rotation, and `DrainGate` lifecycle tests.

use core::{error::Error, time::Duration};
use std::{fs, path::Path};

use anydb_dns_core::DnsPlane;
use anydb_dns_server::DkimKeyring;
use anydb_mail_core::{HostIpRecord, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::{TenantId, cname_slug};
use anydb_srv::{
  error::Result as SrvResult,
  service::{
    PreloadedServices, PreloadedSpawnOpt, spawn_core_services_preloaded,
    spawn_dns_listeners_with_gate, spawn_dns_listeners_with_keyring,
  },
};
use hio::{JoinHandle, Runtime};
use hio_exec::sleep;
use sd_reload::DrainGate;

use super::{
  TempTestDir, TestResult, alloc_ports, assert_both_has, assert_both_nxdomain,
  assert_both_replaced, contains_bytes, dns_ancount, dns_cfg_on, dns_rcode, free_dns_port,
  join_handles, put_txt, query_tcp, query_udp, write_dns_conf,
};

fn spawn_preloaded_dynamic_dns(
  kv: &MemKvStore,
  dir: &Path,
  port: u16,
  stop: &Shutdown,
  gate: &DrainGate,
) -> Result<Vec<JoinHandle<SrvResult<()>>>, Box<dyn Error>> {
  write_dns_conf(dir, port, Some("base.example"))?;
  let preloaded = PreloadedServices::load(dir, true, false)?;
  Ok(spawn_core_services_preloaded(
    kv.clone(),
    None::<MemObjStore>,
    stop,
    PreloadedSpawnOpt {
      preloaded: &preloaded,
      enable_dns: true,
      enable_mail: false,
      gate: Some(gate),
    },
  )?)
}

fn write_dkim_conf(dir: &Path, key_byte: u8) -> TestResult {
  let hex = format!("{key_byte:02x}").repeat(32);
  fs::write(dir.join("dkim.nt"), format!("v1: {hex}\n"))?;
  Ok(())
}

fn make_host_ip(host_name: &str, ipv4: [u8; 4], reported_ms: u64) -> HostIpRecord {
  HostIpRecord {
    host_id: 1,
    tenant_id: TenantId::ROOT.get(),
    host_name: String::from(host_name),
    role_mask: 1,
    ipv4_raw: ipv4.to_vec(),
    v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
    v6_ptr_delegated: true,
    weight: 10,
    warmup_started_ms: None,
    reported_ms,
  }
}

struct DynamicSeed {
  kv: MemKvStore,
  keyring: DkimKeyring,
  mail: MailPlane<MemKvStore, MemObjStore>,
  dns_plane: DnsPlane<MemKvStore>,
  example_zone_id: u64,
  domain_id: u64,
}

async fn seed_dynamic_env() -> Result<DynamicSeed, Box<dyn Error>> {
  let kv = MemKvStore::new();
  let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
  let mail = MailPlane::new(kv.clone(), MemObjStore::new())?.with_dkim_keyring(keyring.clone());
  mail
    .report_host_ip(TenantId::ROOT, &make_host_ip("edge1", [203, 0, 113, 10], 1))
    .await?;
  let (dom, _) = mail
    .create_domain(TenantId::ROOT, "example.com", 1, 1, 2)
    .await?;
  mail.verify_domain(TenantId::ROOT, dom.domain_id, 3).await?;
  mail
    .dkim_rotate_immediate(TenantId::ROOT, dom.domain_id, 4)
    .await?;

  let dns_plane = DnsPlane::new(kv.clone())?;
  let zone = dns_plane
    .create_zone(TenantId::ROOT, "example.com", false, 5)
    .await?;
  dns_plane
    .create_zone(TenantId::ROOT, "base.example", false, 6)
    .await?;
  dns_plane
    .create_zone(TenantId::ROOT, "ip6.arpa", true, 7)
    .await?;

  Ok(DynamicSeed {
    kv,
    keyring,
    mail,
    dns_plane,
    example_zone_id: zone.zone_id,
    domain_id: dom.domain_id,
  })
}

#[test]
fn dns_listeners_synthesize_dynamic_spf_mx_fcrdns_and_honor_drain_gate() -> TestResult {
  let port = free_dns_port()?;
  Runtime::new()?.block_on(Box::pin(async {
    let env = seed_dynamic_env().await?;
    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let cfg = dns_cfg_on(port, Some("base.example"));
    let handle_li = spawn_dns_listeners_with_keyring(
      env.kv.clone(),
      &stop,
      cfg.clone(),
      Some(gate.clone()),
      env.keyring.clone(),
    )?;
    assert_eq!(gate.in_flight(), 2, "UDP + TCP must each hold a DrainGuard");

    // 1. Dynamic SPF (_spf TXT) and MX (mx. MX) must succeed with synthesized host info.
    let spf_resp = query_udp(port, 0x1001, "_spf.example.com", 16).await?;
    assert_eq!(dns_rcode(&spf_resp), 0);
    assert!(dns_ancount(&spf_resp) >= 1 && contains_bytes(&spf_resp, b"ip4:203.0.113.10"));
    let mx_resp = query_tcp(port, 0x1002, "mx.example.com", 15).await?;
    assert_eq!(dns_rcode(&mx_resp), 0);
    assert!(dns_ancount(&mx_resp) >= 1 && contains_bytes(&mx_resp, b"edge1"));

    // 2. Dynamic FCrDNS (AAAA qtype 28) must synthesize the deterministic v6 address.
    let fcrdns_resp = query_udp(
      port,
      0x1003,
      "v6-0000000000000005.edge1.v6.base.example",
      28,
    )
    .await?;
    assert_eq!(dns_rcode(&fcrdns_resp), 0);
    assert!(dns_ancount(&fcrdns_resp) >= 1);
    const V6: [u8; 16] = [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5];
    assert!(contains_bytes(&fcrdns_resp, &V6));

    // 3. Draining the gate shuts listeners down cleanly and drops guards to zero.
    gate.drained().await;
    assert_eq!(gate.in_flight(), 0);
    join_handles(handle_li).await?;
    let blocked = spawn_dns_listeners_with_keyring(env.kv, &stop, cfg, Some(gate), env.keyring)?;
    assert!(blocked.is_empty());
    Ok(())
  }))
}

#[test]
fn dns_static_vs_mail_dynamic_contrast_under_same_tenant() -> TestResult {
  let [static_port, dynamic_port] = alloc_ports()?;

  Runtime::new()?.block_on(Box::pin(async {
    let env = seed_dynamic_env().await?;
    put_txt(
      &env.dns_plane,
      env.example_zone_id,
      "static.example.com",
      "explicit-static-txt",
      8,
    )
    .await?;

    let stop = Shutdown::new();
    let static_cfg = dns_cfg_on(static_port, None);
    let dynamic_cfg = dns_cfg_on(dynamic_port, Some("base.example"));
    let static_handles = spawn_dns_listeners_with_gate(env.kv.clone(), &stop, static_cfg, None)?;
    let dynamic_handles =
      spawn_dns_listeners_with_keyring(env.kv, &stop, dynamic_cfg, None, env.keyring)?;
    // Each listener set owns one UDP, one TCP and one CDC watch task.
    assert_eq!((static_handles.len(), dynamic_handles.len()), (3, 3));

    let dkim_owner = format!("s1.{}.dkim.example.com", cname_slug(env.domain_id));

    // Static configuration serves explicit records while dynamic owners remain NXDOMAIN.
    assert_both_has(
      static_port,
      0x3001,
      "static.example.com",
      16,
      b"explicit-static-txt",
    )
    .await?;
    assert_both_nxdomain(static_port, 0x3003, "_spf.example.com", 16).await?;
    assert_both_nxdomain(static_port, 0x3005, "mx.example.com", 15).await?;
    assert_both_nxdomain(static_port, 0x3007, &dkim_owner, 16).await?;

    // MailDynamic configuration serves both explicit records and synthesized dynamic records.
    assert_both_has(
      dynamic_port,
      0x3101,
      "static.example.com",
      16,
      b"explicit-static-txt",
    )
    .await?;
    assert_both_has(
      dynamic_port,
      0x3103,
      "_spf.example.com",
      16,
      b"ip4:203.0.113.10",
    )
    .await?;
    assert_both_has(dynamic_port, 0x3105, "mx.example.com", 15, b"edge1").await?;
    assert_both_has(dynamic_port, 0x3107, &dkim_owner, 16, b"v=DKIM1; ").await?;

    let static_spf = query_udp(static_port, 0x3201, "_spf.example.com", 16).await?;
    let dynamic_spf = query_udp(dynamic_port, 0x3202, "_spf.example.com", 16).await?;
    assert_eq!((dns_rcode(&static_spf), dns_rcode(&dynamic_spf)), (3, 0));
    assert!(contains_bytes(&dynamic_spf, b"ip4:203.0.113.10"));

    stop.trigger();
    join_handles(static_handles).await?;
    join_handles(dynamic_handles).await?;
    Ok(())
  }))
}

#[test]
fn dns_dynamic_cdc_invalidation_serves_latest_generation_across_udp_and_tcp() -> TestResult {
  let port = free_dns_port()?;
  Runtime::new()?.block_on(Box::pin(async {
    let env = seed_dynamic_env().await?;
    let stop = Shutdown::new();
    let cfg = dns_cfg_on(port, Some("base.example"));
    let handle_li =
      spawn_dns_listeners_with_keyring(env.kv.clone(), &stop, cfg, None, env.keyring.clone())?;

    let slug = cname_slug(env.domain_id);
    let s1_owner = format!("s1.{slug}.dkim.example.com");
    let s2_owner = format!("s2.{slug}.dkim.example.com");

    // Warm generation 1 across both UDP and TCP in the shared AuthorityService cache.
    assert_both_has(port, 0x4001, "_spf.example.com", 16, b"ip4:203.0.113.10").await?;
    assert_both_has(port, 0x4003, "mx.example.com", 15, b"edge1").await?;
    assert_both_has(port, 0x4005, &s1_owner, 16, b"v=DKIM1; ").await?;
    assert_both_nxdomain(port, 0x4007, &s2_owner, 16).await?;

    // Mutate dynamic host IP and rotate DKIM generation (slot 0 -> slot 1) while running.
    env
      .mail
      .report_host_ip(
        TenantId::ROOT,
        &make_host_ip("edge2", [203, 0, 113, 20], 10),
      )
      .await?;
    let promoted = env
      .mail
      .dkim_rotate_immediate(TenantId::ROOT, env.domain_id, 11)
      .await?;
    assert_eq!(promoted.slot, 1);
    assert_eq!(promoted.generation, 2);

    // Wait for CDC invalidation to reach UDP, then assert UDP and TCP immediately agree on gen 2.
    let mut invalidated = false;
    for attempt in 0..80_u16 {
      let spf_udp = query_udp(port, 0x4100 + attempt, "_spf.example.com", 16).await?;
      let s2_udp = query_udp(port, 0x4200 + attempt, &s2_owner, 16).await?;
      if contains_bytes(&spf_udp, b"ip4:203.0.113.20")
        && !contains_bytes(&spf_udp, b"203.0.113.10")
        && dns_rcode(&s2_udp) == 0
        && contains_bytes(&s2_udp, b"v=DKIM1; ")
      {
        invalidated = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(invalidated, "dynamic CDC invalidation missed generation 2");

    assert_both_replaced(
      port,
      0x4301,
      "_spf.example.com",
      16,
      (b"ip4:203.0.113.20", b"203.0.113.10"),
    )
    .await?;
    assert_both_replaced(port, 0x4303, "mx.example.com", 15, (b"edge2", b"edge1")).await?;
    assert_both_has(port, 0x4305, &s2_owner, 16, b"v=DKIM1; ").await?;
    assert_both_nxdomain(port, 0x4307, &s1_owner, 16).await?;

    stop.trigger();
    join_handles(handle_li).await
  }))
}

#[test]
fn dns_drain_gate_restarts_on_new_ports_without_stale_cache_across_two_rounds() -> TestResult {
  let [port_0, port_1, port_2] = alloc_ports()?;
  let tmp = TempTestDir::new("dynamic_drain")?;

  Runtime::new()?.block_on(Box::pin(async {
    let env = seed_dynamic_env().await?;
    write_dkim_conf(tmp.path(), 0x55)?;
    let mut prev_gate = DrainGate::new();
    let mut prev_stop = Shutdown::new();
    let mut prev_handles =
      spawn_preloaded_dynamic_dns(&env.kv, tmp.path(), port_0, &prev_stop, &prev_gate)?;
    assert_eq!(prev_gate.in_flight(), 2);

    // Warm round-0 dynamic and negative caches before draining.
    assert_both_has(port_0, 0x5001, "_spf.example.com", 16, b"ip4:203.0.113.10").await?;
    assert_both_has(port_0, 0x5003, "mx.example.com", 15, b"edge1").await?;
    assert_both_nxdomain(port_0, 0x5005, "r1.example.com", 16).await?;
    assert_both_nxdomain(port_0, 0x5007, "r2.example.com", 16).await?;

    for (idx, (port, gen_num)) in [(port_1, 2_u8), (port_2, 3_u8)].into_iter().enumerate() {
      let (host, stale_host) = (format!("edge{gen_num}"), format!("edge{}", gen_num - 1));
      let (octet, stale_octet) = (gen_num * 10, (gen_num - 1) * 10);
      let (owner, txt_val) = (
        format!("r{}.example.com", idx + 1),
        format!("gen-{}", idx + 1),
      );

      prev_gate.drained().await;
      assert_eq!(prev_gate.in_flight(), 0);
      let blocked = spawn_preloaded_dynamic_dns(&env.kv, tmp.path(), port, &prev_stop, &prev_gate)?;
      assert!(blocked.is_empty(), "draining gate must refuse round {idx}");
      join_handles(prev_handles).await?;

      let ipv4 = [203, 0, 113, octet];
      env
        .mail
        .report_host_ip(
          TenantId::ROOT,
          &make_host_ip(&host, ipv4, u64::from(gen_num) + 10),
        )
        .await?;
      put_txt(
        &env.dns_plane,
        env.example_zone_id,
        &owner,
        &txt_val,
        u64::from(gen_num) + 20,
      )
      .await?;

      let gate = DrainGate::new();
      let stop = Shutdown::new();
      let handles = spawn_preloaded_dynamic_dns(&env.kv, tmp.path(), port, &stop, &gate)?;
      assert_eq!(gate.in_flight(), 2);

      // Fresh listener on the new port must immediately serve latest dynamic and explicit state.
      let (new_ip, old_ip) = (
        format!("ip4:203.0.113.{octet}"),
        format!("203.0.113.{stale_octet}"),
      );
      let id_base = 0x5100 + u16::try_from(idx * 8)?;
      assert_both_replaced(
        port,
        id_base,
        "_spf.example.com",
        16,
        (new_ip.as_bytes(), old_ip.as_bytes()),
      )
      .await?;
      assert_both_replaced(
        port,
        id_base + 2,
        "mx.example.com",
        15,
        (host.as_bytes(), stale_host.as_bytes()),
      )
      .await?;
      assert_both_has(port, id_base + 4, &owner, 16, txt_val.as_bytes()).await?;

      prev_gate = gate;
      prev_handles = handles;
      prev_stop = stop;
    }

    prev_gate.drained().await;
    assert_eq!(prev_gate.in_flight(), 0);
    join_handles(prev_handles).await
  }))?;
  tmp.cleanup()
}
