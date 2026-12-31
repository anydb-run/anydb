//! Stateless submission gateway child process for the ML10 full-chain E2E test.

use core::{fmt::Display, result::Result as CoreResult, time::Duration};
use std::{
  env::{self, VarError},
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  path::PathBuf,
  process::{Child, Command, Stdio},
  rc::Rc,
  thread,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId, cname_slug};
use anydb_srv::{
  DaemonCfg,
  config::EngineCfg,
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    node_kv::{NodeKvBootOpts, boot_node_kv_with_mesh},
    node_obj::boot_node_obj,
  },
  service::{
    CreateAccountReq, DirectTarget, DkimSignMaterial, DnsPlane, HostIpRecord, MailPlane,
    MailPortOpt, MailSourcePicker, OUTBOX_PENDING, PreloadedServices, RecordReq, ServerRole,
    SmtpClient, SmtpClientCfg, SmtpOutboundSpi, dkim_material_for, encode_name_wire,
    helo_for_source, spawn_mail_listener_for_role,
  },
};
use anydb_tenant::{RuleArgs, TenantPlane};
use hio::{
  Runtime,
  cert::{
    SharedCfg,
    client::{client_config_builder, load_pem_root_store},
  },
  conn::arm_shutdown,
  current_net_core, spawn_local,
  time::sleep,
};
use hio_exec::cold_pin;

use super::wire::{encode_pg_hex, txt_rdata_wire};

/// Environment variable carrying the submission gateway child specification.
pub(crate) const SUBMIT_CHILD_ENV: &str = "ANYDB_ML10_SUBMIT_CHILD";
/// Child test entry point invoked with `--exact`.
const SUBMIT_CHILD_TEST: &str = "submit_child::ml10_submit_gateway_child";

fn err_str(err: impl Display) -> String {
  err.to_string()
}

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|dur| u64::try_from(dur.as_millis()).ok())
    .unwrap_or(1)
    .max(1)
}

fn peer_offset(base: SocketAddr, offset: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port().saturating_add(offset))
}

#[derive(Clone)]
pub(crate) struct SubmitChildSpec {
  pub(crate) node_id: u32,
  pub(crate) conf_dir: PathBuf,
  pub(crate) admin_listen: SocketAddr,
  pub(crate) peer1: SocketAddr,
  pub(crate) submit_port: u16,
  pub(crate) dns_port: u16,
  pub(crate) sink_port: u16,
  pub(crate) ready_file: PathBuf,
  pub(crate) root_base: String,
  pub(crate) domain_name: String,
  pub(crate) local_part: String,
  pub(crate) password: String,
  pub(crate) sink_rcpt: String,
}

impl SubmitChildSpec {
  fn encode(&self) -> String {
    [
      self.node_id.to_string(),
      self.conf_dir.display().to_string(),
      self.admin_listen.to_string(),
      self.peer1.to_string(),
      self.submit_port.to_string(),
      self.dns_port.to_string(),
      self.sink_port.to_string(),
      self.ready_file.display().to_string(),
      self.root_base.clone(),
      self.domain_name.clone(),
      self.local_part.clone(),
      self.password.clone(),
      self.sink_rcpt.clone(),
    ]
    .join("|")
  }

  fn parse(raw: &str) -> Result<Self, String> {
    let field_li: Vec<&str> = raw.split('|').collect();
    if field_li.len() != 13 {
      return Err(format!("malformed submit child spec: {raw}"));
    }
    Ok(Self {
      node_id: field_li[0].parse().map_err(err_str)?,
      conf_dir: PathBuf::from(field_li[1]),
      admin_listen: field_li[2].parse().map_err(err_str)?,
      peer1: field_li[3].parse().map_err(err_str)?,
      submit_port: field_li[4].parse().map_err(err_str)?,
      dns_port: field_li[5].parse().map_err(err_str)?,
      sink_port: field_li[6].parse().map_err(err_str)?,
      ready_file: PathBuf::from(field_li[7]),
      root_base: field_li[8].to_owned(),
      domain_name: field_li[9].to_owned(),
      local_part: field_li[10].to_owned(),
      password: field_li[11].to_owned(),
      sink_rcpt: field_li[12].to_owned(),
    })
  }

  fn daemon_cfg(&self) -> DaemonCfg {
    DaemonCfg {
      engine: AnyDbConfig {
        shared: SharedEngineCfg {
          data_dir: None,
          node_id: Some(self.node_id),
          worker_core_cnt: 1,
          usage_flush_interval_ms: 60_000,
          ..SharedEngineCfg::default()
        },
        ..AnyDbConfig::default()
      },
      engine_li: vec![EngineCfg {
        kind: EngineId::PG,
        enabled: false,
        plain_listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls_listen: None,
      }],
      admin_listen: self.admin_listen,
      uds_dir: None,
      admin_uds: None,
      node_key: None,
      conf_dir: self.conf_dir.clone(),
      shutdown_grace_ms: 1_500,
      node: NodeRoleCfg {
        enabled_role_li: vec![NodeRole::Mail],
        peer_listen: None,
        dns_enabled: Some(false),
        mail_enabled: Some(true),
        kv_peer_li: vec![self.peer1],
        obj_peer_li: vec![peer_offset(self.peer1, 1)],
        consensus_peer_li: vec![(1, peer_offset(self.peer1, 2))],
        cluster_id: Some(1),
        ..NodeRoleCfg::default()
      },
      dir_services: Default::default(),
    }
  }
}

pub(crate) fn spawn_submit_child(spec: &SubmitChildSpec) -> Result<Child, String> {
  let exe = env::current_exe().map_err(err_str)?;
  Command::new(exe)
    .args(["--exact", SUBMIT_CHILD_TEST])
    .env(SUBMIT_CHILD_ENV, spec.encode())
    .stdin(Stdio::null())
    .spawn()
    .map_err(|err| format!("spawn submit child: {err}"))
}

struct SubmitOutbound<B: KvStore + Clone, O: ObjStore> {
  plane: Rc<MailPlane<B, O>>,
  picker: MailSourcePicker<B, O>,
  fallback_host: String,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + 'static> SmtpOutboundSpi for SubmitOutbound<B, O> {
  type Picker = MailSourcePicker<B, O>;
  type Err = String;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> CoreResult<String, Self::Err> {
    Ok(helo_for_source(src_ip, sender_domain, &self.fallback_host))
  }

  async fn dkim_key(&self, sender_domain: &str) -> CoreResult<Vec<DkimSignMaterial>, Self::Err> {
    dkim_material_for(&self.plane, sender_domain)
      .await
      .map_err(err_str)
  }
}

fn build_mx_rdata(pref: u16, exchange: &str) -> Result<Vec<u8>, String> {
  let name = encode_name_wire(exchange).map_err(err_str)?;
  let mut out = Vec::with_capacity(2 + name.len());
  out.extend_from_slice(&pref.to_be_bytes());
  out.extend_from_slice(&name);
  Ok(out)
}

async fn onboard_tenant_and_domain<
  B: KvStore + Clone + CdcSource + 'static,
  O: ObjStore + Clone,
>(
  kv: &B,
  obj: &O,
  mail_plane: &MailPlane<B, O>,
  spec: &SubmitChildSpec,
) -> Result<(TenantId, u64), String> {
  let now_ms = now_epoch_ms();
  let tenant_plane = TenantPlane::new(kv.clone()).map_err(err_str)?;
  let _ = tenant_plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(err_str)?;

  let root_base = mail_plane
    .cname_base_by_name(TenantId::ROOT, &spec.root_base)
    .await
    .map_err(err_str)?
    .ok_or_else(|| format!("missing seeded root mail base `{}`", spec.root_base))?;
  if !root_base.ns_verified {
    return Err(String::from("seeded root mail base is not verified"));
  }

  mail_plane
    .report_host_ip(
      TenantId::ROOT,
      &HostIpRecord {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: String::from("mx1"),
        role_mask: 1,
        ipv4_raw: HostIpRecord::encode_ipv4_li(&[[127, 0, 0, 1]]),
        v6_prefix: None,
        v6_ptr_delegated: false,
        weight: 100,
        warmup_started_ms: None,
        reported_ms: now_ms,
      },
    )
    .await
    .map_err(err_str)?;

  let dns_plane = DnsPlane::new(kv.clone()).map_err(err_str)?;
  let _base_zone = dns_plane
    .create_zone(TenantId::ROOT, &spec.root_base, false, now_ms)
    .await
    .map_err(err_str)?;

  let tid = TenantId::ROOT;
  let caller = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).ok_or_else(|| String::from("zero principal id"))?,
    engine_id: EngineId::MAIL,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let _rule = tenant_plane
    .register_rule(&RuleArgs {
      caller: &caller,
      scope: EventScope::SelfOnly,
      engine_id: EngineId::MAIL,
      source_pattern: "sys/mail/*",
      target_fn_path: "/mail-alert",
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
      is_alert_rule: true,
    })
    .await
    .map_err(err_str)?;

  let pool = mail_plane
    .create_ip_pool(TenantId::ROOT, "ml10-pool", true, true, now_ms)
    .await
    .map_err(err_str)?;
  let (domain, _check) = mail_plane
    .create_domain_inherited(&[TenantId::ROOT], &spec.domain_name, pool.pool_id, now_ms)
    .await
    .map_err(err_str)?;
  let _dkim = mail_plane
    .dkim_rotate_immediate(tid, domain.domain_id, now_ms)
    .await
    .map_err(err_str)?;
  let _acct = mail_plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: domain.domain_id,
      local_part: &spec.local_part,
      password: spec.password.as_bytes(),
      principal_id: Some(1),
      storage_quota_byte: 1024 * 1024,
      now_ms,
    })
    .await
    .map_err(err_str)?;

  let zone = dns_plane
    .create_zone(tid, &spec.domain_name, false, now_ms)
    .await
    .map_err(err_str)?;
  let slug = cname_slug(domain.domain_id);
  let base_norm = spec.root_base.trim().trim_end_matches('.');
  let dom_norm = &domain.domain_norm;

  let records: Vec<(String, u16, Vec<u8>)> = vec![
    (
      format!("_anydb-verify.{dom_norm}"),
      16,
      txt_rdata_wire(&format!("anydb-v1={}", encode_pg_hex(&domain.verify_token)))?,
    ),
    (
      format!("s1._domainkey.{dom_norm}"),
      5,
      encode_name_wire(&format!("s1.{slug}.dkim.{base_norm}")).map_err(err_str)?,
    ),
    (
      format!("b.{dom_norm}"),
      5,
      encode_name_wire(&format!("{slug}.rp.{base_norm}")).map_err(err_str)?,
    ),
    (
      format!("_spf.{dom_norm}"),
      16,
      txt_rdata_wire(&format!("v=spf1 include:_spf.{base_norm} -all"))?,
    ),
    (
      format!("_dmarc.{dom_norm}"),
      16,
      txt_rdata_wire("v=DMARC1; p=none")?,
    ),
    (
      dom_norm.clone(),
      15,
      build_mx_rdata(10, &format!("mx.{base_norm}"))?,
    ),
  ];
  for (owner, rtype, rdata_wire) in &records {
    let _rec = dns_plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: owner,
        rtype: *rtype,
        ttl: 300,
        rdata_wire,
        now_ms,
      })
      .await
      .map_err(err_str)?;
  }
  let _ = obj;
  Ok((tid, domain.domain_id))
}

async fn run_outbound_dispatch<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  mail_plane: Rc<MailPlane<B, O>>,
  tid: TenantId,
  spec: SubmitChildSpec,
  hostname: String,
  stop: Shutdown,
) -> Result<(), String> {
  let ca_path =
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../cli/tests/data/tls_ca_cert.pem");
  let roots = load_pem_root_store(&ca_path).map_err(err_str)?;
  let client_cfg = client_config_builder()
    .map_err(err_str)?
    .with_root_certificates(roots)
    .with_no_client_auth();
  let dns_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), spec.dns_port);
  let sink_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), spec.sink_port);
  let picker = MailSourcePicker::new(Rc::clone(&mail_plane));
  let outbound = SubmitOutbound {
    plane: Rc::clone(&mail_plane),
    picker,
    fallback_host: hostname,
  };
  let smtp_client = SmtpClient::new(
    current_net_core(),
    SmtpClientCfg::new(dns_addr),
    outbound,
    SharedCfg::new(client_cfg),
  );
  let rcpts = vec![spec.sink_rcpt.clone()];

  while !stop.hit() {
    let outbox_li = mail_plane.list_outbox(tid).await.map_err(err_str)?;
    if let Some(entry) = outbox_li.into_iter().find(|r| r.state == OUTBOX_PENDING) {
      let raw_eml = mail_plane
        .read_outbox_raw(tid, entry.outbox_id)
        .await
        .map_err(err_str)?;
      let outcomes = smtp_client
        .send_direct(
          DirectTarget::new(sink_addr, "sink.ml10.test"),
          &entry.envelope_from,
          &spec.domain_name,
          &rcpts,
          &raw_eml,
        )
        .await
        .map_err(err_str)?;
      if outcomes.is_empty() {
        return Err(String::from("smtp_client produced no delivery outcome"));
      }
      return Ok(());
    }
    sleep(Duration::from_millis(80)).await;
  }
  Ok(())
}

fn run_submit_child(raw: &str) -> Result<(), String> {
  let spec = SubmitChildSpec::parse(raw)?;
  let preloaded = PreloadedServices::load(&spec.conf_dir, false, true).map_err(err_str)?;
  let mail_cfg = preloaded
    .mail
    .ok_or_else(|| String::from("submit child requires mail.nt"))?;
  let keyring = preloaded
    .dkim_keyring
    .ok_or_else(|| String::from("submit child requires dkim.nt"))?;
  let cfg = spec.daemon_cfg();
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(err_str)?;

  thread::Builder::new()
    .name(String::from("ml10_submit_child"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      Runtime::new()
        .map_err(err_str)?
        .block_on(cold_pin(|| async move {
          let stop = Shutdown::new();
          arm_shutdown(&stop).map_err(err_str)?;
          let (obj_opt, obj_handles) = cold_pin(|| boot_node_obj(&cfg, roles, 0, &stop))
            .await
            .map_err(err_str)?;
          let obj =
            obj_opt.ok_or_else(|| String::from("submit child needs remote obj connection"))?;
          let (kv_opt, kv_handles) = cold_pin(|| {
            boot_node_kv_with_mesh(
              &cfg,
              roles,
              NodeKvBootOpts {
                node_id: spec.node_id,
                core_idx: 0,
                obj: Some(obj.clone()),
                mesh: None,
              },
              &stop,
            )
          })
          .await
          .map_err(err_str)?;
          let kv = kv_opt.ok_or_else(|| String::from("submit child needs remote kv connection"))?;

          let mail_plane = Rc::new(
            MailPlane::new(kv.clone(), obj.clone())
              .map_err(err_str)?
              .with_dkim_keyring(keyring.clone()),
          );
          let (tid, domain_id) = onboard_tenant_and_domain(&kv, &obj, &mail_plane, &spec).await?;

          let listen_addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), spec.submit_port);
          let smtp_handle = spawn_mail_listener_for_role(
            kv,
            obj,
            &stop,
            MailPortOpt {
              mail_cfg: &mail_cfg,
              addr: listen_addr,
              role: ServerRole::Submit587,
              gate: None,
              dkim_keyring: &keyring,
            },
          )
          .map_err(err_str)?;

          let dispatch_stop = stop.clone();
          let dispatch_spec = spec.clone();
          let dispatch_host = mail_cfg.hostname.clone();
          let dispatch_handle = spawn_local(run_outbound_dispatch(
            Rc::clone(&mail_plane),
            tid,
            dispatch_spec,
            dispatch_host,
            dispatch_stop,
          ));

          fs::write(&spec.ready_file, format!("{}|{domain_id}", tid.get())).map_err(err_str)?;
          stop.wait().await;
          let dispatch_res = dispatch_handle.await.map_err(err_str)?;
          dispatch_res?;
          smtp_handle.await.map_err(err_str)?.map_err(err_str)?;
          for handle in obj_handles.into_iter().chain(kv_handles) {
            let _ = handle.await;
          }
          Ok(())
        }))
    })
    .map_err(err_str)?
    .join()
    .map_err(|_| String::from("ml10 submit child thread panicked"))?
}

/// Child entry point for the ephemeral `Submit587` gateway process.
#[test]
fn ml10_submit_gateway_child() {
  match env::var(SUBMIT_CHILD_ENV) {
    Ok(raw) => {
      assert!(
        !raw.trim().is_empty(),
        "{} must carry a non-empty submit child spec",
        SUBMIT_CHILD_ENV
      );
      run_submit_child(&raw).unwrap_or_else(|err| panic!("submit child failed: {err}"));
    }
    Err(err) => {
      assert_eq!(
        err,
        VarError::NotPresent,
        "{} must be unset or valid UTF-8",
        SUBMIT_CHILD_ENV
      );
    }
  }
}
