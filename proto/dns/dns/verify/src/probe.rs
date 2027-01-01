//! DNS record probe helpers (SPF, DKIM, and node IPv6 FCrDNS PTR patrol).

use std::net::Ipv6Addr;

use anydb_spi_kv::KvStore;
use anydb_spi_rel::RelTxn;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;
use hio_dns::dns_wire::normalize_name;
use hio_exec::join;
use mail_auth_core::{
  DkimKeyring, DmarcPolicy, SPF_MAX_DNS_LOOKUP, dkim_aad, open_dkim_secret, select_dmarc_txt,
};
use v6pool::Prefix64;

use crate::{
  config::VerifyConfig,
  error::{Error, Result},
  lookup::LookupSpi,
  mail_rel::{
    DKIM_ACTIVE, MailVerifyCols, RSA_PQ_SECRET_LEN, read_dkim_key, scan_host_ips,
    update_host_ptr_ready,
  },
  verify::VerifyReq,
};

/// Derives the `v=DKIM1; ...` TXT value from a raw RSA-2048 `(p, q)` secret.
pub fn dkim_public_txt_from_secret(secret: &[u8]) -> Result<String> {
  let pq: [u8; RSA_PQ_SECRET_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
  let key = mail_auth_core::rsa_pq_from_bytes(&pq).map_err(|_| Error::Crypto)?;
  key.dkim_txt_value().map_err(|_| Error::Crypto)
}

/// Formats an IPv6 address into its dotted `ip6.arpa` reverse DNS name.
pub fn reverse_name(addr: Ipv6Addr) -> String {
  let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
  v6pool::encode_ip6_arpa(addr, &mut buf).to_owned()
}

/// Normalizes one host name, returning `None` for empty or malformed names.
pub(crate) fn norm_host(raw: &str) -> Option<String> {
  normalize_name(raw).ok().filter(|norm| !norm.is_empty())
}

fn count_spf_record_lookups(
  record: &str,
  include_li: &mut Vec<String>,
  redirect: &mut Option<String>,
) -> u8 {
  let mut lookups = 0u8;
  for token in record.split_ascii_whitespace().skip(1) {
    let mech = token
      .trim_start_matches('+')
      .trim_start_matches('-')
      .trim_start_matches('~')
      .trim_start_matches('?');
    let lower = mech.to_ascii_lowercase();
    if let Some(target) = lower.strip_prefix("include:") {
      lookups = lookups.saturating_add(1);
      if !target.is_empty() {
        include_li.push(target.to_owned());
      }
    } else if let Some(target) = lower.strip_prefix("redirect=") {
      lookups = lookups.saturating_add(1);
      if !target.is_empty() {
        *redirect = Some(target.to_owned());
      }
    } else if lower == "a"
      || lower.starts_with("a:")
      || lower.starts_with("a/")
      || lower == "mx"
      || lower.starts_with("mx:")
      || lower.starts_with("mx/")
      || lower == "ptr"
      || lower.starts_with("ptr:")
      || lower.starts_with("exists:")
    {
      lookups = lookups.saturating_add(1);
    }
  }
  lookups
}

pub(crate) async fn check_spf<L: LookupSpi>(
  lookup: &L,
  domain_norm: &str,
  cname_base_norm: Option<&str>,
) -> (bool, u8) {
  let spf_host = format!("_spf.{domain_norm}");
  let mut txt_li = lookup.txt(&spf_host).await;
  if !txt_li.iter().any(|txt| {
    let lower = txt.trim_start().to_ascii_lowercase();
    lower == "v=spf1" || lower.starts_with("v=spf1 ")
  }) {
    txt_li = lookup.txt(domain_norm).await;
  }
  let root_li: Vec<String> = txt_li
    .into_iter()
    .filter(|txt| {
      let lower = txt.trim_start().to_ascii_lowercase();
      lower == "v=spf1" || lower.starts_with("v=spf1 ")
    })
    .collect();
  if root_li.len() != 1 {
    return (false, 0);
  }

  let required_include = match cname_base_norm {
    Some(base) => {
      let Some(norm) = norm_host(base) else {
        return (false, 0);
      };
      Some(format!("_spf.{norm}"))
    }
    None => None,
  };
  let mut base_ref = required_include.is_none();
  let mut total_lookups = 0u8;
  let mut queue = vec![root_li[0].clone()];
  while let Some(record) = queue.pop() {
    let mut include_li = Vec::new();
    let mut redirect = None;
    let delta = count_spf_record_lookups(&record, &mut include_li, &mut redirect);
    total_lookups = total_lookups.saturating_add(delta);
    if total_lookups > SPF_MAX_DNS_LOOKUP {
      return (false, total_lookups);
    }
    for inc in include_li {
      let Some(norm_inc) = norm_host(&inc) else {
        return (false, total_lookups);
      };
      if let Some(required) = required_include.as_deref()
        && norm_inc == required
      {
        base_ref = true;
      }
      let sub_li = lookup.txt(&norm_inc).await;
      if let Some(sub) = sub_li.into_iter().find(|txt| {
        let lower = txt.trim_start().to_ascii_lowercase();
        lower == "v=spf1" || lower.starts_with("v=spf1 ")
      }) {
        queue.push(sub);
      }
    }
    if let Some(red) = redirect {
      let Some(norm_red) = norm_host(&red) else {
        return (false, total_lookups);
      };
      let sub_li = lookup.txt(&norm_red).await;
      if let Some(sub) = sub_li.into_iter().find(|txt| {
        let lower = txt.trim_start().to_ascii_lowercase();
        lower == "v=spf1" || lower.starts_with("v=spf1 ")
      }) {
        queue.push(sub);
      }
    }
  }
  (base_ref, total_lookups)
}

pub(crate) struct PreparedDkimTarget {
  qname: String,
  required_cname: Option<String>,
  expected_txt: String,
}

pub(crate) struct DkimTargetReq<'a> {
  pub(crate) req: VerifyReq,
  pub(crate) domain_norm: &'a str,
  pub(crate) cname_base_norm: Option<&'a str>,
  pub(crate) slot: u8,
}

pub(crate) async fn prepare_dkim_target<T: RelTxn>(
  txn: &T,
  cols: &MailVerifyCols,
  keyring: &DkimKeyring,
  params: DkimTargetReq<'_>,
) -> Result<Option<PreparedDkimTarget>> {
  let Some(key) = read_dkim_key(
    txn,
    &cols.dkim_key,
    params.req.tenant_id,
    params.req.domain_id,
    params.slot,
  )
  .await?
  else {
    return Ok(None);
  };
  if key.state != DKIM_ACTIVE {
    return Ok(None);
  }
  let enc_key_ver = u32::from(key.enc_key_ver);
  let aad = dkim_aad(
    params.req.tenant_id.get(),
    params.req.domain_id,
    params.slot,
    u64::from(key.generation),
    enc_key_ver,
  );
  let plain =
    open_dkim_secret(keyring, enc_key_ver, &aad, &key.enc_secret).map_err(|_| Error::Crypto)?;
  let expected_txt = dkim_public_txt_from_secret(&plain)?;
  let slug = cname_slug(params.req.domain_id);
  let selector = format!("s{}", u16::from(params.slot) + 1);
  let domain_norm =
    norm_host(params.domain_norm).ok_or(Error::Config("invalid mail_domain domain_norm"))?;
  let qname = format!("{selector}._domainkey.{domain_norm}");
  let required_cname = params
    .cname_base_norm
    .map(|base| {
      norm_host(base)
        .map(|norm| format!("{selector}.{slug}.dkim.{norm}"))
        .ok_or(Error::Config("invalid mail_cname_base base_domain_norm"))
    })
    .transpose()?;
  Ok(Some(PreparedDkimTarget {
    qname,
    required_cname,
    expected_txt,
  }))
}

pub(crate) async fn verify_dkim_target<L: LookupSpi>(
  lookup: &L,
  target: Option<&PreparedDkimTarget>,
) -> (bool, bool) {
  let Some(target) = target else {
    return (false, false);
  };
  let resolved = lookup.cname(&target.qname).await;
  let txt_name = match &target.required_cname {
    Some(required) => {
      let Some(found) = resolved else {
        return (true, false);
      };
      let Some(norm) = norm_host(&found) else {
        return (true, false);
      };
      if norm != *required {
        return (true, false);
      }
      norm
    }
    None => match resolved {
      Some(found) => {
        let Some(norm) = norm_host(&found) else {
          return (true, false);
        };
        norm
      }
      None => target.qname.clone(),
    },
  };
  let txt_li = lookup.txt(&txt_name).await;
  let passed = txt_li.iter().any(|txt| txt.trim() == target.expected_txt);
  (true, passed)
}

#[derive(Default)]
pub(crate) struct SendDnsOutcome {
  pub(crate) dkim_s1_ok: bool,
  pub(crate) dkim_s2_ok: bool,
  pub(crate) dkim_ok: bool,
  pub(crate) rp_ok: bool,
  pub(crate) spf_ok: bool,
  pub(crate) spf_lookup_cnt: u8,
  pub(crate) dmarc_ok: bool,
  pub(crate) err_parts: Vec<String>,
}

pub(crate) async fn probe_send_dns<L: LookupSpi>(
  lookup: &L,
  domain_id: u64,
  domain_norm: &str,
  cname_base_norm: Option<&str>,
  s1_target: Option<&PreparedDkimTarget>,
  s2_target: Option<&PreparedDkimTarget>,
) -> SendDnsOutcome {
  let rp_host = format!("b.{domain_norm}");
  let dmarc_host = format!("_dmarc.{domain_norm}");
  let (
    ((s1_active, dkim_s1_ok), (s2_active, dkim_s2_ok)),
    (rp_found, ((spf_ok, spf_lookup_cnt), dmarc_txt_li)),
  ) = join(
    join(
      verify_dkim_target(lookup, s1_target),
      verify_dkim_target(lookup, s2_target),
    ),
    join(
      lookup.cname(&rp_host),
      join(
        check_spf(lookup, domain_norm, cname_base_norm),
        lookup.txt(&dmarc_host),
      ),
    ),
  )
  .await;

  let mut err_parts = Vec::new();
  let dkim_ok = (!s1_active || dkim_s1_ok) && (!s2_active || dkim_s2_ok);
  if !dkim_ok {
    err_parts.push(format!(
      "DKIM {domain_norm}: s1_ok={dkim_s1_ok} s2_ok={dkim_s2_ok}"
    ));
  }

  let slug = cname_slug(domain_id);
  // The customer publishes `b.<domain>` delegating to `<slug>.rp.<base>`.
  let rp_ok = match cname_base_norm {
    Some(base) => {
      let required = norm_host(base).map(|b| format!("{slug}.rp.{b}"));
      let ok = required
        .as_deref()
        .is_some_and(|req_rp| rp_found.as_deref().and_then(norm_host).as_deref() == Some(req_rp));
      if !ok {
        err_parts.push(format!(
          "CNAME {rp_host}: expected {}, got {}",
          required.as_deref().unwrap_or("<invalid>"),
          rp_found.as_deref().unwrap_or("missing")
        ));
      }
      ok
    }
    None => {
      let ok = rp_found.as_deref().and_then(norm_host).is_some();
      if !ok {
        err_parts.push(format!("CNAME {rp_host}: missing"));
      }
      ok
    }
  };

  if !spf_ok {
    err_parts.push(format!(
      "SPF {domain_norm}: invalid or lookups={spf_lookup_cnt}"
    ));
  }

  let dmarc_refs: Vec<&str> = dmarc_txt_li.iter().map(String::as_str).collect();
  let dmarc_ok = matches!(
    select_dmarc_txt(&dmarc_refs),
    Ok(Some(txt)) if DmarcPolicy::parse(txt).is_ok()
  );
  if !dmarc_ok {
    err_parts.push(format!("TXT {dmarc_host}: missing or invalid DMARC1"));
  }

  SendDnsOutcome {
    dkim_s1_ok,
    dkim_s2_ok,
    dkim_ok,
    rp_ok,
    spf_ok,
    spf_lookup_cnt,
    dmarc_ok,
    err_parts,
  }
}

/// Checks IPv6 FCrDNS PTR/AAAA consistency for configured mail egress hosts.
pub async fn patrol_nodes<S, L>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  lookup: &L,
  cfg: &VerifyConfig,
  now_ms: u64,
) -> Result<Vec<(u64, bool)>>
where
  S: KvStore + Clone,
  L: LookupSpi,
{
  let txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_HOST_IP,
    )
    .await?;
  let host_li = scan_host_ips(&txn, &cols.host_ip).await?;
  txn.rollback().await?;

  let sample_cnt = u64::from(cfg.node_sample_cnt.max(1));
  let mut out = Vec::new();
  for host in host_li {
    if !cfg.node_host_li.is_empty() && !cfg.node_host_li.contains(&host.host_id) {
      continue;
    }
    let mut ptr_ok = false;
    if let Some(prefix_octets) = host.v6_prefix {
      let prefix = Prefix64::from_octets(prefix_octets);
      ptr_ok = true;
      for sample in 0..sample_cnt {
        let iid = v6pool::derive_iid(host.host_id, sample + 1);
        let addr = prefix.compose(iid);
        let arpa = reverse_name(addr);
        let ptr_li = lookup.ptr(&arpa).await;
        if ptr_li.is_empty() {
          ptr_ok = false;
          break;
        }
        let mut forward_matched = false;
        for ptr_name in ptr_li {
          let Ok(ptr_norm) = normalize_name(&ptr_name) else {
            continue;
          };
          if ptr_norm.is_empty() {
            continue;
          }
          let aaaa_li = lookup.aaaa(&ptr_norm).await;
          if aaaa_li.contains(&addr) {
            forward_matched = true;
            break;
          }
        }
        if !forward_matched {
          ptr_ok = false;
          break;
        }
      }
    }
    out.push((host.host_id, ptr_ok));
  }

  let mut write_txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_HOST_HEALTH,
    )
    .await?;
  for &(host_id, ptr_ok) in &out {
    update_host_ptr_ready(&mut write_txn, &cols.host_health, host_id, ptr_ok, now_ms).await?;
  }
  write_txn.commit().await?;
  Ok(out)
}
