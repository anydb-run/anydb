//! Zero-storage dynamic record provider backed by live mail host and DKIM snapshots.

use core::{future::Future, iter};

use anydb_dns_core::{SynthRecord, synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf};
use anydb_mail_core::{DKIM_ACTIVE, HostIpRecord, MailPlane};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysRowCursor, SysScanReq, SysTableSpi, sys_table_id};
use v6pool::Prefix64;

/// Dynamic synthesis hook for one authoritative lookup miss.
pub trait DynamicZoneSpi {
  /// Returns synthesized wire records matching `owner_norm`.
  fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> impl Future<Output = Vec<SynthRecord>>;
}

/// Empty dynamic provider used by explicit-only tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoDynamic;

impl DynamicZoneSpi for NoDynamic {
  async fn synthesize(
    &self,
    _tenant_id: TenantId,
    _owner_norm: &str,
    _qtype_u16: u16,
  ) -> Vec<SynthRecord> {
    Vec::new()
  }
}

/// Dynamic provider reading live host IP rows, DKIM keys and `/64` leases.
pub struct MailDynamic<S: anydb_spi_kv::KvStore + Clone, O: ObjStore> {
  plane: MailPlane<S, O>,
  root_base: String,
}

impl<S: anydb_spi_kv::KvStore + Clone, O: ObjStore> MailDynamic<S, O> {
  /// Creates one dynamic provider bound to a mail control plane.
  pub fn new(plane: MailPlane<S, O>, root_base: impl Into<String>) -> Self {
    Self {
      plane,
      root_base: root_base.into(),
    }
  }

  async fn host_ip_li(&self) -> Vec<HostIpRecord> {
    let mut cursor = match self
      .plane
      .scan_stream(SysScanReq::new(sys_table_id::MAIL_HOST_IP, TenantId::ROOT))
      .await
    {
      Ok(cursor) => cursor,
      Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    while let Ok(Some(row)) = cursor.next().await {
      if let Ok(host) = icode::decode::<HostIpRecord>(&row.value) {
        out.push(host);
      }
    }
    out.sort_by_key(|host| host.host_id);
    out
  }

  async fn synth_spf_for(&self, owner_norm: &str, qtype_u16: u16) -> Vec<SynthRecord> {
    let Some(rest) = owner_norm.strip_prefix("_spf") else {
      return Vec::new();
    };
    let base = if let Some(stripped) = rest.strip_prefix('.') {
      stripped.to_owned()
    } else {
      let Some((index, base)) = rest.split_once('.') else {
        return Vec::new();
      };
      if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return Vec::new();
      }
      base.to_owned()
    };
    let mut ipv4_li = Vec::new();
    let mut prefix_li = Vec::new();
    for host in self.host_ip_li().await {
      ipv4_li.extend(host.ipv4_li);
      if let Some(prefix) = host.v6_prefix {
        prefix_li.push(prefix);
      }
    }
    if ipv4_li.is_empty() && prefix_li.is_empty() {
      return Vec::new();
    }
    let Ok(spf) = synth_spf(&base, &ipv4_li, &prefix_li) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for record in iter::once(spf.top).chain(spf.split_li) {
      if record.owner_norm == owner_norm && (qtype_u16 == 255 || qtype_u16 == record.rtype) {
        out.push(record);
      }
    }
    out
  }

  async fn synth_mx_for(&self, owner_norm: &str, qtype_u16: u16) -> Vec<SynthRecord> {
    let Some(base) = owner_norm.strip_prefix("mx.") else {
      return Vec::new();
    };
    if qtype_u16 != 15 && qtype_u16 != 255 {
      return Vec::new();
    }
    let host_li = self.host_ip_li().await;
    let exchange = host_li.first().map_or_else(
      || format!("mail.{base}"),
      |host| format!("{}.{base}", host.host_name),
    );
    synth_mx(base, &[(10, exchange)])
      .unwrap_or_default()
      .into_iter()
      .filter(|record| record.owner_norm == owner_norm)
      .collect()
  }

  async fn synth_dkim_for(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> Vec<SynthRecord> {
    if qtype_u16 != 16 && qtype_u16 != 255 {
      return Vec::new();
    }
    let label_li: Vec<&str> = owner_norm.split('.').collect();
    if label_li.len() < 4 {
      return Vec::new();
    }
    let slot = match label_li[0] {
      "s1" => 1_u8,
      "s2" => 2_u8,
      _ => return Vec::new(),
    };
    if label_li.get(2) != Some(&"dkim") {
      return Vec::new();
    }
    let slug = label_li[1];
    let Some(hex) = slug.strip_prefix('c') else {
      return Vec::new();
    };
    let Ok(domain_id) = u64::from_str_radix(hex, 16) else {
      return Vec::new();
    };
    let base = label_li[3..].join(".");
    let Some(domain) = self
      .plane
      .get_domain(tenant_id, domain_id)
      .await
      .ok()
      .flatten()
    else {
      return Vec::new();
    };
    if domain.domain_norm != base {
      return Vec::new();
    }
    let mut active = None;
    for slot_index in 0_u8..2 {
      if let Ok(Some(record)) = self
        .plane
        .get_dkim_key(tenant_id, domain_id, slot_index)
        .await
        && record.state == DKIM_ACTIVE
      {
        active = Some(record);
        break;
      }
    }
    let Some(record) = active else {
      return Vec::new();
    };
    if record.slot + 1 != slot {
      return Vec::new();
    }
    let Ok(secret) = self
      .plane
      .dkim_export_rsa_secret(tenant_id, domain_id, record.slot)
      .await
    else {
      return Vec::new();
    };
    let Ok(pq) = <[u8; anydb_mail_core::RSA_PQ_SECRET_LEN]>::try_from(secret.as_slice()) else {
      return Vec::new();
    };
    let Ok(key) = mail_auth_core::rsa_pq_from_bytes(&pq) else {
      return Vec::new();
    };
    let Ok(der) = key.public_key_der() else {
      return Vec::new();
    };
    synth_dkim_txt(&domain.domain_norm, slug, slot, &der)
      .ok()
      .filter(|record| record.owner_norm == owner_norm)
      .into_iter()
      .collect()
  }

  async fn synth_fcrdns_for(&self, owner_norm: &str, qtype_u16: u16) -> Vec<SynthRecord> {
    let host_li = self.host_ip_li().await;
    if (qtype_u16 == 12 || qtype_u16 == 255)
      && let Some(addr) = v6pool::decode_ip6_arpa(owner_norm)
    {
      {
        let octets = addr.octets();
        let upper: [u8; 8] = octets[..8].try_into().unwrap_or([0u8; 8]);
        let iid = u64::from_be_bytes(octets[8..].try_into().unwrap_or([0u8; 8]));
        for host in &host_li {
          if host.v6_prefix == Some(upper)
            && let Ok(synth) = synth_fcrdns(
              Prefix64::from_octets(upper),
              iid,
              &host.host_name,
              &self.root_base,
            )
            && synth.ptr.owner_norm == owner_norm
          {
            return vec![synth.ptr];
          }
        }
      }
    }
    if (qtype_u16 == 28 || qtype_u16 == 255)
      && let Some((host_label, iid)) = v6pool::decode_fcrdns(owner_norm, &self.root_base)
    {
      {
        for host in &host_li {
          if host.host_name.eq_ignore_ascii_case(&host_label)
            && let Some(prefix) = host.v6_prefix
            && let Ok(synth) = synth_fcrdns(
              Prefix64::from_octets(prefix),
              iid,
              &host.host_name,
              &self.root_base,
            )
            && synth.aaaa.owner_norm == owner_norm
          {
            return vec![synth.aaaa];
          }
        }
      }
    }
    Vec::new()
  }
}

impl<S: anydb_spi_kv::KvStore + Clone, O: ObjStore> DynamicZoneSpi for MailDynamic<S, O> {
  async fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> Vec<SynthRecord> {
    if owner_norm.starts_with("_spf") {
      return self.synth_spf_for(owner_norm, qtype_u16).await;
    }
    if owner_norm.starts_with("mx.") {
      return self.synth_mx_for(owner_norm, qtype_u16).await;
    }
    if owner_norm.starts_with("s1.") || owner_norm.starts_with("s2.") {
      return self.synth_dkim_for(tenant_id, owner_norm, qtype_u16).await;
    }
    self.synth_fcrdns_for(owner_norm, qtype_u16).await
  }
}
