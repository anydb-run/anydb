//! Zero-storage dynamic record provider backed by live `rel` mail host and DKIM tables.

use core::{future::Future, iter};

use anydb_dns_core::{
  SynthRecord, parse_cname_slug, synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, RelCatalog, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, Datum, DecodedRow, RowCodec, RowScratch, TenantId};
use anydb_store::KvRelEngine;
use mail_auth_core::{DkimKeyring, dkim_aad, open_dkim_secret, rsa_pq_from_bytes};
use v6pool::Prefix64;

use crate::error::{Error, Result};

const DKIM_ACTIVE: u8 = 2;
const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
const SCAN_BATCH_SIZE: usize = 256;

/// Result of one authoritative dynamic synthesis probe for `(owner_norm, qtype_u16)`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SynthOutcome {
  /// Wire records matching the requested `qtype_u16` (or all records for `ANY = 255`).
  pub records: Vec<SynthRecord>,
  /// Whether this owner has dynamic records for another RR type (`NoData` vs `NxDomain`).
  pub has_other_types: bool,
}

/// Dynamic synthesis hook for one authoritative lookup miss.
pub trait DynamicZoneSpi {
  /// Returns synthesized wire records matching `owner_norm` and whether other RR types exist.
  fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> impl Future<Output = SynthOutcome>;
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
  ) -> SynthOutcome {
    SynthOutcome::default()
  }
}

#[derive(Debug, Clone, Copy)]
struct HostIpCols {
  host_id: ColId,
  host_name: ColId,
  ipv4_raw: ColId,
  v6_prefix: ColId,
}

#[derive(Debug, Clone, Copy)]
struct DomainCols {
  domain_norm: ColId,
}

#[derive(Debug, Clone, Copy)]
struct DkimKeyCols {
  slot: ColId,
  generation: ColId,
  state: ColId,
  enc_key_ver: ColId,
  enc_secret: ColId,
}

/// Cached `ColId` slots resolved at startup from `RelCatalog::static_schema`.
#[derive(Debug, Clone, Copy)]
pub struct MailDynamicCols {
  host_ip: HostIpCols,
  domain: DomainCols,
  dkim_key: DkimKeyCols,
}

fn find_col(schema: &'static TableSchema, name: &'static str) -> Result<ColId> {
  schema
    .col_li
    .iter()
    .find(|col| col.name == name)
    .map(|col| col.col_id)
    .ok_or(Error::Config(
      "missing expected mail column in static schema",
    ))
}

fn require_schema<C: RelCatalog>(
  catalog: &C,
  table_id: anydb_spi_type::TableId,
) -> Result<&'static TableSchema> {
  catalog
    .static_schema(table_id)
    .ok_or(Error::Config("missing mail static schema in RelCatalog"))
}

impl MailDynamicCols {
  /// Resolves mail host, domain, and DKIM column slots from `catalog` at startup.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let hip = require_schema(catalog, sys_table_id::MAIL_HOST_IP)?;
    let dom = require_schema(catalog, sys_table_id::MAIL_DOMAIN)?;
    let dkim = require_schema(catalog, sys_table_id::MAIL_DKIM_KEY)?;
    Ok(Self {
      host_ip: HostIpCols {
        host_id: find_col(hip, "host_id")?,
        host_name: find_col(hip, "host_name")?,
        ipv4_raw: find_col(hip, "ipv4_raw")?,
        v6_prefix: find_col(hip, "v6_prefix")?,
      },
      domain: DomainCols {
        domain_norm: find_col(dom, "domain_norm")?,
      },
      dkim_key: DkimKeyCols {
        slot: find_col(dkim, "slot")?,
        generation: find_col(dkim, "generation")?,
        state: find_col(dkim, "state")?,
        enc_key_ver: find_col(dkim, "enc_key_ver")?,
        enc_secret: find_col(dkim, "enc_secret")?,
      },
    })
  }
}

struct HostIpView {
  host_id: u64,
  host_name: String,
  ipv4_li: Vec<[u8; 4]>,
  v6_prefix: Option<[u8; 8]>,
}

struct DkimKeyView {
  slot: u8,
  generation: u32,
  state: u8,
  enc_key_ver: u8,
  enc_secret: Vec<u8>,
}

fn decode_row_ref<T>(
  scratch: &mut RowScratch,
  val: &[u8],
  f: impl FnOnce(&DecodedRow<'_>) -> Option<T>,
) -> Option<T> {
  let decoded = SpiRowCodec.decode_row(&[], val, &[], scratch).ok()?;
  f(&decoded)
}

fn get_u8(row: &DecodedRow<'_>, col: ColId) -> Option<u8> {
  match row.get(col) {
    Some(Datum::Uint1(v)) => Some(v),
    _ => None,
  }
}

fn get_u32(row: &DecodedRow<'_>, col: ColId) -> Option<u32> {
  match row.get(col) {
    Some(Datum::Uint4(v)) => Some(v),
    _ => None,
  }
}

fn get_u64(row: &DecodedRow<'_>, col: ColId) -> Option<u64> {
  match row.get(col) {
    Some(Datum::Uint8(v)) => Some(v),
    _ => None,
  }
}

fn get_str(row: &DecodedRow<'_>, col: ColId) -> Option<String> {
  match row.get(col) {
    Some(Datum::Text(v)) => Some(v.to_owned()),
    _ => None,
  }
}

fn get_bytes(row: &DecodedRow<'_>, col: ColId) -> Option<Vec<u8>> {
  match row.get(col) {
    Some(Datum::Bytea(v)) => Some(v.to_vec()),
    _ => None,
  }
}

fn get_opt_bytes(row: &DecodedRow<'_>, col: ColId) -> Option<Option<Vec<u8>>> {
  match row.get(col) {
    Some(Datum::Null) | None => Some(None),
    Some(Datum::Bytea(v)) => Some(Some(v.to_vec())),
    _ => None,
  }
}

fn dkim_key_handle(domain_id: u64, slot: u8) -> Handle {
  let mut buf = Vec::with_capacity(9);
  buf.extend_from_slice(&ordkey::encode_u64_arr(domain_id));
  buf.extend_from_slice(&ordkey::encode_u8_arr(slot));
  Handle::new(buf)
}

/// Dynamic provider reading live mail host IP, domain, and DKIM tables via generic `RelTxn`.
pub struct MailDynamic<S: KvStore + Clone> {
  rel: KvRelEngine<S>,
  cols: MailDynamicCols,
  root_base: String,
  dkim_keyring: DkimKeyring,
}

impl<S: KvStore + Clone> MailDynamic<S> {
  /// Creates one dynamic provider bound to `rel` and caches mail schema slots at startup.
  pub fn new(rel: KvRelEngine<S>, root_base: impl Into<String>) -> Result<Self> {
    let cols = MailDynamicCols::from_catalog(&rel)?;
    Ok(Self {
      rel,
      cols,
      root_base: root_base.into(),
      dkim_keyring: DkimKeyring::new(),
    })
  }

  /// Attaches an external versioned DKIM master keyring for dynamic TXT synthesis.
  #[must_use]
  pub fn with_dkim_keyring(mut self, keyring: DkimKeyring) -> Self {
    self.dkim_keyring = keyring;
    self
  }

  async fn host_ip_li(&self) -> Vec<HostIpView> {
    let Ok(txn) = self
      .rel
      .begin(
        TenantId::ROOT,
        anydb_spi_type::DatabaseId::new(1),
        anydb_spi_type::SchemaId::new(1),
        sys_table_id::MAIL_HOST_IP,
      )
      .await
    else {
      return Vec::new();
    };
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    {
      let Ok(mut scan) = txn
        .scan(
          sys_table_id::MAIL_HOST_IP,
          &RowRange::all_in_shard(shard, usize::MAX),
        )
        .await
      else {
        let _ = txn.rollback().await;
        return Vec::new();
      };
      loop {
        let Ok(cnt) = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await else {
          break;
        };
        if cnt == 0 {
          break;
        }
        for raw in batch.iter() {
          if let Some(host) = decode_row_ref(&mut scratch, raw.val, |row| {
            let ipv4_raw = get_bytes(row, self.cols.host_ip.ipv4_raw)?;
            let ipv4_li = ipv4_raw.as_chunks::<4>().0.to_vec();
            let v6_prefix = match get_opt_bytes(row, self.cols.host_ip.v6_prefix)? {
              Some(bytes) => Some(bytes.as_slice().try_into().ok()?),
              None => None,
            };
            Some(HostIpView {
              host_id: get_u64(row, self.cols.host_ip.host_id)?,
              host_name: get_str(row, self.cols.host_ip.host_name)?,
              ipv4_li,
              v6_prefix,
            })
          }) {
            out.push(host);
          }
        }
      }
    }
    let _ = txn.rollback().await;
    out.sort_by_key(|host| host.host_id);
    out
  }

  async fn synth_spf_for(&self, owner_norm: &str, qtype_u16: u16) -> SynthOutcome {
    let Some(rest) = owner_norm.strip_prefix("_spf") else {
      return SynthOutcome::default();
    };
    let base = if let Some(stripped) = rest.strip_prefix('.') {
      stripped.to_owned()
    } else {
      let Some((index, base)) = rest.split_once('.') else {
        return SynthOutcome::default();
      };
      if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return SynthOutcome::default();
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
      return SynthOutcome::default();
    }
    let Ok(spf) = synth_spf(&base, &ipv4_li, &prefix_li) else {
      return SynthOutcome::default();
    };
    let mut out = SynthOutcome::default();
    for record in iter::once(spf.top).chain(spf.split_li) {
      if record.owner_norm == owner_norm {
        if qtype_u16 == 255 || qtype_u16 == record.rtype {
          out.records.push(record);
        } else {
          out.has_other_types = true;
        }
      }
    }
    out
  }

  async fn synth_mx_for(&self, owner_norm: &str, qtype_u16: u16) -> SynthOutcome {
    let Some(base) = owner_norm.strip_prefix("mx.") else {
      return SynthOutcome::default();
    };
    if qtype_u16 != 15 && qtype_u16 != 255 {
      let exists = synth_mx(base, &[(10, format!("mail.{base}"))])
        .is_ok_and(|li| li.iter().any(|record| record.owner_norm == owner_norm));
      return SynthOutcome {
        records: Vec::new(),
        has_other_types: exists,
      };
    }
    let host_li = self.host_ip_li().await;
    let exchange = host_li.first().map_or_else(
      || format!("mail.{base}"),
      |host| format!("{}.{base}", host.host_name),
    );
    let records = synth_mx(base, &[(10, exchange)])
      .unwrap_or_default()
      .into_iter()
      .filter(|record| record.owner_norm == owner_norm)
      .collect();
    SynthOutcome {
      records,
      has_other_types: false,
    }
  }

  async fn synth_dkim_for(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> SynthOutcome {
    let label_li: Vec<&str> = owner_norm.split('.').collect();
    if label_li.len() < 4 {
      return SynthOutcome::default();
    }
    let slot = match label_li[0] {
      "s1" => 1_u8,
      "s2" => 2_u8,
      _ => return SynthOutcome::default(),
    };
    if label_li.get(2) != Some(&"dkim") {
      return SynthOutcome::default();
    }
    let slug = label_li[1];
    let Some(domain_id) = parse_cname_slug(slug) else {
      return SynthOutcome::default();
    };
    let base = label_li[3..].join(".");

    let Ok(txn) = self
      .rel
      .begin(
        tenant_id,
        anydb_spi_type::DatabaseId::new(1),
        anydb_spi_type::SchemaId::new(1),
        sys_table_id::MAIL_DOMAIN,
      )
      .await
    else {
      return SynthOutcome::default();
    };
    let shard = ShardKey::from_u64(tenant_id.get());
    let domain_handle = Handle::from_i64(domain_id as i64);
    let proj_dom = [self.cols.domain.domain_norm];
    let Ok(Some(dom_buf)) = txn
      .get(sys_table_id::MAIL_DOMAIN, &shard, &domain_handle, &proj_dom)
      .await
    else {
      let _ = txn.rollback().await;
      return SynthOutcome::default();
    };
    let mut scratch = RowScratch::new();
    let Some(domain_norm) = decode_row_ref(&mut scratch, dom_buf.val(), |row| {
      get_str(row, self.cols.domain.domain_norm)
    }) else {
      let _ = txn.rollback().await;
      return SynthOutcome::default();
    };
    if domain_norm != base {
      let _ = txn.rollback().await;
      return SynthOutcome::default();
    }

    let proj_dkim = [
      self.cols.dkim_key.slot,
      self.cols.dkim_key.generation,
      self.cols.dkim_key.state,
      self.cols.dkim_key.enc_key_ver,
      self.cols.dkim_key.enc_secret,
    ];
    let slot_index = slot - 1;
    let key_handle = dkim_key_handle(domain_id, slot_index);
    let dkim_buf = match txn
      .get(sys_table_id::MAIL_DKIM_KEY, &shard, &key_handle, &proj_dkim)
      .await
    {
      Ok(Some(buf)) => buf,
      Ok(None) | Err(_) => {
        let _ = txn.rollback().await;
        return SynthOutcome::default();
      }
    };
    let _ = txn.rollback().await;

    let Some(record) = decode_row_ref(&mut scratch, dkim_buf.val(), |row| {
      Some(DkimKeyView {
        slot: get_u8(row, self.cols.dkim_key.slot)?,
        generation: get_u32(row, self.cols.dkim_key.generation)?,
        state: get_u8(row, self.cols.dkim_key.state)?,
        enc_key_ver: get_u8(row, self.cols.dkim_key.enc_key_ver)?,
        enc_secret: get_bytes(row, self.cols.dkim_key.enc_secret)?,
      })
    }) else {
      return SynthOutcome::default();
    };
    if record.state != DKIM_ACTIVE || record.slot != slot_index {
      return SynthOutcome::default();
    }
    let enc_key_ver = u32::from(record.enc_key_ver);
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      record.slot,
      u64::from(record.generation),
      enc_key_ver,
    );
    let Ok(secret) = open_dkim_secret(&self.dkim_keyring, enc_key_ver, &aad, &record.enc_secret)
    else {
      return SynthOutcome::default();
    };
    let Ok(pq) = <[u8; RSA_PQ_SECRET_LEN]>::try_from(secret.as_slice()) else {
      return SynthOutcome::default();
    };
    let Ok(key) = rsa_pq_from_bytes(&pq) else {
      return SynthOutcome::default();
    };
    let Ok(der) = key.public_key_der() else {
      return SynthOutcome::default();
    };
    let Some(txt) = synth_dkim_txt(&domain_norm, slug, slot, &der)
      .ok()
      .filter(|record| record.owner_norm == owner_norm)
    else {
      return SynthOutcome::default();
    };
    if qtype_u16 == 16 || qtype_u16 == 255 {
      SynthOutcome {
        records: vec![txt],
        has_other_types: false,
      }
    } else {
      SynthOutcome {
        records: Vec::new(),
        has_other_types: true,
      }
    }
  }

  async fn synth_fcrdns_for(&self, owner_norm: &str, qtype_u16: u16) -> SynthOutcome {
    if let Some(addr) = v6pool::decode_ip6_arpa(owner_norm) {
      let host_li = self.host_ip_li().await;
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
          if qtype_u16 == 12 || qtype_u16 == 255 {
            return SynthOutcome {
              records: vec![synth.ptr],
              has_other_types: false,
            };
          }
          return SynthOutcome {
            records: Vec::new(),
            has_other_types: true,
          };
        }
      }
      return SynthOutcome::default();
    }
    if let Some((host_label, iid)) = v6pool::decode_fcrdns(owner_norm, &self.root_base) {
      let host_li = self.host_ip_li().await;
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
          if qtype_u16 == 28 || qtype_u16 == 255 {
            return SynthOutcome {
              records: vec![synth.aaaa],
              has_other_types: false,
            };
          }
          return SynthOutcome {
            records: Vec::new(),
            has_other_types: true,
          };
        }
      }
    }
    SynthOutcome::default()
  }
}

impl<S: KvStore + Clone> DynamicZoneSpi for MailDynamic<S> {
  async fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> SynthOutcome {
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
