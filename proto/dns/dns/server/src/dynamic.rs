//! Zero-storage dynamic record provider backed by live `rel` mail host and DKIM tables.

use core::{cell::RefCell, future::Future, iter};

use anydb_dns_core::{SynthRecord, synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelCatalog, RelErr, RelResult, RelScan, RelTxn, RowBatch, RowRange, ShardKey, TableSchema,
  decode_row_ref_at, get_bytes, get_opt_bytes, get_str, get_u64,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, DatabaseId, RowScratch, SchemaId, TenantId, parse_cname_slug};
use anydb_store::KvRelEngine;
use mail_auth_core::{DkimKeyring, dkim_aad, open_dkim_secret, rsa_pq_from_bytes};
use s3fifo::S3Fifo;
use v6pool::Prefix64;

use crate::{
  error::{Error, Result},
  mail_scope::{
    DOMAIN_TENANT_CACHE_BYTE, DkimKeyQuery, NEG_DKIM_CACHE_BYTE, NegDkimKey, read_dkim_key,
  },
};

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
  /// Storage or row decoding failure that voided this probe.
  ///
  /// When set, `records` is empty and `has_other_types` is `false` because the backing
  /// rows could not be read, not because the owner has no dynamic record.
  pub err: Option<RelErr>,
}

impl SynthOutcome {
  /// Builds the outcome of a probe that failed to read its backing rows.
  fn failed(err: RelErr) -> Self {
    Self {
      err: Some(err),
      ..Self::default()
    }
  }
}

/// Dynamic synthesis hook for one authoritative lookup miss.
pub trait DynamicZoneSpi {
  /// Returns synthesized wire records matching `owner_norm` and whether other RR types exist.
  ///
  /// A probe that cannot read its backing rows reports that through [`SynthOutcome::err`]
  /// instead of pretending the owner has no record.
  fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> impl Future<Output = SynthOutcome>;

  /// Returns synthesized records plus every tenant whose rows supplied the answer.
  ///
  /// The default reports no extra dependencies, so cache invalidation only tracks the
  /// zone tenant. Cross-tenant providers return their resolved owner and base tenants.
  fn synthesize_with_deps(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> impl Future<Output = (SynthOutcome, Vec<TenantId>)> {
    async move {
      (
        self.synthesize(tenant_id, owner_norm, qtype_u16).await,
        Vec::new(),
      )
    }
  }

  /// Drops any internal lookup or negative caches held by the dynamic provider.
  fn invalidate_cache(&self) {}

  /// Drops internal cache entries derived from one mail domain identifier.
  fn invalidate_domain(&self, _domain_id: u64) {}

  /// Drops the cached `mail_host_ip` snapshot after a host row change.
  fn invalidate_host_ip(&self) {}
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
pub(crate) struct DomainCols {
  pub(crate) domain_norm: ColId,
  pub(crate) cname_base_id: Option<ColId>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CnameBaseCols {
  pub(crate) base_domain_norm: ColId,
  pub(crate) scope: Option<ColId>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct DkimKeyCols {
  pub(crate) slot: ColId,
  pub(crate) generation: ColId,
  pub(crate) state: ColId,
  pub(crate) enc_key_ver: ColId,
  pub(crate) enc_secret: ColId,
}

/// Cached `ColId` slots resolved at startup from `RelCatalog::static_schema`.
#[derive(Debug, Clone, Copy)]
pub struct MailDynamicCols {
  host_ip: HostIpCols,
  pub(crate) domain: DomainCols,
  pub(crate) dkim_key: DkimKeyCols,
  pub(crate) cname_base: Option<CnameBaseCols>,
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
  /// Resolves mail host, domain, DKIM and optional CNAME base slots at startup.
  ///
  /// `mail_cname_base` stays optional so catalogs that only register the core mail
  /// tables keep synthesizing without delegated CNAME bases.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let hip = require_schema(catalog, sys_table_id::MAIL_HOST_IP)?;
    let dom = require_schema(catalog, sys_table_id::MAIL_DOMAIN)?;
    let dkim = require_schema(catalog, sys_table_id::MAIL_DKIM_KEY)?;
    let cname_base = catalog
      .static_schema(sys_table_id::MAIL_CNAME_BASE)
      .map(|schema| -> Result<CnameBaseCols> {
        Ok(CnameBaseCols {
          base_domain_norm: schema.find_col("base_domain_norm").ok_or(Error::Config(
            "missing expected mail column in static schema",
          ))?,
          scope: schema.find_col("scope"),
        })
      })
      .transpose()?;
    Ok(Self {
      host_ip: HostIpCols {
        host_id: hip.find_col("host_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        host_name: hip.find_col("host_name").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        ipv4_raw: hip.find_col("ipv4_raw").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        v6_prefix: hip.find_col("v6_prefix").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      domain: DomainCols {
        domain_norm: dom.find_col("domain_norm").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        cname_base_id: dom.find_col("cname_base_id"),
      },
      dkim_key: DkimKeyCols {
        slot: dkim.find_col("slot").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        generation: dkim.find_col("generation").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        state: dkim.find_col("state").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        enc_key_ver: dkim.find_col("enc_key_ver").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        enc_secret: dkim.find_col("enc_secret").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      cname_base,
    })
  }
}

#[derive(Clone)]
struct HostIpView {
  host_id: u64,
  host_name: String,
  ipv4_li: Vec<[u8; 4]>,
  v6_prefix: Option<[u8; 8]>,
}

pub(crate) struct DkimKeyView {
  pub(crate) slot: u8,
  pub(crate) generation: u32,
  pub(crate) state: u8,
  pub(crate) enc_key_ver: u8,
  pub(crate) enc_secret: Vec<u8>,
}

impl DkimKeyView {
  /// Builds an inactive placeholder for a matching domain without a key row.
  pub(crate) fn missing() -> Self {
    Self {
      slot: u8::MAX,
      generation: 0,
      state: 0,
      enc_key_ver: 0,
      enc_secret: Vec::new(),
    }
  }
}

/// Dynamic provider reading live mail host IP, domain, and DKIM tables via generic `RelTxn`.
pub struct MailDynamic<S: KvStore + Clone> {
  rel: KvRelEngine<S>,
  cols: MailDynamicCols,
  root_base: String,
  dkim_keyring: DkimKeyring,
  /// Bounded `domain_id -> owning_tenant_id` lookup cache for cross-shard probes.
  domain_tenant_cache: RefCell<S3Fifo<u64, u64>>,
  /// Bounded TTL negative cache for missing cross-tenant DKIM selectors.
  neg_dkim_cache: RefCell<S3Fifo<NegDkimKey, u64>>,
  /// Local snapshot of the root `mail_host_ip` table invalidated by CDC events.
  host_ip_cache: RefCell<Option<Vec<HostIpView>>>,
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
      domain_tenant_cache: RefCell::new(S3Fifo::new(DOMAIN_TENANT_CACHE_BYTE)),
      neg_dkim_cache: RefCell::new(S3Fifo::new(NEG_DKIM_CACHE_BYTE)),
      host_ip_cache: RefCell::new(None),
    })
  }

  /// Attaches an external versioned DKIM master keyring for dynamic TXT synthesis.
  #[must_use]
  pub fn with_dkim_keyring(mut self, keyring: DkimKeyring) -> Self {
    self.dkim_keyring = keyring;
    self
  }

  /// Scans every `mail_host_ip` row under ROOT, rolling the read transaction back on every path.
  async fn host_ip_li(&self) -> RelResult<Vec<HostIpView>> {
    let cached = self.host_ip_cache.borrow().as_ref().cloned();
    if let Some(rows) = cached {
      return Ok(rows);
    }
    let txn = self
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::MAIL_HOST_IP,
      )
      .await?;
    let res = self.scan_host_ip(&txn).await;
    let _ = txn.rollback().await;
    let rows = res?;
    *self.host_ip_cache.borrow_mut() = Some(rows.clone());
    Ok(rows)
  }

  /// Reads all `mail_host_ip` rows inside `txn`.
  ///
  /// One unreadable or malformed row fails the whole scan so no record is ever
  /// synthesized from a partial host list.
  async fn scan_host_ip<T: RelTxn>(&self, txn: &T) -> RelResult<Vec<HostIpView>> {
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let mut scan = txn
      .scan(
        sys_table_id::MAIL_HOST_IP,
        &RowRange::all_in_shard(shard, usize::MAX),
      )
      .await?;
    let mut batch = RowBatch::new();
    // One scratch buffer decodes every row of the scan without per-row allocation.
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    loop {
      let cnt = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
      if cnt == 0 {
        break;
      }
      for raw in batch.iter() {
        let host = decode_row_ref_at(
          sys_table_id::MAIL_HOST_IP,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
          |row| {
            let (ipv4_li, rem) = get_bytes(row, self.cols.host_ip.ipv4_raw)?.as_chunks::<4>();
            if !rem.is_empty() {
              return Err(RelErr::TypeMismatch(Box::from(
                "malformed mail_host_ip.ipv4_raw",
              )));
            }
            let v6_prefix = get_opt_bytes(row, self.cols.host_ip.v6_prefix)?
              .map(<[u8; 8]>::try_from)
              .transpose()
              .map_err(|_| RelErr::TypeMismatch(Box::from("malformed mail_host_ip.v6_prefix")))?;
            Ok(HostIpView {
              host_id: get_u64(row, self.cols.host_ip.host_id)?,
              host_name: get_str(row, self.cols.host_ip.host_name)?.to_owned(),
              ipv4_li: ipv4_li.to_vec(),
              v6_prefix,
            })
          },
        )?;
        out.push(host);
      }
    }
    out.sort_by_key(|host| host.host_id);
    Ok(out)
  }

  async fn synth_spf_for(&self, owner_norm: &str, qtype_u16: u16) -> RelResult<SynthOutcome> {
    let Some(rest) = owner_norm.strip_prefix("_spf") else {
      return Ok(SynthOutcome::default());
    };
    let base = if let Some(stripped) = rest.strip_prefix('.') {
      stripped.to_owned()
    } else {
      let Some((index, base)) = rest.split_once('.') else {
        return Ok(SynthOutcome::default());
      };
      if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(SynthOutcome::default());
      }
      base.to_owned()
    };
    if base.is_empty() {
      return Ok(SynthOutcome::default());
    }
    let mut ipv4_li = Vec::new();
    let mut prefix_li = Vec::new();
    for host in self.host_ip_li().await? {
      ipv4_li.extend(host.ipv4_li);
      if let Some(prefix) = host.v6_prefix {
        prefix_li.push(prefix);
      }
    }
    if ipv4_li.is_empty() && prefix_li.is_empty() {
      return Ok(SynthOutcome::default());
    }
    let spf = synth_spf(&base, &ipv4_li, &prefix_li)
      .map_err(|err| RelErr::Internal(format!("synth spf failed: {err}").into()))?;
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
    Ok(out)
  }

  async fn synth_mx_for(&self, owner_norm: &str, qtype_u16: u16) -> RelResult<SynthOutcome> {
    let Some(base) = owner_norm.strip_prefix("mx.") else {
      return Ok(SynthOutcome::default());
    };
    if base.is_empty() {
      return Ok(SynthOutcome::default());
    }
    if qtype_u16 != 15 && qtype_u16 != 255 {
      let exists = synth_mx(base, &[(10, format!("mail.{base}"))])
        .map_err(|err| RelErr::Internal(format!("synth mx failed: {err}").into()))?
        .iter()
        .any(|record| record.owner_norm == owner_norm);
      return Ok(SynthOutcome {
        has_other_types: exists,
        ..SynthOutcome::default()
      });
    }
    let host_li = self.host_ip_li().await?;
    let exchange = host_li.first().map_or_else(
      || format!("mail.{base}"),
      |host| format!("{}.{base}", host.host_name),
    );
    let records = synth_mx(base, &[(10, exchange)])
      .map_err(|err| RelErr::Internal(format!("synth mx failed: {err}").into()))?
      .into_iter()
      .filter(|record| record.owner_norm == owner_norm)
      .collect();
    Ok(SynthOutcome {
      records,
      ..SynthOutcome::default()
    })
  }

  /// Synthesizes the DKIM TXT record of one selector owner plus its resolved tenant deps.
  ///
  /// The owner shard may differ from the zone tenant, so the AAD always uses the
  /// resolved owning tenant and the returned dependencies let callers invalidate
  /// cached cross-tenant answers on owner or base row changes.
  async fn synth_dkim_for(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> RelResult<(SynthOutcome, Vec<TenantId>)> {
    let label_li: Vec<&str> = owner_norm.split('.').collect();
    if label_li.len() < 4 {
      return Ok((SynthOutcome::default(), Vec::new()));
    }
    let slot = match label_li[0] {
      "s1" => 1_u8,
      "s2" => 2_u8,
      _ => return Ok((SynthOutcome::default(), Vec::new())),
    };
    if label_li.get(2) != Some(&"dkim") {
      return Ok((SynthOutcome::default(), Vec::new()));
    }
    let slug = label_li[1];
    let Some(domain_id) = parse_cname_slug(slug) else {
      return Ok((SynthOutcome::default(), Vec::new()));
    };
    let base = label_li[3..].join(".");

    let (record, owner_tenant, cname_base_tenant) = read_dkim_key(
      &self.rel,
      &self.cols,
      &self.domain_tenant_cache,
      &self.neg_dkim_cache,
      DkimKeyQuery {
        zone_tenant: tenant_id,
        domain_id,
        slot,
        base: &base,
      },
    )
    .await?;
    let mut dep_li = Vec::new();
    if let Some(owner_tenant) = owner_tenant {
      dep_li.push(owner_tenant);
    }
    if let Some(base_tenant) = cname_base_tenant
      && !dep_li.contains(&base_tenant)
    {
      dep_li.push(base_tenant);
    }
    let Some(record) = record else {
      return Ok((SynthOutcome::default(), dep_li));
    };
    if record.state != DKIM_ACTIVE || record.slot != slot.saturating_sub(1) {
      return Ok((SynthOutcome::default(), dep_li));
    }
    let Some(owner_tenant) = owner_tenant else {
      return Ok((SynthOutcome::default(), dep_li));
    };
    let enc_key_ver = u32::from(record.enc_key_ver);
    // Keep missing master key version silent so unkeyed DNS nodes do not synthesize DKIM,
    // while corrupt ciphertext, invalid RSA material, or synthesis failures propagate.
    if self.dkim_keyring.get(enc_key_ver).is_none() {
      return Ok((SynthOutcome::default(), dep_li));
    }
    let aad = dkim_aad(
      owner_tenant.get(),
      domain_id,
      record.slot,
      u64::from(record.generation),
      enc_key_ver,
    );
    let secret = open_dkim_secret(&self.dkim_keyring, enc_key_ver, &aad, &record.enc_secret)
      .map_err(|err| RelErr::Internal(format!("dkim secret open failed: {err}").into()))?;
    let pq = <[u8; RSA_PQ_SECRET_LEN]>::try_from(secret.as_slice())
      .map_err(|_| RelErr::Internal(Box::from("invalid dkim rsa secret length")))?;
    let key = rsa_pq_from_bytes(&pq)
      .map_err(|err| RelErr::Internal(format!("invalid dkim rsa key: {err}").into()))?;
    let der = key
      .public_key_der()
      .map_err(|err| RelErr::Internal(format!("dkim public key der failed: {err}").into()))?;
    let txt = synth_dkim_txt(&base, slug, slot, &der)
      .map_err(|err| RelErr::Internal(format!("synth dkim txt failed: {err}").into()))?;
    if txt.owner_norm != owner_norm {
      return Ok((SynthOutcome::default(), dep_li));
    }
    if qtype_u16 == 16 || qtype_u16 == 255 {
      Ok((
        SynthOutcome {
          records: vec![txt],
          ..SynthOutcome::default()
        },
        dep_li,
      ))
    } else {
      Ok((
        SynthOutcome {
          has_other_types: true,
          ..SynthOutcome::default()
        },
        dep_li,
      ))
    }
  }

  /// Dispatches one synthesis probe and collects the tenant dependencies it resolved.
  async fn probe(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> RelResult<(SynthOutcome, Vec<TenantId>)> {
    if owner_norm.starts_with("_spf") {
      let out = self.synth_spf_for(owner_norm, qtype_u16).await?;
      return Ok((out, Vec::new()));
    }
    if owner_norm.starts_with("mx.") {
      let out = self.synth_mx_for(owner_norm, qtype_u16).await?;
      return Ok((out, Vec::new()));
    }
    if owner_norm.starts_with("s1.") || owner_norm.starts_with("s2.") {
      return self.synth_dkim_for(tenant_id, owner_norm, qtype_u16).await;
    }
    let out = self.synth_fcrdns_for(owner_norm, qtype_u16).await?;
    Ok((out, Vec::new()))
  }

  async fn synth_fcrdns_for(&self, owner_norm: &str, qtype_u16: u16) -> RelResult<SynthOutcome> {
    if let Some(addr) = v6pool::decode_ip6_arpa(owner_norm) {
      let host_li = self.host_ip_li().await?;
      let bits = u128::from(addr);
      let upper: [u8; 8] = ((bits >> 64) as u64).to_be_bytes();
      let iid = bits as u64;
      for host in &host_li {
        if host.v6_prefix == Some(upper) {
          let synth = synth_fcrdns(
            Prefix64::from_octets(upper),
            iid,
            &host.host_name,
            &self.root_base,
          )
          .map_err(|err| RelErr::Internal(format!("synth fcrdns failed: {err}").into()))?;
          if synth.ptr.owner_norm == owner_norm {
            if qtype_u16 == 12 || qtype_u16 == 255 {
              return Ok(SynthOutcome {
                records: vec![synth.ptr],
                ..SynthOutcome::default()
              });
            }
            return Ok(SynthOutcome {
              has_other_types: true,
              ..SynthOutcome::default()
            });
          }
        }
      }
      return Ok(SynthOutcome::default());
    }
    if let Some((host_label, iid)) = v6pool::decode_fcrdns(owner_norm, &self.root_base) {
      let host_li = self.host_ip_li().await?;
      for host in &host_li {
        if host.host_name.eq_ignore_ascii_case(&host_label)
          && let Some(prefix) = host.v6_prefix
        {
          let synth = synth_fcrdns(
            Prefix64::from_octets(prefix),
            iid,
            &host.host_name,
            &self.root_base,
          )
          .map_err(|err| RelErr::Internal(format!("synth fcrdns failed: {err}").into()))?;
          if synth.aaaa.owner_norm == owner_norm {
            if qtype_u16 == 28 || qtype_u16 == 255 {
              return Ok(SynthOutcome {
                records: vec![synth.aaaa],
                ..SynthOutcome::default()
              });
            }
            return Ok(SynthOutcome {
              has_other_types: true,
              ..SynthOutcome::default()
            });
          }
        }
      }
    }
    Ok(SynthOutcome::default())
  }
}

impl<S: KvStore + Clone> DynamicZoneSpi for MailDynamic<S> {
  async fn synthesize(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> SynthOutcome {
    self
      .synthesize_with_deps(tenant_id, owner_norm, qtype_u16)
      .await
      .0
  }

  async fn synthesize_with_deps(
    &self,
    tenant_id: TenantId,
    owner_norm: &str,
    qtype_u16: u16,
  ) -> (SynthOutcome, Vec<TenantId>) {
    // `DynamicZoneSpi` cannot return `Err`, so a failed probe reports through `err`
    // instead of masquerading as an owner without records.
    match self.probe(tenant_id, owner_norm, qtype_u16).await {
      Ok(pair) => pair,
      Err(err) => (SynthOutcome::failed(err), Vec::new()),
    }
  }

  fn invalidate_cache(&self) {
    self.domain_tenant_cache.borrow_mut().clear();
    self.neg_dkim_cache.borrow_mut().clear();
    *self.host_ip_cache.borrow_mut() = None;
  }

  fn invalidate_domain(&self, domain_id: u64) {
    let _ = self.domain_tenant_cache.borrow_mut().remove(&domain_id);
    self.neg_dkim_cache.borrow_mut().clear();
  }

  fn invalidate_host_ip(&self) {
    *self.host_ip_cache.borrow_mut() = None;
  }
}
