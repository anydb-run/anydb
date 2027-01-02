//! Zero-storage dynamic DNS synthesis: MX, split SPF, DKIM, RP and FCrDNS.

use core::mem::take;

pub use chunk_aead::Zeroizing;
use chunk_aead::{open_cenv_v2_secret, seal_cenv_v2_secret};
use mail_auth_core::{
  DkimKeyring, ED25519_SEED_LEN, RSA_PQ_LEN, dkim_aad, ed25519_from_seed, rsa_pq_from_bytes,
};
use v6pool::{IP6_ARPA_MAX_LEN, Prefix64};

/// Active DKIM slot state (`mail_dkim_key.state`).
pub const DKIM_ACTIVE: u8 = 2;
/// DKIM RSA-2048 algorithm tag (`mail_dkim_key.alg`).
pub const DKIM_ALG_RSA2048: u8 = 1;
/// DKIM Ed25519 algorithm tag (`mail_dkim_key.alg`).
pub const DKIM_ALG_ED25519: u8 = 2;

/// Inputs required to decrypt one encrypted `mail_dkim_key` slot and derive its DNS TXT value.
pub struct DkimOpenReq<'a> {
  /// Owning mail domain tenant identifier.
  pub tenant_id: u64,
  /// Mail domain identifier.
  pub domain_id: u64,
  /// DKIM slot index (`0` or `1`).
  pub slot: u8,
  /// Algorithm tag (`DKIM_ALG_RSA2048` or `DKIM_ALG_ED25519`).
  pub alg: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Envelope encryption key version.
  pub enc_key_ver: u32,
  /// Encrypted secret ciphertext bytes.
  pub enc_secret: &'a [u8],
}

use crate::{
  error::{Error, Result},
  model::RecordRecord,
};

/// One synthesized wire-format DNS record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthRecord {
  /// Normalized lowercase owner name.
  pub owner_norm: String,
  /// Numeric DNS record type.
  pub rtype: u16,
  /// Time to live in seconds.
  pub ttl: u32,
  /// RFC 1035 wire-format RDATA bytes.
  pub rdata_wire: Vec<u8>,
}

/// Result of dynamic SPF synthesis including split fragments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpfSynthesis {
  /// Top-level `_spf.<base>` record.
  pub top: SynthRecord,
  /// Split `_spfN.<base>` fragment records when the top record is too long.
  pub split_li: Vec<SynthRecord>,
  /// Maximum DNS lookup depth including the top record and fragments.
  pub max_lookup_depth: u8,
}

/// Result of stateless FCrDNS synthesis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FcrdnsSynthesis {
  /// Reverse `ip6.arpa` PTR record.
  pub ptr: SynthRecord,
  /// Forward `v6-<iid>.<host>.v6.<base>` AAAA record.
  pub aaaa: SynthRecord,
}

fn txt_wire(text: &str) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  dns_wire::encode_txt(text.as_bytes(), &mut out)?;
  Ok(out)
}

/// Synthesizes `mx.<base>` MX records from explicit exchanges.
pub fn synth_mx(base: &str, exchange_li: &[(u16, String)]) -> Result<Vec<SynthRecord>> {
  let base_norm = dns_wire::normalize_name(base)?;
  let owner_norm = dns_wire::normalize_name(&format!("mx.{base_norm}"))?;
  let mut out = Vec::with_capacity(exchange_li.len());
  for (pref, exchange) in exchange_li {
    let name_wire = dns_wire::encode_name_wire(exchange)?;
    let mut rdata_wire = Vec::with_capacity(2 + name_wire.len());
    rdata_wire.extend_from_slice(&pref.to_be_bytes());
    rdata_wire.extend_from_slice(&name_wire);
    out.push(SynthRecord {
      owner_norm: owner_norm.clone(),
      rtype: 15,
      ttl: 300,
      rdata_wire,
    });
  }
  Ok(out)
}

/// Synthesizes `_spf.<base>` and auto-splits `_spfN.<base>` fragments within 10 lookups.
pub fn synth_spf(
  base: &str,
  ipv4_li: &[[u8; 4]],
  v6_prefix_li: &[[u8; 8]],
) -> Result<SpfSynthesis> {
  let base_norm = dns_wire::normalize_name(base)?;
  let mut mech_li = Vec::with_capacity(ipv4_li.len() + v6_prefix_li.len());
  for ip in ipv4_li {
    mech_li.push(format!("ip4:{}.{}.{}.{}", ip[0], ip[1], ip[2], ip[3]));
  }
  for raw in v6_prefix_li {
    let prefix = Prefix64::from_octets(*raw);
    mech_li.push(format!("ip6:{}/64", prefix.network()));
  }
  if mech_li.is_empty() {
    return Err(Error::InvalidArgument("empty spf mechanism list"));
  }
  let joined = mech_li.join(" ");
  let single = format!("v=spf1 {joined} -all");
  if single.len() <= 255 {
    let top = SynthRecord {
      owner_norm: dns_wire::normalize_name(&format!("_spf.{base_norm}"))?,
      rtype: 16,
      ttl: 300,
      rdata_wire: txt_wire(&single)?,
    };
    return Ok(SpfSynthesis {
      top,
      split_li: Vec::new(),
      max_lookup_depth: 1,
    });
  }
  let mut chunk_li: Vec<Vec<String>> = Vec::new();
  let mut current = Vec::new();
  let mut current_len = "v=spf1  -all".len();
  for mech in mech_li {
    let add = mech.len() + 1;
    if current_len + add > 255 && !current.is_empty() {
      chunk_li.push(take(&mut current));
      current_len = "v=spf1  -all".len();
    }
    current_len += add;
    current.push(mech);
  }
  if !current.is_empty() {
    chunk_li.push(current);
  }
  if chunk_li.len() > 9 {
    return Err(Error::InvalidArgument(
      "spf fragments exceed 9 include slots",
    ));
  }
  let mut split_li = Vec::with_capacity(chunk_li.len());
  let mut include_li = Vec::with_capacity(chunk_li.len());
  for (index, chunk) in chunk_li.iter().enumerate() {
    let frag_index = index + 1;
    let owner = format!("_spf{frag_index}.{base_norm}");
    let text = format!("v=spf1 {} -all", chunk.join(" "));
    include_li.push(format!("include:_spf{frag_index}.{base_norm}"));
    split_li.push(SynthRecord {
      owner_norm: dns_wire::normalize_name(&owner)?,
      rtype: 16,
      ttl: 300,
      rdata_wire: txt_wire(&text)?,
    });
  }
  let top_text = format!("v=spf1 {} -all", include_li.join(" "));
  if top_text.len() > 255 {
    return Err(Error::InvalidArgument("spf top record exceeds 255 bytes"));
  }
  let top = SynthRecord {
    owner_norm: dns_wire::normalize_name(&format!("_spf.{base_norm}"))?,
    rtype: 16,
    ttl: 300,
    rdata_wire: txt_wire(&top_text)?,
  };
  let depth =
    u8::try_from(split_li.len() + 1).map_err(|_| Error::InvalidArgument("spf depth overflow"))?;
  Ok(SpfSynthesis {
    top,
    split_li,
    max_lookup_depth: depth,
  })
}

/// Derives a `v=DKIM1; ...` TXT value from decrypted key material according to `alg`.
pub fn dkim_txt_value_from_secret(alg: u8, secret: &[u8]) -> Result<String> {
  match alg {
    DKIM_ALG_RSA2048 => {
      let pq: &[u8; RSA_PQ_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
      let key = rsa_pq_from_bytes(pq).map_err(|_| Error::Crypto)?;
      key.dkim_txt_value().map_err(|_| Error::Crypto)
    }
    DKIM_ALG_ED25519 => {
      let seed: &[u8; ED25519_SEED_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
      Ok(ed25519_from_seed(seed).dkim_txt_value())
    }
    _ => Err(Error::InvalidRow("unsupported dkim algorithm")),
  }
}

/// Seals a DKIM secret plaintext under `(tenant_id, kek_id, enc_key_ver)` from `keyring` using `CENV v2`.
pub fn seal_dkim_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  plain: &[u8],
) -> Result<Vec<u8>> {
  let master_key = keyring.get(enc_key_ver).ok_or(Error::Crypto)?;
  seal_cenv_v2_secret(master_key, tenant_id, kek_id, enc_key_ver, aad, plain)
    .map_err(|_| Error::Crypto)
}

/// Verifies a `CENV v2` sealed DKIM secret blob under `(tenant_id, kek_id, enc_key_ver)` into zeroized memory.
pub fn open_dkim_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
  open_cenv_v2_secret(tenant_id, aad, blob, |env_kek_id, ver| {
    if env_kek_id != kek_id || ver != enc_key_ver {
      return None;
    }
    keyring.get(ver)
  })
  .map_err(|_| Error::Crypto)
}

/// Decrypts an encrypted `mail_dkim_key` secret and formats its `v=DKIM1; ...` TXT value.
pub fn decrypt_dkim_txt_value(keyring: &DkimKeyring, req: &DkimOpenReq<'_>) -> Result<String> {
  let enc_key_ver = req.enc_key_ver;
  let aad = dkim_aad(
    req.tenant_id,
    req.domain_id,
    req.slot,
    u64::from(req.generation),
    enc_key_ver,
  );
  let plain = open_dkim_secret(keyring, req.tenant_id, 0, enc_key_ver, &aad, req.enc_secret)?;
  dkim_txt_value_from_secret(req.alg, &plain)
}

/// Synthesizes one DKIM TXT record for selector `s1` or `s2` from an already formatted `v=DKIM1` string.
pub fn synth_dkim_txt_value(
  base: &str,
  cname_slug: &str,
  slot: u8,
  txt_value: &str,
) -> Result<SynthRecord> {
  if !(1..=2).contains(&slot) {
    return Err(Error::InvalidArgument("dkim selector slot outside 1..=2"));
  }
  let base_norm = dns_wire::normalize_name(base)?;
  let owner = format!("s{slot}.{cname_slug}.dkim.{base_norm}");
  Ok(SynthRecord {
    owner_norm: dns_wire::normalize_name(&owner)?,
    rtype: 16,
    ttl: 300,
    rdata_wire: txt_wire(txt_value)?,
  })
}

/// Synthesizes one RSA DKIM public key TXT record for selector `s1` or `s2` from SPKI DER bytes.
pub fn synth_dkim_txt(
  base: &str,
  cname_slug: &str,
  slot: u8,
  public_key: &[u8],
) -> Result<SynthRecord> {
  let text = format!("v=DKIM1; k=rsa; p={}", byte_b64::encode(public_key));
  synth_dkim_txt_value(base, cname_slug, slot, &text)
}

/// Synthesizes bidirectional PTR and AAAA records for one `/64` lease.
pub fn synth_fcrdns(
  prefix: Prefix64,
  iid: u64,
  host_label: &str,
  root_base: &str,
) -> Result<FcrdnsSynthesis> {
  let addr = prefix.compose(iid);
  let mut buf = [0u8; IP6_ARPA_MAX_LEN];
  let arpa = v6pool::encode_ip6_arpa(addr, &mut buf);
  let ptr_owner = dns_wire::normalize_name(arpa)?;
  let fqdn = v6pool::encode_fcrdns(iid, host_label, root_base)?;
  let fqdn_norm = dns_wire::normalize_name(&fqdn)?;
  let ptr = SynthRecord {
    owner_norm: ptr_owner,
    rtype: 12,
    ttl: 300,
    rdata_wire: dns_wire::encode_name_wire(&fqdn)?,
  };
  let aaaa = SynthRecord {
    owner_norm: fqdn_norm,
    rtype: 28,
    ttl: 300,
    rdata_wire: addr.octets().to_vec(),
  };
  Ok(FcrdnsSynthesis { ptr, aaaa })
}

/// Applies explicit-first lookup: matching explicit rows beat dynamic synthesis.
pub fn explicit_first(
  explicit_li: &[RecordRecord],
  dynamic_li: &[SynthRecord],
  owner_norm: &str,
  rtype: u16,
) -> Vec<SynthRecord> {
  let explicit_match: Vec<SynthRecord> = explicit_li
    .iter()
    .filter(|record| record.owner_norm == owner_norm && record.rtype == rtype)
    .map(|record| SynthRecord {
      owner_norm: record.owner_norm.clone(),
      rtype: record.rtype,
      ttl: record.ttl,
      rdata_wire: record.rdata_wire.clone(),
    })
    .collect();
  if !explicit_match.is_empty() {
    return explicit_match;
  }
  dynamic_li
    .iter()
    .filter(|record| record.owner_norm == owner_norm && record.rtype == rtype)
    .cloned()
    .collect()
}
