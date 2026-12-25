//! Zero-storage dynamic DNS synthesis: MX, split SPF, DKIM, RP and FCrDNS.

use core::mem::take;

use v6pool::{IP6_ARPA_MAX_LEN, Prefix64};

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

/// Encodes one domain name into RFC 1035 label wire format.
pub fn encode_name_wire(name: &str) -> Result<Vec<u8>> {
  let norm = dns_wire::normalize_name(name)?;
  if norm.is_empty() {
    return Ok(vec![0]);
  }
  let mut out = Vec::with_capacity(norm.len() + 2);
  for label in norm.split('.') {
    let len = u8::try_from(label.len()).map_err(|_| Error::InvalidArgument("label too long"))?;
    out.push(len);
    out.extend_from_slice(label.as_bytes());
  }
  out.push(0);
  Ok(out)
}

fn txt_wire(text: &str) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  dns_wire::encode_txt(text.as_bytes(), &mut out)?;
  Ok(out)
}

fn encode_base64(bytes: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
  let (chunks, tail) = bytes.as_chunks::<3>();
  for &[a, b, c] in chunks {
    out.push(char::from(TABLE[usize::from(a >> 2)]));
    out.push(char::from(TABLE[usize::from(((a & 0x03) << 4) | (b >> 4))]));
    out.push(char::from(TABLE[usize::from(((b & 0x0f) << 2) | (c >> 6))]));
    out.push(char::from(TABLE[usize::from(c & 0x3f)]));
  }
  match tail {
    [a] => {
      out.push(char::from(TABLE[usize::from(*a >> 2)]));
      out.push(char::from(TABLE[usize::from((*a & 0x03) << 4)]));
      out.push('=');
      out.push('=');
    }
    [a, b] => {
      out.push(char::from(TABLE[usize::from(*a >> 2)]));
      out.push(char::from(
        TABLE[usize::from(((*a & 0x03) << 4) | (*b >> 4))],
      ));
      out.push(char::from(TABLE[usize::from((*b & 0x0f) << 2)]));
      out.push('=');
    }
    _ => {}
  }
  out
}

/// Synthesizes `mx.<base>` MX records from explicit exchanges.
pub fn synth_mx(base: &str, exchange_li: &[(u16, String)]) -> Result<Vec<SynthRecord>> {
  let base_norm = dns_wire::normalize_name(base)?;
  let owner_norm = dns_wire::normalize_name(&format!("mx.{base_norm}"))?;
  let mut out = Vec::with_capacity(exchange_li.len());
  for (pref, exchange) in exchange_li {
    let name_wire = encode_name_wire(exchange)?;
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

/// Synthesizes one DKIM public key TXT record for selector `s1` or `s2`.
pub fn synth_dkim_txt(
  base: &str,
  cname_slug: &str,
  slot: u8,
  public_key: &[u8],
) -> Result<SynthRecord> {
  if !(1..=2).contains(&slot) {
    return Err(Error::InvalidArgument("dkim selector slot outside 1..=2"));
  }
  let base_norm = dns_wire::normalize_name(base)?;
  let owner = format!("s{slot}.{cname_slug}.dkim.{base_norm}");
  let text = format!("v=DKIM1; k=rsa; p={}", encode_base64(public_key));
  Ok(SynthRecord {
    owner_norm: dns_wire::normalize_name(&owner)?,
    rtype: 16,
    ttl: 300,
    rdata_wire: txt_wire(&text)?,
  })
}

/// Returns the deterministic stateless CNAME selector slug of a domain id.
pub fn cname_slug(domain_id: u64) -> String {
  format!("c{domain_id:x}")
}

/// Parses one deterministic stateless CNAME selector slug back into `domain_id`.
#[must_use]
pub fn parse_cname_slug(slug: &str) -> Option<u64> {
  let hex = slug.strip_prefix('c')?;
  if hex.is_empty() {
    return None;
  }
  u64::from_str_radix(hex, 16).ok()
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
    rdata_wire: encode_name_wire(&fqdn)?,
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
