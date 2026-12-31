//! Pure row validation helpers for `dns_zone` and `dns_record` static tables.

use core::str::from_utf8;

use anydb_spi_type::TenantId;

use crate::{
  error::{Error, Result},
  model::{RecordRecord, ZONE_SYSTEM, ZONE_TENANT, ZoneRecord},
};

/// Supported authoritative record type codes.
const ALLOWED_RTYPE_LI: &[u16] = &[1, 2, 5, 6, 12, 13, 15, 16, 28, 33, 52, 257];

/// Maximum RFC 2181 TTL in seconds (2^31 - 1).
pub const MAX_RECORD_TTL: u32 = i32::MAX as u32;

/// Maximum wire-format RDATA length in bytes.
pub const MAX_RDATA_LEN: usize = u16::MAX as usize;

/// Kind of static DNS row mutation being validated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DnsRowOp {
  /// Insert of a new row image.
  Insert,
  /// Update replacing an existing row image.
  Update,
  /// Deletion of an existing row image.
  Delete,
}

/// Whether `rtype` is supported by the authoritative DNS plane.
pub(crate) fn is_allowed_rtype(rtype: u16) -> bool {
  ALLOWED_RTYPE_LI.contains(&rtype)
}

/// Domain-name role deciding which label forms are accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NameKind {
  /// Delegated zone apex, which forbids wildcard and underscore labels.
  Zone,
  /// Record owner inside a zone, which allows underscore labels and one
  /// standalone leftmost wildcard label.
  Owner,
}

/// Validates that `raw` is a non-empty canonical lower-case domain name.
fn validate_canonical_name(raw: &str, kind: NameKind) -> Result<()> {
  if raw.is_empty() {
    return Err(Error::InvalidRow("empty dns name"));
  }
  if raw.ends_with('.') {
    return Err(Error::InvalidRow("dns name must not carry a trailing dot"));
  }
  let normalized =
    dns_wire::normalize_name(raw).map_err(|_| Error::InvalidRow("invalid dns name"))?;
  if normalized != raw {
    return Err(Error::InvalidRow("dns name must be normalized lowercase"));
  }
  for (index, label) in raw.split('.').enumerate() {
    validate_label(label, index, kind)?;
  }
  Ok(())
}

fn validate_label(label: &str, index: usize, kind: NameKind) -> Result<()> {
  if label == "*" {
    return match kind {
      NameKind::Owner if index == 0 => Ok(()),
      _ => Err(Error::InvalidRow(
        "wildcard label must be leftmost and standalone",
      )),
    };
  }
  if label.starts_with('-') || label.ends_with('-') {
    return Err(Error::InvalidRow(
      "dns label must not start or end with '-'",
    ));
  }
  if label
    .bytes()
    .any(|b| !(b.is_ascii_alphanumeric() || b == b'-' || (kind == NameKind::Owner && b == b'_')))
  {
    return Err(Error::InvalidRow("invalid dns label byte"));
  }
  Ok(())
}

/// Validates one `dns_zone` row before a control-plane mutation.
///
/// `has_active_record` must report whether any `dns_record` row still belongs
/// to this zone when `op` is [`DnsRowOp::Delete`].
pub fn validate_zone_row(row: &ZoneRecord, op: DnsRowOp, has_active_record: bool) -> Result<()> {
  if row.zone_id == 0 || row.tenant_id == 0 {
    return Err(Error::InvalidRow("dns_zone requires non-zero ids"));
  }
  if row.zone_kind == ZONE_SYSTEM && row.tenant_id != TenantId::ROOT.get() {
    return Err(Error::PermissionDenied);
  }
  if op == DnsRowOp::Delete {
    if has_active_record {
      return Err(Error::InvalidRow("cannot delete zone with active records"));
    }
    return Ok(());
  }
  validate_canonical_name(&row.zone_norm, NameKind::Zone)?;
  if !matches!(row.zone_kind, ZONE_TENANT | ZONE_SYSTEM) {
    return Err(Error::InvalidRow("invalid dns_zone kind"));
  }
  Ok(())
}

/// Validates one `dns_record` row against row-local invariants and its owning zone.
///
/// `zone` is the `dns_zone` row addressed by `row.zone_id` inside the record's
/// tenant shard; a missing zone is rejected for inserts and updates.
pub fn validate_record_row(
  row: &RecordRecord,
  op: DnsRowOp,
  zone: Option<&ZoneRecord>,
) -> Result<()> {
  if row.record_id == 0 || row.tenant_id == 0 || row.zone_id == 0 {
    return Err(Error::InvalidRow("dns_record requires non-zero ids"));
  }
  if let Some(zone) = zone {
    if zone.zone_id != row.zone_id {
      return Err(Error::InvalidRow("record zone_id mismatch"));
    }
    if zone.tenant_id != row.tenant_id {
      return Err(Error::PermissionDenied);
    }
    if zone.zone_kind == ZONE_SYSTEM && row.tenant_id != TenantId::ROOT.get() {
      return Err(Error::PermissionDenied);
    }
  } else if op != DnsRowOp::Delete {
    return Err(Error::InvalidRow("record zone does not exist for tenant"));
  }
  if op == DnsRowOp::Delete {
    return Ok(());
  }
  validate_canonical_name(&row.owner_norm, NameKind::Owner)?;
  if !is_allowed_rtype(row.rtype) {
    return Err(Error::InvalidArgument("unsupported record type"));
  }
  if row.ttl > MAX_RECORD_TTL {
    return Err(Error::InvalidArgument("record ttl out of range"));
  }
  if row.rdata_wire.is_empty() {
    return Err(Error::InvalidArgument("empty record rdata"));
  }
  if row.rdata_wire.len() > MAX_RDATA_LEN {
    return Err(Error::InvalidArgument("record rdata too long"));
  }
  validate_rdata(row.rtype, &row.rdata_wire)?;
  if let Some(zone) = zone {
    let owner_in_zone = row.owner_norm == zone.zone_norm
      || row
        .owner_norm
        .strip_suffix(&zone.zone_norm)
        .is_some_and(|prefix| prefix.ends_with('.'));
    if !owner_in_zone {
      return Err(Error::InvalidRow("record owner outside zone"));
    }
  }
  Ok(())
}

fn validate_rdata(rtype: u16, raw: &[u8]) -> Result<()> {
  match rtype {
    1 => {
      if raw.len() != 4 {
        return Err(Error::InvalidArgument("invalid A rdata"));
      }
    }
    28 => {
      if raw.len() != 16 {
        return Err(Error::InvalidArgument("invalid AAAA rdata"));
      }
    }
    2 | 5 | 12 => {
      let end = validate_wire_name(raw, 0)?;
      if end != raw.len() {
        return Err(Error::InvalidArgument("trailing rdata bytes"));
      }
    }
    15 => {
      if raw.len() < 3 {
        return Err(Error::InvalidArgument("truncated MX rdata"));
      }
      let end = validate_wire_name(raw, 2)?;
      if end != raw.len() {
        return Err(Error::InvalidArgument("trailing MX rdata bytes"));
      }
    }
    16 => {
      dns_wire::decode_txt(raw).map_err(|_| Error::InvalidArgument("invalid TXT rdata"))?;
    }
    6 => {
      let end = validate_wire_name(raw, 0)?;
      let end = validate_wire_name(raw, end)?;
      if raw.len().saturating_sub(end) != 20 {
        return Err(Error::InvalidArgument("invalid SOA rdata length"));
      }
    }
    13 => {
      let end = validate_char_str(raw, 0)?;
      let end = validate_char_str(raw, end)?;
      if end != raw.len() {
        return Err(Error::InvalidArgument("trailing HINFO rdata bytes"));
      }
    }
    33 => {
      if raw.len() < 7 {
        return Err(Error::InvalidArgument("truncated SRV rdata"));
      }
      let end = validate_wire_name(raw, 6)?;
      if end != raw.len() {
        return Err(Error::InvalidArgument("trailing SRV rdata bytes"));
      }
    }
    52 => {
      if raw.len() < 3 {
        return Err(Error::InvalidArgument("truncated TLSA rdata"));
      }
    }
    257 => {
      if raw.len() < 3 {
        return Err(Error::InvalidArgument("truncated CAA rdata"));
      }
      let tag_len = usize::from(raw[1]);
      let tag_end = 2usize
        .checked_add(tag_len)
        .ok_or(Error::InvalidArgument("CAA tag overflow"))?;
      if tag_len == 0 || tag_end > raw.len() {
        return Err(Error::InvalidArgument("invalid CAA tag"));
      }
      let tag = &raw[2..tag_end];
      if !tag.iter().all(|b| b.is_ascii_alphanumeric()) {
        return Err(Error::InvalidArgument("invalid CAA tag"));
      }
    }
    _ => return Err(Error::InvalidArgument("unsupported record type")),
  }
  Ok(())
}

fn validate_wire_name(raw: &[u8], start: usize) -> Result<usize> {
  let mut pos = start;
  let mut wire_len = 1usize;
  loop {
    let Some(&len) = raw.get(pos) else {
      return Err(Error::InvalidArgument("truncated wire name"));
    };
    pos += 1;
    if len == 0 {
      return Ok(pos);
    }
    if len & 0xC0 != 0 {
      let reason = if len & 0xC0 == 0xC0 {
        "compressed wire name unsupported"
      } else {
        "reserved wire label prefix unsupported"
      };
      return Err(Error::InvalidArgument(reason));
    }
    let label_len = usize::from(len);
    if label_len > dns_wire::MAX_LABEL_LEN {
      return Err(Error::InvalidArgument("wire label too long"));
    }
    let end = pos
      .checked_add(label_len)
      .ok_or(Error::InvalidArgument("wire name overflow"))?;
    let Some(label) = raw.get(pos..end) else {
      return Err(Error::InvalidArgument("truncated wire label"));
    };
    if label.contains(&0) {
      return Err(Error::InvalidArgument("nul byte in wire label"));
    }
    from_utf8(label).map_err(|_| Error::InvalidArgument("non-utf8 wire label"))?;
    wire_len = wire_len
      .checked_add(1 + label_len)
      .ok_or(Error::InvalidArgument("wire name too long"))?;
    if wire_len > dns_wire::MAX_NAME_LEN {
      return Err(Error::InvalidArgument("wire name too long"));
    }
    pos = end;
  }
}

fn validate_char_str(raw: &[u8], pos: usize) -> Result<usize> {
  let Some(&len) = raw.get(pos) else {
    return Err(Error::InvalidArgument("truncated char string"));
  };
  let next = pos
    .checked_add(1 + usize::from(len))
    .ok_or(Error::InvalidArgument("char string overflow"))?;
  if next > raw.len() {
    return Err(Error::InvalidArgument("truncated char string"));
  }
  Ok(next)
}
