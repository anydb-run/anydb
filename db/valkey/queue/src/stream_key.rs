//! Physical key layout of stream entries, consumer groups and pending lists.
//!
//! Entries share the versioned `D` data family keyed by their ordered
//! identifier. Group, consumer and pending rows share the `G` family, with
//! every name length prefixed so that one name can never be a byte prefix of
//! another and every range sweep stays inside the rows it addresses.

use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_store::{ByteRange, SubTag, hash_data_end, sub_key};

use crate::{
  error::{Error, Result},
  stream::{IdBound, STREAM_ID_LEN, StreamId, encode_id, read_u16},
};

/// Tag of one group metadata row.
pub(crate) const GROUP_META_TAG: u8 = b'M';
/// Exclusive end tag of the group metadata family.
pub(crate) const GROUP_META_END_TAG: u8 = b'N';
/// Tag of one consumer metadata row.
pub(crate) const GROUP_CONSUMER_TAG: u8 = b'C';
/// Tag of one group-wide pending entry row, ordered by identifier.
pub(crate) const GROUP_PEL_TAG: u8 = b'P';
/// Tag of one consumer-scoped pending entry index row.
pub(crate) const GROUP_CONSUMER_PEL_TAG: u8 = b'U';

/// Ordered data key of one stream entry.
pub(crate) fn entry_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  id: StreamId,
) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, &encode_id(id))
}

/// Inclusive start of every entry row of one version.
pub(crate) fn entry_low(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, b"")
}

/// Exclusive end of every entry row of one version.
pub(crate) fn entry_high(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  hash_data_end(tenant_id, db_id, version)
}

/// Inclusive lower key of one range endpoint.
pub(crate) fn bound_low(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  bound: IdBound,
) -> Vec<u8> {
  match bound {
    IdBound::Minus => entry_low(tenant_id, db_id, version),
    IdBound::Plus => entry_high(tenant_id, db_id, version),
    IdBound::Included(id) => entry_key(tenant_id, db_id, version, id),
    IdBound::Excluded(id) => match id.succ() {
      Some(next) => entry_key(tenant_id, db_id, version, next),
      None => entry_high(tenant_id, db_id, version),
    },
  }
}

/// Exclusive upper key of one range endpoint.
pub(crate) fn bound_high(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  bound: IdBound,
) -> Vec<u8> {
  match bound {
    IdBound::Minus => entry_low(tenant_id, db_id, version),
    IdBound::Plus => entry_high(tenant_id, db_id, version),
    IdBound::Included(id) => match id.succ() {
      Some(next) => entry_key(tenant_id, db_id, version, next),
      None => entry_high(tenant_id, db_id, version),
    },
    IdBound::Excluded(id) => entry_key(tenant_id, db_id, version, id),
  }
}

/// Group metadata key of one group.
pub(crate) fn group_meta_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
) -> Result<Vec<u8>> {
  let payload = group_payload(GROUP_META_TAG, group)?;
  Ok(sub_key(tenant_id, db_id, version, SubTag::Group, &payload))
}

/// Inclusive and exclusive bounds of every group metadata row.
pub(crate) fn group_meta_range(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
) -> (Vec<u8>, Vec<u8>) {
  (
    sub_key(tenant_id, db_id, version, SubTag::Group, &[GROUP_META_TAG]),
    sub_key(
      tenant_id,
      db_id,
      version,
      SubTag::Group,
      &[GROUP_META_END_TAG],
    ),
  )
}

/// Prefix shared by every consumer metadata row of one group.
pub(crate) fn consumer_prefix(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
) -> Result<Vec<u8>> {
  let payload = group_payload(GROUP_CONSUMER_TAG, group)?;
  Ok(sub_key(tenant_id, db_id, version, SubTag::Group, &payload))
}

/// Metadata key of one consumer.
pub(crate) fn consumer_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
  consumer: &[u8],
) -> Result<Vec<u8>> {
  let mut payload = group_payload(GROUP_CONSUMER_TAG, group)?;
  push_name(&mut payload, consumer)?;
  Ok(sub_key(tenant_id, db_id, version, SubTag::Group, &payload))
}

/// Inclusive and exclusive bounds of every consumer row of one group.
pub(crate) fn consumer_range(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
) -> Result<ByteRange> {
  let begin = consumer_prefix(tenant_id, db_id, version, group)?;
  let end = prefix_end(&begin);
  Ok((begin, end))
}

/// Group-wide pending row key of one identifier.
pub(crate) fn pel_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
  id: StreamId,
) -> Result<Vec<u8>> {
  let mut payload = group_payload(GROUP_PEL_TAG, group)?;
  payload.extend_from_slice(&encode_id(id));
  Ok(sub_key(tenant_id, db_id, version, SubTag::Group, &payload))
}

/// Inclusive and exclusive bounds of every group-wide pending row.
pub(crate) fn pel_range(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
) -> Result<ByteRange> {
  let begin = sub_key(
    tenant_id,
    db_id,
    version,
    SubTag::Group,
    &group_payload(GROUP_PEL_TAG, group)?,
  );
  let end = prefix_end(&begin);
  Ok((begin, end))
}

/// Consumer-scoped pending index key of one identifier.
pub(crate) fn consumer_pel_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
  consumer: &[u8],
  id: StreamId,
) -> Result<Vec<u8>> {
  let mut payload = group_payload(GROUP_CONSUMER_PEL_TAG, group)?;
  push_name(&mut payload, consumer)?;
  payload.extend_from_slice(&encode_id(id));
  Ok(sub_key(tenant_id, db_id, version, SubTag::Group, &payload))
}

/// Inclusive and exclusive bounds of every consumer pending row of one group.
pub(crate) fn consumer_pel_range(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
) -> Result<ByteRange> {
  consumer_pel_range_for(tenant_id, db_id, version, group, None)
}

/// Inclusive and exclusive bounds of one consumer pending index, optionally
/// starting after one identifier.
pub(crate) fn consumer_pel_range_for(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  group: &[u8],
  consumer: Option<(&[u8], StreamId)>,
) -> Result<ByteRange> {
  let mut payload = group_payload(GROUP_CONSUMER_PEL_TAG, group)?;
  match consumer {
    Some((name, after)) => {
      push_name(&mut payload, name)?;
      let begin = sub_key(tenant_id, db_id, version, SubTag::Group, &payload);
      let end = prefix_end(&begin);
      let next = match after.succ() {
        Some(next) => next,
        None => return Ok((end.clone(), end)),
      };
      payload.extend_from_slice(&encode_id(next));
      Ok((
        sub_key(tenant_id, db_id, version, SubTag::Group, &payload),
        end,
      ))
    }
    None => {
      let begin = sub_key(tenant_id, db_id, version, SubTag::Group, &payload);
      let end = prefix_end(&begin);
      Ok((begin, end))
    }
  }
}

/// Parses the group name out of one group metadata key.
pub(crate) fn group_name_of_meta_key(raw: &[u8], prefix_len: usize) -> Result<Vec<u8>> {
  let payload = raw.get(prefix_len..).ok_or(Error::CorruptStream)?;
  if payload.first() != Some(&GROUP_META_TAG) {
    return Err(Error::CorruptStream);
  }
  let len = usize::from(read_u16(payload, 1)?);
  let name = name_at(payload, 3, len)?;
  Ok(name.to_vec())
}

/// Parses the consumer name out of one consumer key.
pub(crate) fn consumer_name_of_key(raw: &[u8], prefix_len: usize) -> Result<Vec<u8>> {
  let payload = raw.get(prefix_len..).ok_or(Error::CorruptStream)?;
  let len = usize::from(read_u16(payload, 0)?);
  let name = name_at(payload, 2, len)?;
  Ok(name.to_vec())
}

/// Parses the identifier suffix of one pending key.
pub(crate) fn id_of_pending_key(raw: &[u8]) -> Result<StreamId> {
  let start = raw
    .len()
    .checked_sub(STREAM_ID_LEN)
    .ok_or(Error::CorruptStream)?;
  StreamId::decode(raw.get(start..).ok_or(Error::CorruptStream)?)
}

/// Successor of one byte-string prefix.
pub(crate) fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  let mut out = prefix.to_vec();
  while let Some(last) = out.last_mut() {
    if *last != u8::MAX {
      *last += 1;
      return out;
    }
    out.pop();
  }
  out
}

fn group_payload(tag: u8, group: &[u8]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(3 + group.len());
  out.push(tag);
  push_name(&mut out, group)?;
  Ok(out)
}

fn push_name(out: &mut Vec<u8>, name: &[u8]) -> Result<()> {
  let len = u16::try_from(name.len()).map_err(|_| Error::BadOption)?;
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  Ok(())
}

fn name_at(raw: &[u8], off: usize, len: usize) -> Result<&[u8]> {
  let end = off.checked_add(len).ok_or(Error::CorruptStream)?;
  raw.get(off..end).ok_or(Error::CorruptStream)
}
