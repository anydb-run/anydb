//! Deterministic schema signatures for plan-cache invalidation.

use core::hash::Hasher;

use hipstr::LocalHipStr;
use ihash::IHasher;

use super::TableSnapshot;

/// Hashes one table's cache-invalidation signature without heap allocation.
///
/// Every variable-length field is length-prefixed so concatenation boundaries
/// cannot collide, and the signature covers column identity, physical scope,
/// tier policy, row-security state and the full index and policy definitions.
pub fn schema_signature(table: &TableSnapshot) -> u64 {
  let mut hasher = IHasher::new();
  let meta = &table.meta;
  hash_str(&mut hasher, meta.name.as_str());
  hasher.write_u64(meta.schema_id.get());
  hasher.write_u64(meta.table_id.get());
  hasher.write_u64(meta.table_version);
  hasher.write_u64(meta.pg_oid.into());
  hasher.write_u8(u8::from(meta.scope_id.is_some()));
  if let Some(scope_id) = meta.scope_id {
    hasher.write_u64(scope_id.get());
  }
  hasher.write_u8(meta.tier_policy.tier as u8);
  hasher.write_u8(meta.tier_policy.write_policy as u8);
  hasher.write_u64(meta.tier_policy.cold_after_sec);
  hasher.write_u64(meta.tier_policy.cold_watermark_ts.0);
  hasher.write_u64(meta.tier_policy.cold_epoch.get());
  hasher.write_u8(u8::from(meta.rls));
  hasher.write_u8(u8::from(meta.force_rls));
  for col in table.active_col_li() {
    hasher.write_u32(col.col_id.get());
    hash_str(&mut hasher, col.name.as_str());
    hash_str(&mut hasher, col.pg_type.name());
    hasher.write_u8(u8::from(col.elem_type.is_some()));
    if let Some(elem_type) = col.elem_type {
      hash_str(&mut hasher, elem_type.name());
    }
    hasher.write_i32(col.typmod);
    hasher.write_u8(u8::from(col.not_null));
    hasher.write_u8(col.attgenerated as u8);
    hasher.write_u8(u8::from(col.dropped));
    hash_opt_u32(&mut hasher, col.enum_type_oid);
  }
  for index in &table.meta.index_li {
    hasher.write_u64(index.index_id.get());
    hash_str(&mut hasher, index.name.as_str());
    hasher.write_u32(index.pg_oid);
    hasher.write_u8(u8::from(index.unique));
    hasher.write_u8(u8::from(index.nulls_not_distinct));
    for col in &index.key_col_li {
      hasher.write_u32(col.get());
    }
    for attr in &index.key_attr_li {
      hash_str(&mut hasher, attr.collation.as_str());
      hash_str(&mut hasher, attr.opclass.as_str());
    }
    for col in &index.include_col_li {
      hasher.write_u32(col.get());
    }
    hash_opt_bytes(&mut hasher, index.expr_raw.as_deref());
    hash_opt_bytes(&mut hasher, index.pred_raw.as_deref());
  }
  for policy in &table.policy_li {
    hasher.write_u64(policy.table_id.get());
    hash_str(&mut hasher, policy.name.as_str());
    hash_opt_str(
      &mut hasher,
      policy.using_expr.as_ref().map(LocalHipStr::as_str),
    );
    hash_opt_str(
      &mut hasher,
      policy.check_expr.as_ref().map(LocalHipStr::as_str),
    );
    hasher.write_u8(u8::from(policy.enabled));
    hasher.write_u8(u8::from(policy.permissive));
    hasher.write_u8(policy.command as u8);
    for role in &policy.role_li {
      hash_str(&mut hasher, role.as_str());
    }
    hasher.write_u8(0xFF);
  }
  for fk in &table.fk_li {
    hash_str(&mut hasher, fk.name.as_str());
    for col in &fk.col_li {
      hasher.write_u32(col.get());
    }
    hash_str(&mut hasher, fk.ref_table.as_str());
    hash_opt_str(&mut hasher, fk.ref_schema.as_ref().map(LocalHipStr::as_str));
    for name in &fk.ref_col_name_li {
      hash_str(&mut hasher, name.as_str());
    }
  }
  hasher.finish().max(1)
}

fn hash_str(hasher: &mut IHasher, text: &str) {
  hasher.write_usize(text.len());
  hasher.write(text.as_bytes());
}

fn hash_opt_str(hasher: &mut IHasher, text: Option<&str>) {
  match text {
    Some(text) => {
      hasher.write_u8(1);
      hash_str(hasher, text);
    }
    None => hasher.write_u8(0),
  }
}

fn hash_opt_u32(hasher: &mut IHasher, value: Option<u32>) {
  match value {
    Some(value) => {
      hasher.write_u8(1);
      hasher.write_u32(value);
    }
    None => hasher.write_u8(0),
  }
}

fn hash_opt_bytes(hasher: &mut IHasher, value: Option<&[u8]>) {
  match value {
    Some(value) => {
      hasher.write_u8(1);
      hasher.write_usize(value.len());
      hasher.write(value);
    }
    None => hasher.write_u8(0),
  }
}
