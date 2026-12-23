//! Domain key layouts for object storage and Valkey namespaces.

mod obj;
mod valkey;

pub use obj::{
  OBJ_BLOB_REF, OBJ_BUCKET_BY_ID, OBJ_BUCKET_BY_NAME, OBJ_BUCKET_CONFIG, OBJ_LIFECYCLE_EXPIRE,
  OBJ_MULTIPART_PART, OBJ_MULTIPART_SESSION, OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION,
  OBJ_PACK_BACKREF, OBJ_PACK_CATALOG, OBJ_PREFIX, OBJ_UPPER, ObjKey, ObjKeyBounds, blob_ref_key,
  bucket_by_id_key, bucket_by_name_key, bucket_config_key, bucket_object_range,
  decode_current_owner, decode_obj_key, lifecycle_expire_key, multipart_part_key,
  multipart_session_key, obj_sub_range, object_current_key, object_prefix_bounds,
  object_version_key, object_version_range, pack_backref_key, pack_catalog_key,
};
pub use valkey::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN, VALKEY_DB_HEAD_LEN, VALKEY_DEFAULT_ORG_GEN,
  VALKEY_GEN_PREFIX_LEN, VALKEY_META_END_TAG, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG,
  VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX, VALKEY_SEARCH_META_TAG, VALKEY_SPACE_ADMIN,
  VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_SUB_PREFIX_LEN, VALKEY_VERSION_END_TAG,
  VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG, ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain,
  ValkeyKeyKind, is_valkey_db_bounds, is_valkey_gen_range, is_valkey_org_bounds,
  is_valkey_version_bounds, parse_valkey_data_key, parse_valkey_db_head,
  parse_valkey_destroy_scope, validate_valkey_destroy_range, valkey_db_bounds, valkey_db_end,
  valkey_db_head, valkey_gen_end, valkey_gen_prefix, valkey_gen_range, valkey_key_domain,
  valkey_meta_end, valkey_meta_key, valkey_meta_prefix, valkey_org_bounds, valkey_org_end,
  valkey_org_prefix, valkey_sub_end, valkey_sub_key, valkey_sub_prefix, valkey_version_bounds,
  valkey_version_end, valkey_version_start,
};
