//! Domain key layouts for Valkey namespaces.

mod valkey;

pub use valkey::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN, VALKEY_DB_HEAD_LEN, VALKEY_DEFAULT_ORG_GEN,
  VALKEY_GEN_PREFIX_LEN, VALKEY_META_END_TAG, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG,
  VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX, VALKEY_SEARCH_META_TAG, VALKEY_SPACE_ADMIN,
  VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_SUB_PREFIX_LEN, VALKEY_VERSION_END_TAG,
  VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG, ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain,
  ValkeyKeyBuf, ValkeyKeyKind, is_valkey_db_bounds, is_valkey_gen_range, is_valkey_org_bounds,
  is_valkey_version_bounds, parse_valkey_data_key, parse_valkey_db_head,
  parse_valkey_destroy_scope, validate_valkey_destroy_range, valkey_db_bounds,
  valkey_db_bounds_stack, valkey_db_end, valkey_db_end_stack, valkey_db_head, valkey_db_head_arr,
  valkey_gen_end, valkey_gen_end_stack, valkey_gen_prefix, valkey_gen_prefix_arr, valkey_gen_range,
  valkey_gen_range_stack, valkey_key_domain, valkey_meta_end, valkey_meta_end_arr, valkey_meta_key,
  valkey_meta_prefix, valkey_meta_prefix_arr, valkey_org_bounds, valkey_org_bounds_stack,
  valkey_org_end, valkey_org_end_stack, valkey_org_prefix, valkey_org_prefix_arr, valkey_sub_end,
  valkey_sub_end_stack, valkey_sub_key, valkey_sub_prefix, valkey_sub_prefix_arr,
  valkey_version_bounds, valkey_version_bounds_stack, valkey_version_end, valkey_version_end_stack,
  valkey_version_start, valkey_version_start_arr,
};
