// DON'T EDIT , GEN BY tool/gen.js

use pgrx::PostgresType;

define_hash_type!(
  ty = Hash16,
  core = anydb_hash::Hash16,
  bytes = 16,
  sql = "hash16",
  type_sql = "\nCREATE TYPE hash16;\nCREATE FUNCTION hash16_in(cstring) RETURNS hash16 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash16_in_wrapper';\nCREATE FUNCTION hash16_out(hash16) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash16_out_wrapper';\nCREATE FUNCTION hash16_recv(internal) RETURNS hash16 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash16_recv_wrapper';\nCREATE FUNCTION hash16_send(hash16) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash16_send_wrapper';\nCREATE TYPE hash16 (\n  INPUT = hash16_in,\n  OUTPUT = hash16_out,\n  RECEIVE = hash16_recv,\n  SEND = hash16_send,\n  INTERNALLENGTH = 16,\n  ALIGNMENT = char,\n  STORAGE = plain,\n  CATEGORY = 'U'\n);\n",
  recv = hash16_recv,
  send = hash16_send,
  lt = hash16_lt,
  le = hash16_le,
  eq = hash16_eq,
  ne = hash16_ne,
  ge = hash16_ge,
  gt = hash16_gt,
  cmp = hash16_cmp,
  smaller = hash16_smaller,
  larger = hash16_larger,
  hash = hash16_hash,
  hash_ext = hash16_hash_extended,
  octet_len = hash16_octet_length,
  length = hash16_length,
  from_bytea = bytea_to_hash16,
  to_bytea = hash16_to_bytea,
);

define_hash_uuid_cast!(Hash16, uuid_to_hash16, hash16_to_uuid);
