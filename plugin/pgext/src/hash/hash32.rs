// DON'T EDIT , GEN BY tool/gen.js

use pgrx::PostgresType;

define_hash_type!(
  ty = Hash32,
  core = anydb_hash::Hash32,
  bytes = 32,
  sql = "hash32",
  type_sql = "\nCREATE TYPE hash32;\nCREATE FUNCTION hash32_in(cstring) RETURNS hash32 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash32_in_wrapper';\nCREATE FUNCTION hash32_out(hash32) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash32_out_wrapper';\nCREATE FUNCTION hash32_recv(internal) RETURNS hash32 IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash32_recv_wrapper';\nCREATE FUNCTION hash32_send(hash32) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'hash32_send_wrapper';\nCREATE TYPE hash32 (\n  INPUT = hash32_in,\n  OUTPUT = hash32_out,\n  RECEIVE = hash32_recv,\n  SEND = hash32_send,\n  INTERNALLENGTH = 32,\n  ALIGNMENT = char,\n  STORAGE = plain,\n  CATEGORY = 'U'\n);\n",
  recv = hash32_recv,
  send = hash32_send,
  lt = hash32_lt,
  le = hash32_le,
  eq = hash32_eq,
  ne = hash32_ne,
  ge = hash32_ge,
  gt = hash32_gt,
  cmp = hash32_cmp,
  smaller = hash32_smaller,
  larger = hash32_larger,
  hash = hash32_hash,
  hash_ext = hash32_hash_extended,
  octet_len = hash32_octet_length,
  length = hash32_length,
  from_bytea = bytea_to_hash32,
  to_bytea = hash32_to_bytea,
);
