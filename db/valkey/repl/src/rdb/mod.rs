//! Standard Valkey RDB v10/v11 and Valkey 9 (80/81) snapshot framing.

mod body;
mod crc64;
mod decode;
mod dump;
mod item;
mod listpack;
mod lzf;
mod model;
mod str_codec;

mod write;
mod write_stream;

pub use crc64::{Crc64, crc64};
pub use decode::{
  DEFAULT_RDB_BUFFER_BYTES, DEFAULT_RDB_ELEMENT_CNT, DEFAULT_RDB_STRING_BYTES, RdbAux, RdbDecoder,
  RdbEntry, RdbItem, RdbLimit, RdbParser, RdbResize, decode_snapshot,
};
pub use dump::{
  DUMP_CHECKSUM_LEN, DUMP_VERSION, DUMP_VERSION_LEN, DumpError, VerifiedDumpPayload,
  decode_dump_value, encode_dump_value, seal_dump, verify_dump_trailer,
};
pub use listpack::{StreamEntryPart, decode_stream_listpack};
pub use model::{
  FieldPair, HashField, PathHashPath, SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup,
  StreamId, StreamListpack, StreamPending, StreamRecord, ZSetItem,
};
pub use str_codec::read_rdb_string_exact;
pub use write::{
  EXPIRY_NONE, INTSET_HEAD_LEN, LISTPACK_HEAD_LEN, RDB_CHECKSUM_LEN, RDB_MAGIC_LEN, RDB_OPCODE_AUX,
  RDB_OPCODE_EOF, RDB_OPCODE_EXPIRETIME, RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_FREQ,
  RDB_OPCODE_FUNCTION2, RDB_OPCODE_IDLE, RDB_OPCODE_MODULE_AUX, RDB_OPCODE_RESIZEDB,
  RDB_OPCODE_SELECTDB, RDB_OPCODE_SLOT_INFO, RDB_OPCODE_UPDATE, RDB_TYPE_HASH, RDB_TYPE_HASH_2,
  RDB_TYPE_HASH_LISTPACK, RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_PATH_HASH,
  RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK, RDB_TYPE_STREAM_LISTPACKS_2,
  RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2, RDB_TYPE_ZSET_LISTPACK,
  RdbVersion, RdbWriter, write_rdb_len,
};
pub use write_stream::{encode_snapshot, encode_snapshot_single_db_stream, encode_snapshot_stream};
