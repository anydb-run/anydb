//! MariaDB 13 / MySQL 4.1+ wire protocol codec.
//!
//! The crate is a pure byte and slice codec: it never performs IO and has no
//! runtime or cryptographic dependency. It owns physical framing
//! ([`PacketHeader`], [`PacketSplitter`], [`PacketAssembler`]), the handshake
//! packets ([`HandshakeV10`], [`HandshakeResponse41`], [`SslRequest`]), client
//! commands ([`Command`]), result frames ([`OkPacket`], [`ErrPacket`],
//! [`EofPacket`]) and result set metadata and rows ([`ColumnDefinition41`],
//! [`TextRow`], [`BinaryRow`]).
//!
//! Authentication helpers implement `mysql_native_password`,
//! `caching_sha2_password` and MariaDB `client_ed25519` over the audited
//! `sha1`, `sha2` and `ed25519-dalek` crates, so a session can verify a stored
//! [`anydb_base::AuthCredential`] without a private cryptographic code base.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod auth;
pub mod binlog;
pub mod buf;
mod capability;
mod column;
mod command;
mod error;
mod handshake;
mod packet;
mod result;
mod row;
mod stmt;
mod type_code;
mod value;

use anydb_base::EngineKind;
pub use auth::{
  AUTH_CACHING_SHA2_PASSWORD, AUTH_CLIENT_ED25519, AUTH_MYSQL_NATIVE_PASSWORD, AuthPlugin,
  CACHING_SHA2_SCRAMBLE_LEN, CACHING_SHA2_TOKEN_LEN, ED25519_SCRAMBLE_LEN, ED25519_SIGNATURE_LEN,
  NATIVE_SCRAMBLE_LEN, caching_sha2_password, mysql_native_password, sha1_digest, sha256_digest,
  sha512_digest, verify_caching_sha2_password, verify_client_ed25519, verify_credential,
  verify_native_password,
};
pub use binlog::{
  BinlogDecoder, BinlogEvent, CHECKSUM_LEN, ChecksumAlg, ColumnMeta, DELETE_ROWS_EVENT_V2,
  EVENT_HEADER_LEN, EventBody, EventHeader, FORMAT_DESCRIPTION_EVENT, FormatDescriptionEvent,
  GTID_EVENT, GTID_LIST_EVENT, GtidEvent, GtidItem, GtidListEvent, HEARTBEAT_LOG_EVENT,
  HEARTBEAT_LOG_EVENT_V2, HeartbeatEvent, HeartbeatV2Event, QueryEvent, ROTATE_EVENT,
  ROTATE_HEADER_LEN, RotateEvent, RowChange, RowImage, RowValue, RowsEvent, RowsKind,
  TABLE_MAP_EVENT, TableMapEvent, UPDATE_ROWS_EVENT_V2, UnknownEvent, WRITE_ROWS_EVENT_V2,
  XID_EVENT,
};
pub use capability::{
  CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_FOUND_ROWS,
  CLIENT_LOCAL_FILES, CLIENT_LONG_PASSWORD, CLIENT_MULTI_RESULTS, CLIENT_MULTI_STATEMENTS,
  CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41,
  CLIENT_PS_MULTI_RESULTS, CLIENT_SECURE_CONNECTION, CLIENT_SESSION_TRACK, CLIENT_SSL,
  CLIENT_TRANSACTIONS, ClientCapability, SERVER_STATUS_AUTOCOMMIT, SERVER_STATUS_CURSOR_EXISTS,
  SERVER_STATUS_DB_DROPPED, SERVER_STATUS_IN_TRANS, SERVER_STATUS_IN_TRANS_READONLY,
  SERVER_STATUS_LAST_ROW_SENT, SERVER_STATUS_METADATA_CHANGED, SERVER_STATUS_MORE_RESULTS_EXISTS,
  SERVER_STATUS_NO_BACKSLASH_ESCAPE, SERVER_STATUS_NO_INDEX_USED, SERVER_STATUS_PS_OUT_PARAMS,
  SERVER_STATUS_QUERY_WAS_SLOW, SERVER_STATUS_SESSION_STATE_CHANGED,
};
pub use column::{
  COLUMN_DEFINITION_NEXT_LENGTH, COLUMN_FLAG_AUTO_INCREMENT, COLUMN_FLAG_BINARY, COLUMN_FLAG_BLOB,
  COLUMN_FLAG_ENUM, COLUMN_FLAG_MULTIPLE_KEY, COLUMN_FLAG_NO_DEFAULT_VALUE, COLUMN_FLAG_NOT_NULL,
  COLUMN_FLAG_NUM, COLUMN_FLAG_ON_UPDATE_NOW, COLUMN_FLAG_PRIMARY_KEY, COLUMN_FLAG_SET,
  COLUMN_FLAG_TIMESTAMP, COLUMN_FLAG_UNIQUE_KEY, COLUMN_FLAG_UNSIGNED, COLUMN_FLAG_ZEROFILL,
  ColumnDefinition41, text_column, typed_column,
};
pub use command::{
  BinlogDump, COM_BINLOG_DUMP, COM_FIELD_LIST, COM_INIT_DB, COM_PING, COM_QUERY, COM_QUIT,
  COM_REGISTER_SLAVE, COM_RESET_CONNECTION, COM_STMT_CLOSE, COM_STMT_EXECUTE, COM_STMT_FETCH,
  COM_STMT_PREPARE, COM_STMT_RESET, COM_UNIMPLEMENTED, Command, FieldList, RegisterSlave,
  StmtFetch,
};
pub use error::{Error, Result};
pub use handshake::{
  DEFAULT_CHARACTER_SET, DEFAULT_MAX_PACKET_SIZE, HandshakeResponse41, HandshakeV10,
  MAX_SCRAMBLE_LEN, SERVER_CAPABILITY, SERVER_VERSION, SSL_REQUEST_LEN, SslRequest,
};
pub use packet::{
  HEADER_LEN, MAX_MESSAGE_LEN, MAX_PAYLOAD_LEN, PacketAssembler, PacketFrame, PacketHeader,
  PacketSplitter, validate_payload_len,
};
pub use result::{
  DEPRECATE_EOF_INFO, DEPRECATE_EOF_MIN_LEN, EOF_HEADER, ER_UNKNOWN_ERROR, ERR_HEADER, EofPacket,
  ErrPacket, OK_HEADER, OkPacket, SQLSTATE_GENERAL_ERROR, UNKNOWN_ERROR_MESSAGE, is_eof_packet,
};
pub use row::{
  BinaryRow, BinaryValueIter, TextRow, TextValueIter, encode_binary_row, encode_text_row,
};
pub use stmt::{
  CURSOR_TYPE_FOR_UPDATE, CURSOR_TYPE_NO_CURSOR, CURSOR_TYPE_READ_ONLY, CURSOR_TYPE_SCROLLABLE,
  StmtExecute, StmtParamIter, write_stmt_execute,
};
pub use type_code::{
  MYSQL_TYPE_BIT, MYSQL_TYPE_BLOB, MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DECIMAL,
  MYSQL_TYPE_DOUBLE, MYSQL_TYPE_ENUM, MYSQL_TYPE_FLOAT, MYSQL_TYPE_GEOMETRY, MYSQL_TYPE_INT24,
  MYSQL_TYPE_JSON, MYSQL_TYPE_LONG, MYSQL_TYPE_LONG_BLOB, MYSQL_TYPE_LONGLONG,
  MYSQL_TYPE_MEDIUM_BLOB, MYSQL_TYPE_NEWDATE, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_NULL,
  MYSQL_TYPE_SET, MYSQL_TYPE_SHORT, MYSQL_TYPE_STRING, MYSQL_TYPE_TIME, MYSQL_TYPE_TIMESTAMP,
  MYSQL_TYPE_TINY, MYSQL_TYPE_TINY_BLOB, MYSQL_TYPE_VAR_STRING, MYSQL_TYPE_VARCHAR,
  MYSQL_TYPE_YEAR, PARAM_UNSIGNED, is_integer_type, is_string_type, is_temporal_type,
  param_is_unsigned,
};
pub use value::{BinaryDate, BinaryDateTime, BinaryTime, BinaryValue};

/// Engine discriminant served by this protocol.
pub const ENGINE: EngineKind = EngineKind::MariaDb;

/// Protocol version advertised in the initial handshake.
pub const PROTOCOL_VERSION: u8 = 10;

/// Default listener port of the MariaDB engine.
pub const DEFAULT_PORT: u16 = ENGINE.default_port();

/// First four bytes of every v4 binlog event.
pub const BINLOG_MAGIC: [u8; 4] = [0xfe, 0x62, 0x69, 0x6e];
