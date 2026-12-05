//! Pure Rust Apache Fory Xlang codec with Tag-ID column pruning, shared table
//! TypeDefs, shard splitting and adaptive compression.
//!
//! [`ForyEncode`], [`ForyDecode`] and [`ForyTypeDef`] implement the
//! self-describing wire format used for cross-language payloads. [`TableCodec`]
//! adds a catalog-bound row mode that shares the TypeDef graph out of band and
//! skips unselected columns without allocating values for them. [`SplitHelper`]
//! and [`Frame`] handle values above the KV single-value limit and optional LZ4
//! compression.
//!
//! Every public item is reachable from the crate root. Wire type ids stay in
//! the [`type_id`] module.

mod codec;
mod decimal;
mod error;
mod frame;
mod hash;
mod ident;
mod meta;
mod row;
mod schema;
mod split;
pub mod type_id;
mod wire;

pub use codec::{DecodeContext, EncodeContext, ForyDecode, ForyEncode, ForyTypeDef};
pub use error::{Error, Result};
pub use frame::{
  COMPRESS_MIN, FRAME_HEADER_LEN, FRAME_MAGIC, FRAME_RAW_MAX, FRAME_VERSION, Frame, FrameBody,
  FrameCodec,
};
pub use ident::to_snake_case;
pub use meta::{MetaRead, MetaWrite, TypeCatalog, WireInfo};
pub use row::{
  DecodeSpec, Projection, TableCodec, decode_payload, decode_shared, encode_payload, encode_shared,
};
pub use schema::{FieldDef, FieldSortKey, FieldType, ForyType, TypeDef};
pub use split::{
  SPLIT_RECORD_SIZE, SPLIT_VALUE_MAX, START_SPLIT_SUFFIX, SplitConfig, SplitHelper, SplitJoiner,
  SplitPart, SplitRecord, UNSPLIT_SUFFIX, VERSION_SUFFIX,
};
pub use wire::Reader;
