//! Pure Rust Apache Fory Xlang typed codec with adaptive compression frames.
//!
//! [`ForyEncode`], [`ForyDecode`] and [`ForyTypeDef`] implement the
//! self-describing wire format used for cross-language payloads.
//! [`EncodeContext`] and [`DecodeContext`] drive one stream, while [`TypeDef`]
//! and [`FieldDef`] describe the struct layout. [`Frame`] handles optional LZ4
//! compression with a CRC32 trailer.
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
mod schema;
pub mod type_id;
mod wire;

pub use codec::{DecodeContext, EncodeContext, ForyDecode, ForyEncode, ForyTypeDef};
pub use error::{Error, Result};
pub use frame::{Frame, FrameBody};
pub use ident::to_snake_case;
pub use schema::{FieldDef, FieldSortKey, ForyType, TypeDef};
