//! NestedText serde serialization / deserialization built on [`nt_syntax`].
//!
//! NestedText leaves are strings only; numbers, booleans and enums are parsed and emitted as their string representation.
//!
//! ```
//! use std::collections::BTreeMap;
//!
//! let conf: BTreeMap<String, String> = serde_nt::from_str("a: 1\n")?;
//! let text = serde_nt::to_string(&conf)?;
//! assert_eq!(text, "a: 1\n");
//! # Ok::<(), serde_nt::Error>(())
//! ```

mod de;
mod dump;
mod error;
mod ser;

pub use de::{from_str, from_value};
pub use dump::dumps;
pub use error::{Error, Result};
pub use ser::{to_string, to_value};
