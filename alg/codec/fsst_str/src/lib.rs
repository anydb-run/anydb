#![no_std]

extern crate alloc;

mod compress;
mod decompress;
mod error;
mod simd;
mod table;
mod train;

pub use compress::Compressor;
pub use decompress::Decompressor;
pub use error::Error;
pub use table::{Symbol, SymbolIter};
