#![no_std]
#![forbid(unsafe_code)]

/// Pre-trained zero-copy `.mcut` binary model bytes.
pub const MODEL: &[u8] = include_bytes!("../model.mcut");
