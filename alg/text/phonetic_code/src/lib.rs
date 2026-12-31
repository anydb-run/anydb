//! `#![no_std]` zero-dependency classical phonetic encoders aligned with
//! PostgreSQL `contrib/fuzzystrmatch`.
//!
//! Provides Soundex (`soundex`, `soundex_difference`), single Metaphone
//! (`metaphone`), Double Metaphone (`double_metaphone`), and Daitch-Mokotoff
//! Soundex (`daitch_mokotoff`).

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

mod daitch;
mod daitch_table;
mod dmetaphone;
mod dmetaphone_meta;
mod dmetaphone_rules;
mod error;
mod metaphone;
mod soundex;

pub use daitch::daitch_mokotoff;
pub use dmetaphone::double_metaphone;
pub use error::PhoneticErr;
pub use metaphone::metaphone;
pub use soundex::{soundex, soundex_difference};
