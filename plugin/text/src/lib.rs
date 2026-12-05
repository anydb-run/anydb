//! Built-in PostgreSQL `citext`, `unaccent` and `fuzzystrmatch` extensions.

#[cfg(feature = "citext")]
mod citext;
#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
mod datum;
#[cfg(feature = "fuzzystrmatch")]
mod fuzzystrmatch;
#[cfg(feature = "unaccent")]
mod unaccent;

#[cfg(feature = "citext")]
pub use citext::CitextPlugin;
#[cfg(feature = "fuzzystrmatch")]
pub use fuzzystrmatch::FuzzyStrMatchPlugin;
#[cfg(feature = "unaccent")]
pub use unaccent::UnaccentPlugin;
