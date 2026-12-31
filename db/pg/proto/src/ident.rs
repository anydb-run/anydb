//! PostgreSQL identifier quoting.

/// Quotes one identifier unconditionally with double quotes.
///
/// Embedded double quotes are doubled so every caller shares the same
/// PostgreSQL-compatible escaping instead of keeping local copies.
#[must_use]
pub fn quote_ident(name: &str) -> String {
  anydb_base::quote_ident_always(name)
}
