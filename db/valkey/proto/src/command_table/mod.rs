//! Static metadata for the full Valkey 9.2.1 command catalogue.
//!
//! [`COMMAND_SPEC_TABLE`] is a compile-time sorted slice generated from the
//! upstream `commands/*.json` files by `tool/command_table_gen.js`. Names are
//! normalized to uppercase, and a container subcommand is keyed as
//! `CONTAINER|SUBCOMMAND`, so both lookups below are a zero-allocation binary
//! search over read-only memory.

use core::cmp::Ordering;

mod data;
mod spec;

pub use data::COMMAND_SPEC_TABLE;
pub use spec::{
  AclCatFlags, ChannelFlags, ChannelSpec, CmdFlags, CommandSpec, DbIdArgs, KeyBeginSearch, KeyFind,
  KeySpec, KeySpecFlags,
};

/// Looks up a command by its normalized name.
///
/// The comparison is ASCII case-insensitive, so `get`, `GET` and `Get` resolve
/// to the same entry. A container subcommand must be queried as
/// `CONTAINER|SUBCOMMAND`; use [`command_spec_sub`] when the two parts arrive as
/// separate arguments.
#[must_use]
pub fn command_spec(name: &[u8]) -> Option<&'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .binary_search_by(|spec| cmp_name(spec.name, name))
    .ok()
    .map(|idx| &COMMAND_SPEC_TABLE[idx])
}

/// Looks up a container subcommand from its container and subcommand names.
///
/// `command_spec_sub(b"acl", b"help")` and `command_spec(b"ACL|HELP")` return
/// the same entry.
#[must_use]
pub fn command_spec_sub(container: &[u8], sub: &[u8]) -> Option<&'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .binary_search_by(|spec| cmp_sub_name(spec.name, container, sub))
    .ok()
    .map(|idx| &COMMAND_SPEC_TABLE[idx])
}

/// ASCII case-insensitive lexicographic comparison of two command names.
fn cmp_name(left: &[u8], right: &[u8]) -> Ordering {
  let shared = left.len().min(right.len());
  for idx in 0..shared {
    let ord = cmp_byte_ci(left[idx], right[idx]);
    if ord != Ordering::Equal {
      return ord;
    }
  }
  left.len().cmp(&right.len())
}

/// Compares a stored `CONTAINER|SUBCOMMAND` name against the two query parts.
fn cmp_sub_name(table_name: &[u8], container: &[u8], sub: &[u8]) -> Ordering {
  let mut idx = 0;
  for &byte in container {
    let Some(&raw) = table_name.get(idx) else {
      return Ordering::Less;
    };
    let ord = cmp_byte_ci(raw, byte);
    if ord != Ordering::Equal {
      return ord;
    }
    idx += 1;
  }
  let Some(&raw) = table_name.get(idx) else {
    return Ordering::Less;
  };
  let ord = cmp_byte_ci(raw, b'|');
  if ord != Ordering::Equal {
    return ord;
  }
  idx += 1;
  for &byte in sub {
    let Some(&raw) = table_name.get(idx) else {
      return Ordering::Less;
    };
    let ord = cmp_byte_ci(raw, byte);
    if ord != Ordering::Equal {
      return ord;
    }
    idx += 1;
  }
  table_name.len().cmp(&idx)
}

/// Compares two bytes after folding ASCII letters to uppercase.
#[inline]
fn cmp_byte_ci(left: u8, right: u8) -> Ordering {
  left.to_ascii_uppercase().cmp(&right.to_ascii_uppercase())
}
