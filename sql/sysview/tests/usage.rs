//! Billing arithmetic helpers.

use anydb_sysview::usage::{carried_byte_sec, pg_size_pretty};

#[test]
fn carry_forward_multiplies_idle_size() {
  assert_eq!(carried_byte_sec(1_000, 10, 1_000, 1_060), 60_010);
}

#[test]
fn size_pretty_unit_li() {
  assert_eq!(pg_size_pretty(512), "512 bytes");
  assert_eq!(pg_size_pretty(10_240), "10 kB");
  assert_eq!(pg_size_pretty(10 * 1024 * 1024), "10 MB");
}
