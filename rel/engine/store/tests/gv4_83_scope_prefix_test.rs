//! `GV4_83` regression tests for physical-table SSI prefixes sharing
//! `anydb_spi_rel::table_prefix` and rejecting negative table identifiers
//! without panicking.

use std::error;

use anydb_spi_rel::table_prefix;
use anydb_spi_type::TableId;
use anydb_store::{
  SSI_TAG, ssi_range_bounds, ssi_range_interval_li, ssi_table_range, ssi_write_key,
};

#[test]
fn ssi_prefixes_match_spi_rel_table_prefix() -> Result<(), Box<dyn error::Error>> {
  let phys_table_id = 4096;
  let mut expected = table_prefix(false, &[], TableId::new(4096))?;
  expected.push(SSI_TAG);
  expected.push(0x00);

  assert_eq!(ssi_table_range(phys_table_id).to_kv_bounds().0, expected);

  let write_key = ssi_write_key(phys_table_id, b"raw");
  assert!(write_key.starts_with(&expected));

  let (begin, end) = ssi_range_bounds(phys_table_id, b"", b"");
  assert_eq!(begin, expected);
  assert!(end > begin);
  Ok(())
}

#[test]
fn negative_physical_table_id_yields_empty_bounds() {
  let range = ssi_table_range(-1);
  assert_eq!(range.to_kv_bounds().0, vec![0_u8]);
  assert_eq!(range.to_kv_bounds().1, vec![0_u8]);
  assert!(!range.contains(b"t"));

  assert!(ssi_write_key(-1, b"raw").is_empty());
  assert!(ssi_range_interval_li(-1, b"", b"").is_empty());
  assert_eq!(ssi_range_bounds(-1, b"", b""), (Vec::new(), Vec::new()));
  assert_eq!(ssi_range_bounds(-1, b"a", b"b"), (Vec::new(), Vec::new()));
}
