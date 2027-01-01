//! Explicit `TRUNCATE` schema-diff payload encoding and decoding.

use super::*;
use crate::model::SchemaDiffKind;

/// Magic header identifying an explicit `TRUNCATE` payload inside `SYS_SCHEMA_DIFF`.
const TRUNCATE_DIFF_MAGIC: &[u8; 4] = b"TRNC";
/// Wire format version of an encoded `TRUNCATE` diff payload.
const TRUNCATE_DIFF_VER: u8 = 1;
/// Byte length of one encoded `TRUNCATE` diff payload.
const TRUNCATE_DIFF_LEN: usize = 42;
/// Option bit indicating `TRUNCATE ... CASCADE`.
const TRUNCATE_DIFF_OPT_CASCADE: u8 = 0x01;
/// Option bit indicating `TRUNCATE ... RESTART IDENTITY`.
const TRUNCATE_DIFF_OPT_RESTART_IDENTITY: u8 = 0x02;

/// Decoded fields of an explicit `TRUNCATE` diff payload:
/// `(table_version, old_phys_table_id, new_phys_table_id, pg_oid, cascade, restart_identity)`.
pub type TruncateDiffParts = (u64, i64, i64, u32, bool, bool);

impl<B: KvStore> Catalog<B> {
  /// Encodes an explicit `TRUNCATE` operation payload for `SYS_SCHEMA_DIFF`.
  ///
  /// Storing the table identity, actual committed `table_version`, retired and
  /// replacement physical table ids, `pg_oid`, and statement options directly in
  /// the atomic schema diff ensures logical replication never guesses truncates
  /// from version numbers or out-of-band markers.
  #[must_use]
  pub fn encode_truncate_diff_payload(
    meta: &TableMeta,
    old_phys_table_id: i64,
    cascade: bool,
    restart_identity: bool,
  ) -> Vec<u8> {
    let opt = (u8::from(cascade) * TRUNCATE_DIFF_OPT_CASCADE)
      | (u8::from(restart_identity) * TRUNCATE_DIFF_OPT_RESTART_IDENTITY);
    let mut out = Vec::with_capacity(TRUNCATE_DIFF_LEN);
    out.extend_from_slice(TRUNCATE_DIFF_MAGIC);
    out.push(TRUNCATE_DIFF_VER);
    out.push(opt);
    out.extend_from_slice(&meta.table_id.get().to_be_bytes());
    out.extend_from_slice(&meta.table_version.to_be_bytes());
    out.extend_from_slice(&old_phys_table_id.to_be_bytes());
    out.extend_from_slice(&meta.phys_table_id.to_be_bytes());
    out.extend_from_slice(&meta.pg_oid.to_be_bytes());
    out
  }

  /// Decodes an explicit `TRUNCATE` operation from `diff.payload`, returning
  /// `(table_version, old_phys_table_id, new_phys_table_id, pg_oid, cascade, restart_identity)`
  /// when `diff` carries a committed physical-table truncate record.
  pub fn decode_truncate_diff(diff: &SchemaDiff) -> Result<Option<TruncateDiffParts>> {
    if diff.payload.is_empty() || !diff.payload.starts_with(TRUNCATE_DIFF_MAGIC) {
      return Ok(None);
    }
    if diff.kind != SchemaDiffKind::Alter {
      return Err(Error::CorruptValue);
    }
    let raw: &[u8; TRUNCATE_DIFF_LEN] = diff
      .payload
      .as_slice()
      .try_into()
      .map_err(|_| Error::CorruptValue)?;
    if raw[4] != TRUNCATE_DIFF_VER {
      return Err(Error::CorruptValue);
    }
    let opt = raw[5];
    if opt & !(TRUNCATE_DIFF_OPT_CASCADE | TRUNCATE_DIFF_OPT_RESTART_IDENTITY) != 0 {
      return Err(Error::CorruptValue);
    }
    let table_id = u64::from_be_bytes([
      raw[6], raw[7], raw[8], raw[9], raw[10], raw[11], raw[12], raw[13],
    ]);
    if table_id != diff.table_id.get() {
      return Err(Error::CorruptValue);
    }
    let table_version = u64::from_be_bytes([
      raw[14], raw[15], raw[16], raw[17], raw[18], raw[19], raw[20], raw[21],
    ]);
    let old_phys = i64::from_be_bytes([
      raw[22], raw[23], raw[24], raw[25], raw[26], raw[27], raw[28], raw[29],
    ]);
    let new_phys = i64::from_be_bytes([
      raw[30], raw[31], raw[32], raw[33], raw[34], raw[35], raw[36], raw[37],
    ]);
    if table_version == 0
      || old_phys < FIRST_USER_PHYS_TABLE_ID
      || new_phys < FIRST_USER_PHYS_TABLE_ID
      || old_phys == new_phys
    {
      return Err(Error::CorruptValue);
    }
    let pg_oid = u32::from_be_bytes([raw[38], raw[39], raw[40], raw[41]]);
    let cascade = opt & TRUNCATE_DIFF_OPT_CASCADE != 0;
    let restart_identity = opt & TRUNCATE_DIFF_OPT_RESTART_IDENTITY != 0;
    Ok(Some((
      table_version,
      old_phys,
      new_phys,
      pg_oid,
      cascade,
      restart_identity,
    )))
  }
}
