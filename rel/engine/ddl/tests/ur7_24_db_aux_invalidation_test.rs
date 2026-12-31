//! UR7_24 regression tests for `SYS_META_DB` auxiliary key invalidation.
//!
//! `db_norm_key` (`b"M"`) and the generation fence (`b"G"`) share the row space
//! of `pg_database` but must never invalidate caches, while a corrupt key in the
//! same table has to fail closed with `InvalidationKey::All`.

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_catalog::{SYS_META_DB, db_key, db_norm_key, table_prefix_with};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_ddl::{coalesce_batch_invalidation_li, push_change_invalidation_li};
use anydb_spi_type::RowScratch;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

/// Byte offset of the `b'r'` row tag inside every catalog record key.
const ROW_TAG_INDEX: usize = PREFIX_LEN - 1;
/// Byte offset of the record tag inside a `SYS_META_DB` key.
const RECORD_TAG_INDEX: usize = PREFIX_LEN;
/// Fixed tail length of a `SYS_META_DB` auxiliary key: one tag byte plus `(org, db)`.
const AUX_TAIL_LEN: usize = 1 + ID_LEN * 2;
/// Marker byte of one permanent database generation fence.
const GENERATION_TAG: u8 = b'G';

/// Builds one `b"G"` generation fence key; its catalog builder is crate-private.
fn generation_key(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, AUX_TAIL_LEN);
  out.push(GENERATION_TAG);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out
}

/// Projects one change through the single-change entry point.
fn push_one(change: &CdcChange) -> Vec<InvalidationKey> {
  let mut row_scratch = RowScratch::new();
  let mut out_li = Vec::new();
  push_change_invalidation_li(change, &mut row_scratch, &mut out_li);
  out_li
}

/// Projects one change through the batch coalescer, keeping commit timestamps.
fn coalesce_one(change: CdcChange) -> Vec<(InvalidationKey, Tso)> {
  let mut out_li = Vec::new();
  coalesce_batch_invalidation_li(&[change], &mut out_li);
  out_li
}

/// Projects a batch through the coalescer, keeping only invalidation keys.
fn coalesce_keys(change_li: &[CdcChange]) -> Vec<InvalidationKey> {
  let mut out_li = Vec::new();
  coalesce_batch_invalidation_li(change_li, &mut out_li);
  out_li.into_iter().map(|(key, _)| key).collect()
}

/// Auxiliary `b"M"` and `b"G"` mutations never invalidate any cache.
#[test]
fn auxiliary_db_key_mutations_emit_no_invalidation() {
  for key in [db_norm_key(7, 9), generation_key(7, 9)] {
    let put = CdcChange::put(key.clone(), vec![1], Tso::ZERO, Tso::new(1));
    let delete = CdcChange::delete(key, Tso::ZERO, Tso::new(2));
    assert!(push_one(&put).is_empty());
    assert!(push_one(&delete).is_empty());
    assert!(coalesce_keys(&[put, delete]).is_empty());
  }
}

/// Mixed auxiliary PUT/DELETE batches stay silent as well.
#[test]
fn auxiliary_db_key_mixed_batch_emits_no_invalidation() {
  let batch = [
    CdcChange::put(db_norm_key(7, 9), vec![1], Tso::ZERO, Tso::new(1)),
    CdcChange::delete(generation_key(7, 9), Tso::ZERO, Tso::new(2)),
    CdcChange::delete(db_norm_key(7, 9), Tso::ZERO, Tso::new(3)),
    CdcChange::put(generation_key(7, 9), vec![1], Tso::ZERO, Tso::new(4)),
  ];
  assert!(coalesce_keys(&batch).is_empty());
}

/// Corrupt keys in the `pg_database` row space fail closed on both mutations.
#[test]
fn corrupt_db_keys_fail_closed_to_all() {
  let norm = db_norm_key(7, 9);
  let generation = generation_key(7, 9);
  let mut corrupt_li = Vec::new();
  for base in [&norm, &generation] {
    for len in [26, 11, 10, 9] {
      corrupt_li.push(base[..len].to_vec());
    }
    let mut overlong = base.to_vec();
    overlong.push(0);
    corrupt_li.push(overlong);

    let mut wrong_row_tag = base.to_vec();
    wrong_row_tag[ROW_TAG_INDEX] = b'x';
    corrupt_li.push(wrong_row_tag);

    for &tag in b"XZ" {
      let mut illegal_tag = base.to_vec();
      illegal_tag[RECORD_TAG_INDEX] = tag;
      corrupt_li.push(illegal_tag);
    }
  }

  for (idx, key) in corrupt_li.into_iter().enumerate() {
    let put = CdcChange::put(key.clone(), vec![1], Tso::ZERO, Tso::new(1));
    let delete = CdcChange::delete(key, Tso::ZERO, Tso::new(2));
    assert_eq!(push_one(&put), [InvalidationKey::All], "put case {idx}");
    assert_eq!(
      push_one(&delete),
      [InvalidationKey::All],
      "delete case {idx}"
    );
    assert_eq!(
      coalesce_one(put),
      [(InvalidationKey::All, Tso::new(1))],
      "coalesced put case {idx}"
    );
    assert_eq!(
      coalesce_one(delete),
      [(InvalidationKey::All, Tso::new(2))],
      "coalesced delete case {idx}"
    );
  }
}

/// Normal database rows keep targeted invalidations beside auxiliary keys.
#[test]
fn database_row_invalidations_survive_auxiliary_neighbours() {
  let db = InvalidationKey::Database {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(9),
  };
  let dropped = InvalidationKey::DatabaseDropped {
    org_id: OrgId::new(8),
    db_id: DatabaseId::new(10),
  };

  let db_put = CdcChange::put(db_key(7, 9), vec![1], Tso::ZERO, Tso::new(1));
  let db_delete = CdcChange::delete(db_key(8, 10), Tso::ZERO, Tso::new(4));
  assert_eq!(push_one(&db_put), [db]);
  assert_eq!(push_one(&db_delete), [dropped]);

  let batch = [
    db_put,
    CdcChange::put(db_norm_key(7, 9), vec![1], Tso::ZERO, Tso::new(2)),
    CdcChange::delete(generation_key(7, 9), Tso::ZERO, Tso::new(3)),
    db_delete,
    CdcChange::delete(db_norm_key(8, 10), Tso::ZERO, Tso::new(5)),
    CdcChange::put(generation_key(8, 10), vec![1], Tso::ZERO, Tso::new(6)),
  ];
  let mut out_li = Vec::new();
  coalesce_batch_invalidation_li(&batch, &mut out_li);
  assert_eq!(out_li, [(db, Tso::new(1)), (dropped, Tso::new(4))]);
}
