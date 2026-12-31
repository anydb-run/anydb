use std::error::Error as StdError;

use anydb_base::{
  BACKUP_ROOT_FORMAT_VER, BackupManifestError, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN,
  CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ShardBackupSpan,
};

fn sample_root() -> BackupRootManifest {
  BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN,
    root_epoch: 2,
    parent_root_epoch: Some(1),
    consistent_read_ts: 2_000,
    cluster_id: 0x5151_0001,
    keyspace_id: 7,
    slot_li: vec![BackupSlotPin {
      name: String::from("repl_a"),
      confirmed_flush_lsn: 41,
      restart_lsn: 39,
    }],
    shard_li: vec![ShardBackupSpan {
      shard_id: 10,
      manifest_seq: 101,
      wal_replay_start_seq: 8,
      wal_retained_min_seq: 4,
      wal_flushed_seq: 9,
      sst_obj_li: vec![String::from("sst/0001"), String::from("sst/0003")],
    }],
    catalog: CatalogWatermark {
      next_phys_table_id: 12,
      next_phys_index_id: 13,
      next_pg_oid: 20_001,
      preserved_phys_id_li: vec![3, 7, 11],
      dict_ver: 9,
      key_ref: String::from("keys/v1"),
    },
  }
}

#[test]
fn backup_root_manifest_roundtrips_big_endian_layout() -> Result<(), Box<dyn StdError>> {
  let root = sample_root();
  let encoded = root.encode()?;
  assert_eq!(&encoded[..2], &BACKUP_ROOT_FORMAT_VER.to_be_bytes());
  let decoded = BackupRootManifest::decode(&encoded)?;
  assert_eq!(decoded, root);

  let mut full = root.clone();
  full.parent_root_epoch = None;
  full.shard_li[0].sst_obj_li = vec![String::from("sst/0001")];
  let full_encoded = full.encode()?;
  let full_decoded = BackupRootManifest::decode(&full_encoded)?;
  assert_eq!(full_decoded, full);
  assert_eq!(
    root.incremental_export_objs(Some(&full)),
    vec![String::from("sst/0003")]
  );
  Ok(())
}

#[test]
fn backup_root_manifest_rejects_out_of_range_fields() -> Result<(), Box<dyn StdError>> {
  let mut bad_ver = sample_root();
  bad_ver.format_ver = 2;
  assert_eq!(
    bad_ver.encode(),
    Err(BackupManifestError::UnsupportedVersion(2))
  );
  let mut bad_min_reader = sample_root();
  bad_min_reader.min_reader_ver = 2;
  assert_eq!(
    bad_min_reader.encode(),
    Err(BackupManifestError::InvalidMinReaderVer {
      min_reader_ver: 2,
      format_ver: 1,
    })
  );
  assert_eq!(
    BackupRootManifest::decode(&[]),
    Err(BackupManifestError::Truncated("backup root truncated"))
  );
  let root = sample_root();
  let encoded = root.encode()?;
  let mut trailing = encoded.clone();
  trailing.push(0);
  assert_eq!(
    BackupRootManifest::decode(&trailing),
    Err(BackupManifestError::TrailingBytes)
  );
  let mut future = encoded;
  future[..2].copy_from_slice(&2_u16.to_be_bytes());
  assert_eq!(
    BackupRootManifest::decode(&future),
    Err(BackupManifestError::UnsupportedVersion(2))
  );
  Ok(())
}

#[test]
fn backup_root_manifest_rejects_overlong_collections_and_strings() -> Result<(), Box<dyn StdError>>
{
  let mut overlong_slots = sample_root();
  let overlong = usize::from(u16::MAX) + 1;
  overlong_slots.slot_li = vec![BackupSlotPin::default(); overlong];
  assert_eq!(
    overlong_slots.encode(),
    Err(BackupManifestError::EntryCountOverflow(
      "backup root slot list"
    ))
  );
  let mut overlong_key = sample_root();
  overlong_key.catalog.key_ref = "k".repeat(overlong);
  assert_eq!(
    overlong_key.encode(),
    Err(BackupManifestError::StringLenOverflow(
      "backup root key reference"
    ))
  );
  Ok(())
}
