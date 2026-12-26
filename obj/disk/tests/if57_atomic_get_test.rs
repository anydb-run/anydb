//! IF57 acceptance suite for `DiskObjStore`: atomic `ObjData` generation consistency.

use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!("anydb-if57-disk-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn if57_disk_atomic_get_matches_meta_across_overwrite_recreate_and_same_content() {
  let dir = CleanDir(temp_root("atomic"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s1 = DiskObjStore::open(cfg.clone()).await.unwrap();
    let s2 = DiskObjStore::open(cfg).await.unwrap();
    let key = ObjKey::parse("if57/disk-key").unwrap();
    let same_bytes = vec![0x3Cu8; 300];

    for round in 0..100_u32 {
      let mode = round % 3;
      let payload_a = if mode == 2 {
        same_bytes.clone()
      } else {
        format!("disk-a-{round:03}").into_bytes()
      };
      let payload_b = if mode == 2 {
        same_bytes.clone()
      } else {
        format!("disk-b-{round:03}-extra").into_bytes()
      };

      let ma = s1
        .put(&key, &payload_a, PutCond::overwrite())
        .await
        .unwrap();
      let got_a = s2.get(&key).await.unwrap();
      assert_eq!(got_a.meta, ma);
      assert_eq!(got_a.data, payload_a);

      if mode == 1 {
        assert!(s1.delete(&key, DeleteCond::any()).await.unwrap());
        assert!(matches!(s2.get(&key).await, Err(ObjErr::NotFound)));
      }

      let mb = s1
        .put(&key, &payload_b, PutCond::overwrite())
        .await
        .unwrap();
      let got_b = s2.get(&key).await.unwrap();
      assert_eq!(got_b.meta, mb);
      assert_eq!(got_b.data, payload_b);
      assert_eq!(got_b.meta.size_byte, got_b.data.len() as u64);
      assert_eq!(
        got_b.meta.checksum,
        Checksum::compute(got_b.meta.checksum.alg, &got_b.data)
      );
      if mode == 2 {
        assert!(mb.version > ma.version);
      }
      assert_eq!(
        s2.range_read(&key, RangeSpec { off: 1, len: 5 })
          .await
          .unwrap(),
        payload_b[1..6]
      );
    }
  });
}
