//! IF57 acceptance suite for `DiskObjStore`: atomic `ObjData` generation consistency.

use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
  ReadPageReq,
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
  rt.block_on(Box::pin(async {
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
  }));
}

#[hio::test]
async fn st1_01_disk_scan_and_exact_batch_share_verified_generations() -> Result<(), Box<dyn Error>>
{
  let dir = CleanDir(temp_root("catalog"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 64,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let writer = DiskObjStore::open_dir(cfg.clone()).await?;
  let a = ObjKey::parse("catalog/a")?;
  let b = ObjKey::parse("catalog/b")?;
  let c = ObjKey::parse("catalog/c")?;
  writer.put(&a, b"old", PutCond::if_absent()).await?;
  writer.put(&b, b"removed", PutCond::if_absent()).await?;
  let last = writer.put(&c, b"tail", PutCond::if_absent()).await?;
  let current = writer.put(&a, b"new", PutCond::overwrite()).await?;
  assert!(writer.delete(&b, DeleteCond::any()).await?);
  drop(writer);
  let cold = DiskObjStore::open_dir(cfg).await?;
  let mut scan = ListPageReq::prefix("catalog/", 1);
  let first = cold.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(first.item_li.len(), 1);
  assert_eq!(first.item_li[0].meta, current);
  assert_eq!(first.item_li[0].data, b"new");
  scan.start_after = Some(first.next_cursor.ok_or("missing catalog cursor")?);
  let second = cold.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(second.item_li.len(), 1);
  assert_eq!(second.item_li[0].meta, last);
  assert_eq!(second.item_li[0].data, b"tail");
  assert!(second.next_cursor.is_none());
  let batch = cold.read_page(ReadPageReq::KeyList(&[c, b, a])).await?;
  assert_eq!(batch.item_li.len(), 2);
  assert_eq!(batch.item_li[0], second.item_li[0]);
  assert_eq!(batch.item_li[1], first.item_li[0]);
  Ok(())
}
