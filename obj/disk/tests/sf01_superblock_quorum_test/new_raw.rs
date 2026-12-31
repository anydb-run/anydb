//! A regular file must never be accepted as an authorized Linux device.

use std::cell::Cell;

use super::{CATALOG_DIR, CleanDir, DiskCfg, File, ObjErr, PreparedRawVolumes, fs, temp_root};

const CAPACITY: u64 = 20 * 1024 * 1024;
const CLUSTER: [u8; 16] = [7; 16];

#[hio::test]
async fn ul1_49_stop_before_mount_preserves_every_image_and_catalog() {
  let dir = CleanDir(temp_root("raw-stop"));
  fs::create_dir_all(&dir.0).unwrap();
  let pair = ["a", "b"].map(|name| {
    let image = dir.0.join(format!("{name}.img"));
    File::create(&image).unwrap().set_len(CAPACITY).unwrap();
    (dir.0.join(name), image)
  });
  for already_stopped in [true, false] {
    let targets = pair
      .iter()
      .map(|(root, image)| (DiskCfg::new(root), image.clone()));
    let prepared = PreparedRawVolumes::prepare(targets).await.unwrap();
    // Simulate shutdown either before the scan or just as it completes.
    let stopped = Cell::new(already_stopped);
    assert!(matches!(
      prepared.open_if_running(|| stopped.replace(true)).await,
      Err(ObjErr::Cancelled)
    ));
  }
  for (root, image) in pair {
    assert!(!root.exists());
    let data = fs::read(image).unwrap();
    assert_eq!(data.len() as u64, CAPACITY);
    assert!(data.iter().all(|&byte| byte == 0));
  }
}

#[hio::test]
async fn ul1_49_new_group_requires_distinct_authorizations_before_open() {
  let dir = CleanDir(temp_root("raw-approval"));
  fs::create_dir_all(&dir.0).unwrap();
  let target = |name: &str, dev, bytes| {
    (
      DiskCfg::new(dir.0.join(name)),
      dir.0.join(format!("{name}.img")),
      dev,
      bytes,
    )
  };
  let bad = |dev, bytes| target("a", dev, bytes);
  assert!(matches!(
    PreparedRawVolumes::prepare_new(CLUSTER, []).await,
    Err(ObjErr::InvalidArg(_))
  ));
  assert!(matches!(
    PreparedRawVolumes::prepare_new([0; 16], [bad(1, CAPACITY)]).await,
    Err(ObjErr::InvalidArg(_))
  ));
  for target in [bad(0, CAPACITY), bad(1, 0), bad(1, 4096)] {
    assert!(matches!(
      PreparedRawVolumes::prepare_new(CLUSTER, [target]).await,
      Err(ObjErr::InvalidArg(_))
    ));
  }
  let duplicate = [target("a", 1, CAPACITY), target("b", 1, CAPACITY)];
  assert!(matches!(
    PreparedRawVolumes::prepare_new(CLUSTER, duplicate).await,
    Err(ObjErr::InvalidArg(msg)) if msg.contains("duplicate")
  ));
  let shared_root = [target("a", 1, CAPACITY), target("a", 2, CAPACITY)];
  assert!(matches!(
    PreparedRawVolumes::prepare_new(CLUSTER, shared_root).await,
    Err(ObjErr::Backend(msg)) if msg.contains("duplicate raw group catalog")
  ));
  assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
}

#[hio::test]
async fn ul1_49_new_group_refuses_zero_regular_file_and_preserves_bound_catalog() {
  let dir = CleanDir(temp_root("raw-existing"));
  fs::create_dir_all(&dir.0).unwrap();
  let image = dir.0.join("device.img");
  let root = dir.0.join("meta");
  File::create(&image).unwrap().set_len(CAPACITY).unwrap();
  let request = || [(DiskCfg::new(&root), image.clone(), 1, CAPACITY)];
  assert!(
    PreparedRawVolumes::prepare_new(CLUSTER, request())
      .await
      .is_err()
  );
  assert!(!root.exists());
  assert!(fs::read(&image).unwrap().iter().all(|&byte| byte == 0));

  // Only the existing image entry point may initialize this fixture.
  let image_set = || [(DiskCfg::new(&root), image.clone())];
  let prepared = PreparedRawVolumes::prepare(image_set()).await.unwrap();
  let stores = prepared.open().await.unwrap();
  assert!(stores[0].formatted_here());
  let cluster = stores[0].cluster_uuid();
  let uuid = stores[0].vol_uuid();
  drop(stores);
  let binding = root.join(CATALOG_DIR).join("vol_bind.bin");
  let previous = fs::read(&binding).unwrap();
  let data = fs::read(&image).unwrap();
  assert!(matches!(
    PreparedRawVolumes::prepare_new(cluster, request()).await,
    Err(ObjErr::Backend(msg)) if msg.contains("unused metadata root")
  ));
  assert_eq!(fs::read(&binding).unwrap(), previous);
  assert!(fs::read(&image).unwrap() == data);
  let reopened = PreparedRawVolumes::prepare(image_set())
    .await
    .unwrap()
    .open()
    .await
    .unwrap();
  assert!(!reopened[0].formatted_here());
  assert_eq!(reopened[0].cluster_uuid(), cluster);
  assert_eq!(reopened[0].vol_uuid(), uuid);
}
