//! Regression checks for `R2L10_07`: pre-loaded `MailCertStore` snapshots and strict `try_with_parts`.

mod support;

use core::{
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::MailPlane;
use anydb_mail_server::{Error as MailErr, MailCertStore, MailServer, MailServerConfig};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use hio_cert_trait::CertLoader;
use support::TestNoopEmitter;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

fn temp_pem_pair(tag: &str) -> TestResult<(PathBuf, PathBuf)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let base = env::temp_dir().join(format!("anydb-r2l10-07-{tag}-{}-{nonce}", process::id()));
  fs::create_dir_all(&base)?;
  let cert_path = base.join("cert.pem");
  let key_path = base.join("key.pem");
  fs::write(&cert_path, "CERT-PEM-DATA")?;
  fs::write(&key_path, "KEY-PEM-DATA")?;
  Ok((cert_path, key_path))
}

#[test]
fn cert_store_preloads_pem_snapshot_before_async_load() -> TestResult {
  let empty = MailCertStore::new(None, None);
  assert!(block_on(empty.load(Some("mx.example")))?.is_none());
  assert_eq!(empty.load_cnt(), 0);

  let (cert_path, key_path) = temp_pem_pair("preload")?;
  let store = MailCertStore::new(
    Some(cert_path.to_string_lossy().into_owned()),
    Some(key_path.to_string_lossy().into_owned()),
  );
  // Delete source PEM files after construction: async CertLoader::load must serve the cached
  // snapshot without touching std::fs on the event-loop hot path.
  let parent = cert_path.parent().map(PathBuf::from);
  let _ = fs::remove_file(&cert_path);
  let _ = fs::remove_file(&key_path);
  if let Some(dir) = parent {
    let _ = fs::remove_dir_all(&dir);
  }

  let first = block_on(store.load(Some("mx.example")))?;
  assert!(first.is_some());
  assert_eq!(store.load_cnt(), 1);
  let second = block_on(store.load(None))?;
  assert!(second.is_some());
  assert_eq!(store.load_cnt(), 2);

  let inline = MailCertStore::from_pem("INLINE-CERT", "INLINE-KEY");
  assert!(inline.load_sync(None)?.is_some());
  assert_eq!(inline.load_cnt(), 1);

  let missing = MailCertStore::new(
    Some(String::from("/nonexistent/r2l10_07/cert.pem")),
    Some(String::from("/nonexistent/r2l10_07/key.pem")),
  );
  assert!(matches!(
    block_on(missing.load(None)),
    Err(MailErr::Config(_))
  ));
  assert_eq!(missing.load_cnt(), 0);
  Ok(())
}

#[test]
fn mail_server_try_with_parts_rejects_zero_srs_and_zero_bucket_without_panicking() -> TestResult {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let bad_srs = MailServerConfig {
    srs_secret: Some([0_u8; 32]),
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane.clone(), bad_srs, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));

  let bad_bucket = MailServerConfig {
    bucket_resource_id: Some(0),
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane, bad_bucket, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));
  Ok(())
}
