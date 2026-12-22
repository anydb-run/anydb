//! O09 tests verifying explicit CRC32 vs CRC32C checksum tagging and mismatch rejection.

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  thread,
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutMode,
  StreamPutInit,
};

fn block_on<F: Future>(fut: F) -> F::Output {
  let _ = hio_exec::try_wall_clock_ms();
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => thread::yield_now(),
    }
  }
}

const STD_VEC: &[u8] = b"123456789";
const EXPECTED_CRC32: u32 = 0xcbf4_3926;
const EXPECTED_CRC32C: u32 = 0xe306_9283;

#[test]
fn standard_vectors_and_algorithm_tags() {
  let c32 = Checksum::crc32(STD_VEC);
  let c32c = Checksum::crc32c(STD_VEC);
  assert_eq!(c32.alg, ChecksumAlg::Crc32);
  assert_eq!(c32.value, EXPECTED_CRC32);
  assert_eq!(c32c.alg, ChecksumAlg::Crc32c);
  assert_eq!(c32c.value, EXPECTED_CRC32C);

  assert_eq!(ChecksumAlg::from_tag(1).unwrap(), ChecksumAlg::Crc32);
  assert_eq!(ChecksumAlg::from_tag(2).unwrap(), ChecksumAlg::Crc32c);
  for bad in [0_u8, 3, 255] {
    assert!(matches!(
      ChecksumAlg::from_tag(bad),
      Err(ObjErr::UnknownChecksumAlg { tag }) if tag == bad
    ));
  }

  assert!(c32.verify(STD_VEC).is_ok());
  assert!(c32c.verify(STD_VEC).is_ok());
  assert!(c32.verify_with_alg(ChecksumAlg::Crc32, STD_VEC).is_ok());
  assert!(c32c.verify_with_alg(ChecksumAlg::Crc32c, STD_VEC).is_ok());

  // Swapping algorithm tags must always fail.
  let swapped_32_as_32c = Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32);
  let swapped_32c_as_32 = Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32C);
  assert!(matches!(
    swapped_32_as_32c.verify(STD_VEC),
    Err(ObjErr::Corrupt {
      expected: EXPECTED_CRC32,
      actual: EXPECTED_CRC32C,
    })
  ));
  assert!(matches!(
    swapped_32c_as_32.verify(STD_VEC),
    Err(ObjErr::Corrupt {
      expected: EXPECTED_CRC32C,
      actual: EXPECTED_CRC32,
    })
  ));
  assert!(matches!(
    c32.verify_with_alg(ChecksumAlg::Crc32c, STD_VEC),
    Err(ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32c,
      actual: ChecksumAlg::Crc32,
    })
  ));
  assert!(matches!(
    c32.verify_match(c32c),
    Err(ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32,
      actual: ChecksumAlg::Crc32c,
    })
  ));
}

#[test]
fn incremental_hasher_matches_oneshot_across_splits_and_sizes() {
  for alg in [ChecksumAlg::Crc32, ChecksumAlg::Crc32c] {
    let want = Checksum::compute(alg, STD_VEC);
    for split in 0..=STD_VEC.len() {
      let mut h = ChecksumHasher::new(alg);
      h.update(&STD_VEC[..split]);
      h.update(&STD_VEC[split..]);
      assert_eq!(h.finalize_clone(), want);
      assert_eq!(h.finalize(), want);
    }

    let large: Vec<u8> = (0_usize..16_387)
      .map(|i| ((i * 73 + 11) & 0xff) as u8)
      .collect();
    let want_large = Checksum::compute(alg, &large);
    let mut h = ChecksumHasher::new(alg);
    for chunk in large.chunks(13) {
      h.update(chunk);
    }
    assert_eq!(h.finalize(), want_large);
  }
}

#[test]
fn mem_store_rejects_swapped_checksum_before_publish() {
  block_on(async {
    let store = MemObjStore::new();
    let bad_key = ObjKey::parse("vec/swapped").unwrap();
    let swapped = Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32);
    assert!(matches!(
      store
        .put_verified(&bad_key, STD_VEC, PutMode::IfAbsent, swapped)
        .await,
      Err(ObjErr::Corrupt { .. })
    ));
    assert!(matches!(store.head(&bad_key).await, Err(ObjErr::NotFound)));

    let k32c = ObjKey::parse("vec/crc32c").unwrap();
    let m32c = store
      .put_verified(&k32c, STD_VEC, PutMode::IfAbsent, Checksum::crc32c(STD_VEC))
      .await
      .unwrap();
    assert_eq!(
      m32c.checksum,
      Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
    );
    assert_eq!(store.get(&k32c).await.unwrap(), STD_VEC);

    let k32 = ObjKey::parse("vec/crc32").unwrap();
    let m32 = store
      .put_stream(
        StreamPutInit::new(k32.clone(), PutMode::IfAbsent).with_checksum_alg(ChecksumAlg::Crc32),
        {
          let mut done = false;
          move || {
            let out = if done {
              None
            } else {
              done = true;
              Some(STD_VEC.to_vec())
            };
            async move { Ok(out) }
          }
        },
      )
      .await
      .unwrap();
    assert_eq!(
      m32.checksum,
      Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32)
    );
    assert_eq!(store.get(&k32).await.unwrap(), STD_VEC);
  });
}
