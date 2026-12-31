//! Regression tests for LR2_38 D11: `RawBlockVol` pool recovery after async cancellation.

use core::{
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::vol::RawBlockVol;
use anydb_spi_obj::VolStore;
use hio::{Runtime, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

const POOL_SLOT_CNT: usize = 4;
const POOL_SLOT_BYTES: usize = 64 * 1024;
const SHORT_IO_BYTES: usize = 16 * 1024;
const LARGE_IO_BYTES: usize = 128 * 1024;
const IMG_BYTES: u64 = 512 * 1024;
const CANCEL_ROUNDS: usize = 8;
const CONCURRENT_OPS: usize = 6;

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-38-d11-{tag}-{}-{nanos}", process::id()))
}

fn create_image(tag: &str) -> Result<(CleanDir, PathBuf), Box<dyn Error>> {
  let dir = CleanDir(temp_root(tag));
  fs::create_dir_all(&dir.0)?;
  let img_path = dir.0.join("raw0");
  let file = OpenOptions::new()
    .create(true)
    .read(true)
    .write(true)
    .truncate(true)
    .open(&img_path)?;
  file.set_len(IMG_BYTES)?;
  Ok((dir, img_path))
}

async fn yield_rounds() {
  for _ in 0..8 {
    yield_now().await;
  }
}

#[test]
fn raw_block_vol_recovers_read_pool_after_cancels_without_short_buf_poison() -> TestResult {
  let (_dir, img_path) = create_image("read-cancel")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let vol = RawBlockVol::open(&img_path).await?;
    assert_eq!(vol.read_pool_len(), POOL_SLOT_CNT);
    let seed = vec![0x5a_u8; POOL_SLOT_BYTES];
    assert_eq!(vol.write_at(0, &seed).await?, POOL_SLOT_BYTES);
    assert_eq!(vol.write_pool_len(), POOL_SLOT_CNT);

    // Cancel 8 sequential short reads mid-flight; pool drains to 0 during cancellation.
    let mut short_buf = vec![0_u8; SHORT_IO_BYTES];
    for _ in 0..CANCEL_ROUNDS {
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      let mut fut = pin!(vol.read_at(0, &mut short_buf));
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    yield_rounds().await;
    assert_eq!(vol.read_pool_len(), 0);
    assert!(vol.io_stats().pool_miss_alloc_cnt >= (CANCEL_ROUNDS - POOL_SLOT_CNT) as u64);

    // A completing short read must refill the pool with a full 64 KiB slot.
    assert_eq!(vol.read_at(0, &mut short_buf).await?, SHORT_IO_BYTES);
    assert_eq!(short_buf, &seed[..SHORT_IO_BYTES]);
    assert_eq!(vol.read_pool_len(), 1);

    // Oversized read (> 64 KiB) must not enter the pool when slots are free.
    let mut large_buf = vec![0_u8; LARGE_IO_BYTES];
    let miss_before_large = vol.io_stats().pool_miss_alloc_cnt;
    assert_eq!(vol.read_at(0, &mut large_buf).await?, LARGE_IO_BYTES);
    assert_eq!(vol.io_stats().pool_miss_alloc_cnt, miss_before_large + 1);
    assert_eq!(vol.read_pool_len(), 1);

    // A subsequent 64 KiB read must hit the refilled slot with zero additional miss.
    let mut full_buf = vec![0_u8; POOL_SLOT_BYTES];
    let miss_before_full = vol.io_stats().pool_miss_alloc_cnt;
    assert_eq!(vol.read_at(0, &mut full_buf).await?, POOL_SLOT_BYTES);
    assert_eq!(full_buf, seed);
    assert_eq!(vol.io_stats().pool_miss_alloc_cnt, miss_before_full);
    assert_eq!(vol.read_pool_len(), 1);

    // 6 concurrent completing reads refill the pool back to capacity without exceeding it.
    let mut bufs = vec![vec![0_u8; SHORT_IO_BYTES]; CONCURRENT_OPS];
    let mut futs: Vec<_> = bufs
      .iter_mut()
      .enumerate()
      .map(|(idx, buf)| Box::pin(vol.read_at((idx * POOL_SLOT_BYTES) as u64, buf)))
      .collect();
    {
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      for fut in &mut futs {
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      }
      assert_eq!(vol.read_pool_len(), 0);
    }
    for fut in futs {
      assert_eq!(fut.await?, SHORT_IO_BYTES);
    }
    assert_eq!(vol.read_pool_len(), POOL_SLOT_CNT);
    assert_eq!(vol.write_pool_len(), POOL_SLOT_CNT);
    Ok(())
  }))
}

#[test]
fn raw_block_vol_recovers_write_pool_after_cancels_without_short_buf_poison() -> TestResult {
  let (_dir, img_path) = create_image("write-cancel")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let vol = RawBlockVol::open(&img_path).await?;
    assert_eq!(vol.write_pool_len(), POOL_SLOT_CNT);

    let short_payload = vec![0x3c_u8; SHORT_IO_BYTES];
    for idx in 0..CANCEL_ROUNDS {
      let off = ((idx % 4) * POOL_SLOT_BYTES) as u64;
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      let mut fut = pin!(vol.write_at(off, &short_payload));
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    yield_rounds().await;
    assert_eq!(vol.write_pool_len(), 0);

    // Completing short write refills one full 64 KiB slot.
    assert_eq!(vol.write_at(0, &short_payload).await?, SHORT_IO_BYTES);
    assert_eq!(vol.write_pool_len(), 1);

    // Subsequent 64 KiB write reuses the refilled slot with zero miss.
    let full_payload = vec![0xa7_u8; POOL_SLOT_BYTES];
    let miss_before_full = vol.io_stats().pool_miss_alloc_cnt;
    assert_eq!(vol.write_at(0, &full_payload).await?, POOL_SLOT_BYTES);
    assert_eq!(vol.io_stats().pool_miss_alloc_cnt, miss_before_full);
    assert_eq!(vol.write_pool_len(), 1);

    // Oversized write (> 64 KiB) must not enter the pool when slots are free.
    let large_payload = vec![0x19_u8; LARGE_IO_BYTES];
    let miss_before_large = vol.io_stats().pool_miss_alloc_cnt;
    assert_eq!(
      vol.write_at(POOL_SLOT_BYTES as u64, &large_payload).await?,
      LARGE_IO_BYTES
    );
    assert_eq!(vol.io_stats().pool_miss_alloc_cnt, miss_before_large + 1);
    assert_eq!(vol.write_pool_len(), 1);

    // 6 concurrent completing writes restore the pool to capacity limit (4).
    let payloads: Vec<Vec<u8>> = (0..CONCURRENT_OPS)
      .map(|idx| vec![0x40_u8.wrapping_add(idx as u8); SHORT_IO_BYTES])
      .collect();
    let mut futs: Vec<_> = payloads
      .iter()
      .enumerate()
      .map(|(idx, data)| Box::pin(vol.write_at((idx * POOL_SLOT_BYTES) as u64, data)))
      .collect();
    {
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      for fut in &mut futs {
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      }
      assert_eq!(vol.write_pool_len(), 0);
    }
    for fut in futs {
      assert_eq!(fut.await?, SHORT_IO_BYTES);
    }
    assert_eq!(vol.write_pool_len(), POOL_SLOT_CNT);
    assert_eq!(vol.read_pool_len(), POOL_SLOT_CNT);

    // Verify concurrent writes persisted cleanly.
    let mut check = vec![0_u8; SHORT_IO_BYTES];
    for (idx, expected) in payloads.iter().enumerate() {
      assert_eq!(
        vol
          .read_at((idx * POOL_SLOT_BYTES) as u64, &mut check)
          .await?,
        SHORT_IO_BYTES
      );
      assert_eq!(&check, expected);
    }
    Ok(())
  }))
}
