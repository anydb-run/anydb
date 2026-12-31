use super::*;

#[test]
fn pooled_reader_recycles_its_block() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/stream.bin");
  let body: Vec<u8> = (0..STREAM_LEN).map(|idx| idx as u8).collect();
  block_on_mock(&driver, write_file(&driver, path, &body)).expect("seed the file");

  let pool = Rc::new(BufPool::new());
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");
  let mut reader = FileBufReader::new(file, Rc::clone(&pool));
  let class = SizeClass::K64;
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "no block is borrowed up front"
  );

  let mut small = [0u8; 100];
  let cnt = block_on_mock(&driver, reader.read(&mut small)).expect("read one small chunk");
  assert_eq!(cnt, small.len());
  assert_eq!(small.as_slice(), &body[..small.len()]);
  assert_eq!(pool.live_block_cnt(class), 1, "the window holds one block");
  reader.release_idle();
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "an idle window returns its block"
  );
  assert_eq!(reader.pos(), small.len() as u64, "the offset is rewound");

  let mut got = Vec::with_capacity(STREAM_LEN);
  got.extend_from_slice(&small);
  let mut chunk = vec![0u8; 5000];
  loop {
    let cnt = block_on_mock(&driver, reader.read(&mut chunk)).expect("read the next chunk");
    if cnt == 0 {
      break;
    }
    got.extend_from_slice(&chunk[..cnt]);
  }
  assert_eq!(got, body, "the reader must reproduce the stored bytes");
  assert!(reader.is_eof());
  assert_eq!(reader.pos(), STREAM_LEN as u64);
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "a drained window releases its block at once"
  );
  reader.release_idle();
  block_on_mock(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_reader_reports_a_short_file() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/short.bin");
  block_on_mock(&driver, write_file(&driver, path, b"short")).expect("seed the file");
  let pool = Rc::new(BufPool::new());
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");
  let mut reader = FileBufReader::new(file, pool);
  let mut dst = [0u8; 32];
  let err = block_on_mock(&driver, reader.read_exact(&mut dst)).expect_err("the file ends early");
  assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
  assert_eq!(&dst[..5], b"short");
}

#[test]
fn pooled_writer_releases_an_empty_block() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/staged.bin");
  let body: Vec<u8> = (0..STREAM_LEN)
    .map(|idx| (idx as u8).wrapping_mul(3))
    .collect();
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K16;
  let file = open_rw(&driver, path, false);
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "no block is borrowed up front"
  );

  block_on_mock(&driver, writer.write_all(&body[..10])).expect("stage a small chunk");
  assert_eq!(
    pool.live_block_cnt(class),
    1,
    "the staged bytes hold one block"
  );
  assert_eq!(writer.buffered_len(), 10);
  for piece in body[10..].chunks(7000) {
    block_on_mock(&driver, writer.write_all(piece)).expect("stage the next piece");
  }
  block_on_mock(&driver, writer.flush()).expect("flush the staged bytes");
  assert_eq!(writer.buffered_len(), 0);
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "an empty block returns to its pool"
  );
  assert_eq!(writer.pos(), body.len() as u64);
  block_on_mock(&driver, writer.close()).expect("close the writer");

  let stored = block_on_mock(&driver, hio_fs::read(&driver, path)).expect("read the whole file");
  assert_eq!(
    stored, body,
    "the staged bytes must reach the file in order"
  );
}

#[test]
fn pooled_reader_cancels_a_fill_without_a_block() {
  let driver = new_fault_driver();
  let path = Path::new("/w/cancel_fill.bin");
  let body: Vec<u8> = (0..256).map(|idx| idx as u8).collect();
  block_on_fault(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K1;
  let file = block_on_fault(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);
  let off = reader.pos();

  // The first poll submits the read; dropping the future returns its block.
  {
    let mut fut = pin!(reader.fill_buf());
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the read is in flight"
    );
  }
  // The cancelled operation finishes on the next loop step and releases the
  // block nobody reads from any more.
  driver.inner.tick();
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "a cancelled fill returns its block"
  );
  assert_eq!(reader.pos(), off, "a cancelled fill keeps the offset");

  let mut dst = [0u8; 32];
  let cnt = block_on_fault(&driver, reader.read(&mut dst)).expect("read after the cancellation");
  assert_eq!(cnt, dst.len());
  assert_eq!(dst.as_slice(), &body[..dst.len()]);
  block_on_fault(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_reader_reports_an_empty_file() {
  let driver = new_fault_driver();
  let path = Path::new("/w/empty.bin");
  block_on_fault(&driver, write_file(&driver, path, b"")).expect("create the empty file");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K1;
  let file = block_on_fault(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);

  let window = block_on_fault(&driver, reader.fill_buf()).expect("fill from the empty file");
  assert!(window.is_empty(), "an empty file reports no byte");
  assert!(reader.is_eof());
  assert_eq!(reader.pos(), 0);
  assert_eq!(pool.live_block_cnt(class), 0, "no block is left behind");

  let mut dst = [0u8; 8];
  assert_eq!(
    block_on_fault(&driver, reader.read(&mut dst)).expect("read the empty file"),
    0
  );
  block_on_fault(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_reader_hands_out_and_consumes_a_window() {
  let driver = new_fault_driver();
  let path = Path::new("/w/window.bin");
  let body: Vec<u8> = (0..100).map(|idx| idx as u8).collect();
  block_on_fault(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K1;
  let file = block_on_fault(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);

  let window = block_on_fault(&driver, reader.fill_buf()).expect("fill the window");
  assert_eq!(window, body.as_slice());
  reader.consume(10);
  let window = block_on_fault(&driver, reader.fill_buf()).expect("refill the same window");
  assert_eq!(window, &body[10..], "an unconsumed window is kept");
  assert_eq!(pool.live_block_cnt(class), 1);
  reader.consume(body.len());
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "a drained window releases its block"
  );
  let window = block_on_fault(&driver, reader.fill_buf()).expect("fill past the end");
  assert!(window.is_empty());
  assert!(reader.is_eof());
  block_on_fault(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_reader_retries_an_interrupted_read() {
  let driver = new_fault_driver();
  let path = Path::new("/w/interrupted.bin");
  let body: Vec<u8> = (0..100).map(|idx| idx as u8).collect();
  block_on_fault(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K1;
  let file = block_on_fault(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);
  driver.read_interrupt.set(1);

  let mut dst = [0u8; 32];
  let cnt = block_on_fault(&driver, reader.read(&mut dst)).expect("read through the interruption");
  assert_eq!(cnt, dst.len());
  assert_eq!(driver.read_cnt.get(), 2, "the interrupted read is retried");
  assert_eq!(
    pool.live_block_cnt(class),
    1,
    "the retried read keeps one pooled block"
  );
  reader.release_idle();
  assert_eq!(pool.live_block_cnt(class), 0);
  block_on_fault(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_reader_trims_a_window_the_driver_left_whole() {
  let driver = new_fault_driver();
  let path = Path::new("/w/padded_len.bin");
  let body: Vec<u8> = (0..100).map(|idx| idx as u8).collect();
  block_on_fault(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K1;
  let file = block_on_fault(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);
  // The completion reports 100 bytes while the whole 1KB block stays visible, so
  // the reader must hand out the reported prefix instead of the block.
  driver.read_padded.set(1);

  let window = block_on_fault(&driver, reader.fill_buf()).expect("fill the short window");
  assert_eq!(window, body.as_slice(), "the window is the reported prefix");
  assert!(!reader.is_eof());
  reader.consume(body.len());
  let window = block_on_fault(&driver, reader.fill_buf()).expect("fill past the end");
  assert!(window.is_empty());
  assert!(reader.is_eof());
  assert_eq!(reader.pos(), body.len() as u64);
  block_on_fault(&driver, reader.close()).expect("close the reader");
}

#[test]
fn pooled_writer_releases_only_an_empty_block() {
  let driver = new_fault_driver();
  let path = Path::new("/w/writer_idle.bin");
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K16;
  let file = open_rw_fault(&driver, path, false);
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);

  writer.release_idle();
  assert_eq!(
    pool.live_block_cnt(class),
    0,
    "an idle writer holds no block"
  );
  block_on_fault(&driver, writer.write_all(b"staged")).expect("stage a small chunk");
  assert_eq!(pool.live_block_cnt(class), 1);
  writer.release_idle();
  assert_eq!(
    pool.live_block_cnt(class),
    1,
    "a block with staged bytes must stay"
  );
  assert_eq!(writer.buffered_len(), 6);
  block_on_fault(&driver, writer.flush()).expect("flush the staged bytes");
  assert_eq!(pool.live_block_cnt(class), 0, "an empty block is released");
  writer.release_idle();
  assert_eq!(pool.live_block_cnt(class), 0);
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, b"staged");
}

#[test]
fn pooled_writer_compacts_a_short_write() {
  let driver = new_fault_driver();
  let path = Path::new("/w/short_write.bin");
  let body: Vec<u8> = (0..5000).map(|idx| (idx as u8).wrapping_mul(3)).collect();
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K16;
  let file = open_rw_fault(&driver, path, false);
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);
  block_on_fault(&driver, writer.write_all(&body)).expect("stage the whole payload");

  driver.write_short.set(1000);
  block_on_fault(&driver, writer.flush()).expect("flush through the short write");
  assert_eq!(
    driver.write_cnt.get(),
    2,
    "the untouched tail is compacted and resubmitted once"
  );
  assert_eq!(writer.buffered_len(), 0);
  assert_eq!(pool.live_block_cnt(class), 0);
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, body, "the compacted tail must stay in order");
}

#[test]
fn pooled_writer_retries_an_interrupted_write() {
  let driver = new_fault_driver();
  let path = Path::new("/w/writer_interrupt.bin");
  let body: Vec<u8> = (0..5000).map(|idx| (idx as u8).wrapping_mul(5)).collect();
  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K16;
  let file = open_rw_fault(&driver, path, false);
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);
  block_on_fault(&driver, writer.write_all(&body)).expect("stage the whole payload");

  driver.write_interrupt.set(1);
  block_on_fault(&driver, writer.flush()).expect("retry the interrupted block");
  assert_eq!(
    driver.write_cnt.get(),
    2,
    "the interrupted write is retried"
  );
  assert_eq!(writer.buffered_len(), 0);
  assert_eq!(pool.live_block_cnt(class), 0);
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, body);
}
