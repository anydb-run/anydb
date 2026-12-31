use super::*;

#[test]
fn direct_writer_reports_a_lost_stage() {
  let (driver, _wake) = new_driver();
  driver.set_direct_io(true);
  let path = Path::new("/w/lost_sector.bin");
  let file = open_rw(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);

  // One full sector is staged, so the first poll submits the sector write; the
  // block belongs to the transfer once that future is dropped.
  let sector = vec![FILL_A; io_align()];
  {
    let mut fut = pin!(writer.write(&sector));
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the sector write is in flight"
    );
  }

  let err = block_on_mock(&driver, writer.write(&[FILL_B; 1]))
    .expect_err("the staging sector left with the cancelled transfer");
  assert_eq!(err.kind(), ErrorKind::InvalidData);
  block_on_mock(&driver, writer.close()).expect_err("closing cannot flush a lost sector");
}

#[test]
fn direct_writer_flush_retries_a_failed_sector_write() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/flush_retry.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.exact_len(true);

  // The sector fills and the device refuses the first write.
  driver.write_fault.set(1);
  let sector = vec![FILL_A; io_align()];
  let err =
    block_on_fault(&driver, writer.write(&sector)).expect_err("the injected sector write fails");
  assert_eq!(err.kind(), ErrorKind::Other);
  assert_eq!(
    writer.buffered_len(),
    sector.len(),
    "the refused sector stays staged"
  );
  assert_eq!(driver.write_cnt.get(), 1);

  // A retried flush writes that sector once and leaves nothing staged.
  block_on_fault(&driver, writer.flush()).expect("retry the refused sector");
  assert_eq!(
    writer.buffered_len(),
    0,
    "the flushed sector is no longer staged"
  );
  assert_eq!(
    driver.write_cnt.get(),
    2,
    "the sector is written exactly once"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");
  assert_eq!(
    driver.write_cnt.get(),
    2,
    "a later flush must not write again"
  );

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, sector);
}

#[test]
fn direct_writer_retries_a_full_sector_without_a_read() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/rmw_retry.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);

  driver.write_fault.set(1);
  block_on_fault(&driver, writer.write(&vec![FILL_A; io_align()]))
    .expect_err("the injected sector write fails");
  assert_eq!(
    driver.read_cnt.get(),
    0,
    "staging a full sector reads nothing"
  );
  block_on_fault(&driver, writer.flush()).expect("retry the refused sector");
  assert_eq!(
    driver.read_cnt.get(),
    0,
    "retrying a full sector must not read the stored one"
  );
  assert_eq!(writer.buffered_len(), 0);
  block_on_fault(&driver, writer.close()).expect("close the writer");
}

#[test]
fn direct_writer_read_modify_write_reports_a_lost_stage() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/rmw_lost.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage a short tail");

  // The first poll submits the stored read, the tick completes it, and the next
  // poll submits the sector write, which now owns the staging buffer.
  {
    let mut fut = pin!(writer.flush());
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the stored read is in flight"
    );
    driver.inner.tick();
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the sector write is in flight"
    );
  }
  let read_before = driver.read_cnt.get();
  assert_eq!(read_before, 1, "the stored read completed once");
  assert_eq!(writer.buffered_len(), CHUNK_A, "the tail stays staged");

  let err = block_on_fault(&driver, writer.flush())
    .expect_err("the staging sector left with the cancelled transfer");
  assert_eq!(err.kind(), ErrorKind::InvalidData);
  assert_eq!(
    driver.read_cnt.get(),
    read_before,
    "a lost stage must be reported before the stored sector is read again"
  );
  block_on_fault(&driver, writer.close()).expect_err("closing cannot flush a lost sector");
}

#[test]
fn direct_writer_retries_an_interrupted_sector_write() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/write_interrupt.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  driver.write_interrupt.set(1);

  let sector = vec![FILL_A; io_align()];
  block_on_fault(&driver, writer.write(&sector)).expect("retry the interrupted sector");
  assert_eq!(
    driver.write_cnt.get(),
    2,
    "the interrupted write is retried"
  );
  assert_eq!(writer.buffered_len(), 0);
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, sector);
}

#[test]
fn direct_writer_flush_retries_a_failed_partial_write() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/partial_retry.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage a short tail");

  driver.write_fault.set(1);
  block_on_fault(&driver, writer.flush()).expect_err("the injected sector write fails");
  assert_eq!(writer.buffered_len(), CHUNK_A, "the tail stays staged");
  assert_eq!(driver.write_cnt.get(), 1);

  block_on_fault(&driver, writer.flush()).expect("retry the partial sector");
  assert_eq!(driver.write_cnt.get(), 2);
  assert_eq!(
    writer.buffered_len(),
    CHUNK_A,
    "the tail remains usable for a later write"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(&stored[..CHUNK_A], &[FILL_A; CHUNK_A]);
}

#[test]
fn direct_writer_finishes_a_failed_trim_on_retry() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/trim_retry.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.exact_len(true);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage a short tail");

  driver.set_len_fault.set(1);
  let err = block_on_fault(&driver, writer.flush()).expect_err("the injected trim fails");
  assert_eq!(err.kind(), ErrorKind::Other);
  assert_eq!(driver.write_cnt.get(), 1, "the sector reached the file");
  let write_before = driver.write_cnt.get();

  block_on_fault(&driver, writer.flush()).expect("retry the trim");
  assert_eq!(
    driver.write_cnt.get(),
    write_before,
    "the retried flush must not write the sector again"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(
    stored.len(),
    CHUNK_A,
    "the retried trim must shorten the file to the logical end"
  );
}

#[test]
fn direct_writer_syncs_again_after_a_failed_sync() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/sync_retry.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.sync_on_flush(true);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage a short tail");

  driver.sync_fault.set(1);
  block_on_fault(&driver, writer.flush()).expect_err("the injected sync fails");
  assert_eq!(driver.sync_cnt.get(), 1);
  let write_before = driver.write_cnt.get();

  block_on_fault(&driver, writer.flush()).expect("retry the sync");
  assert_eq!(driver.sync_cnt.get(), 2, "the retried flush syncs again");
  assert_eq!(
    driver.write_cnt.get(),
    write_before,
    "the retried flush must not write the sector again"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");
}

#[test]
fn direct_writer_read_modify_write_retries_an_interrupted_read() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/rmw_interrupt.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage a short tail");

  driver.read_interrupt.set(1);
  block_on_fault(&driver, writer.flush()).expect("retry the interrupted stored read");
  assert_eq!(
    driver.read_cnt.get(),
    2,
    "the interrupted stored read is retried"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(&stored[..CHUNK_A], &[FILL_A; CHUNK_A]);
}

#[test]
fn direct_writer_read_modify_write_resumes_a_short_read() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/rmw_short.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);
  driver.read_short.set(1000);

  // The empty file ends the read at once, so the first tail is zero padded.
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage the head");
  block_on_fault(&driver, writer.flush()).expect("flush past the empty file");
  assert_eq!(
    driver.read_cnt.get(),
    1,
    "an empty file ends the read at once"
  );

  // Appending past the padded sector reads it back in short pieces.
  block_on_fault(&driver, writer.write(&[FILL_B; 10])).expect("stage the appended tail");
  block_on_fault(&driver, writer.flush()).expect("flush the appended tail");
  assert!(
    driver.read_cnt.get() >= 6,
    "the stored sector must be read in short pieces until it ends"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");

  driver.read_short.set(0);
  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(
    stored.len(),
    io_align(),
    "read-modify-write keeps the sector length"
  );
  assert_eq!(&stored[..CHUNK_A], &[FILL_A; CHUNK_A]);
  assert_eq!(&stored[CHUNK_A..CHUNK_A + 10], &[FILL_B; 10]);
  assert_eq!(
    &stored[CHUNK_A + 10..],
    vec![0u8; io_align() - CHUNK_A - 10].as_slice(),
    "the padding past the appended bytes must stay zero"
  );
}

#[test]
fn direct_writer_syncs_on_flush() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/sync_flush.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  writer.sync_on_flush(true);

  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage one chunk");
  block_on_fault(&driver, writer.flush()).expect("flush the staged chunk");
  assert_eq!(driver.sync_cnt.get(), 1, "a flush ends with one sync");

  block_on_fault(&driver, writer.write(&vec![FILL_B; io_align()])).expect("stage a whole sector");
  block_on_fault(&driver, writer.flush()).expect("flush the sector tail");
  assert_eq!(driver.sync_cnt.get(), 2, "every flush ends with one sync");
  block_on_fault(&driver, writer.close()).expect("close the writer");
}

#[test]
fn direct_writer_into_inner_keeps_the_staged_tail() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/into_inner.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage one chunk");

  let file = writer.into_inner();
  assert_eq!(
    block_on_fault(&driver, file.stat())
      .expect("stat the file")
      .size,
    0,
    "the staged tail never reached the file"
  );
  block_on_fault(&driver, file.close()).expect("close the file");
}

#[test]
fn direct_writer_drop_discards_the_staged_tail() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/dropped_tail.bin");
  {
    let file = open_rw_fault(&driver, path, true);
    let mut writer = DirectBufWriter::new(file);
    block_on_fault(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage one chunk");
  }
  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert!(
    stored.is_empty(),
    "dropping the writer must not publish the staged tail"
  );
}

#[test]
fn pooled_writer_reports_a_lost_block() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/lost_block.bin");
  let pool = Rc::new(BufPool::new());
  let file = open_rw(&driver, path, false);
  let class = SizeClass::K16;
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);

  block_on_mock(&driver, writer.write_all(&[FILL_A; 10])).expect("stage a small chunk");
  {
    let mut fut = pin!(writer.flush());
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the flush is in flight"
    );
  }

  let err =
    block_on_mock(&driver, writer.flush()).expect_err("the staged block left with the transfer");
  assert_eq!(err.kind(), ErrorKind::BrokenPipe);
  // The writer recovers with a fresh block instead of publishing lost bytes.
  block_on_mock(&driver, writer.write_all(b"fresh")).expect("stage after the lost block");
  block_on_mock(&driver, writer.close()).expect("flush and close the writer");
}

#[test]
fn pooled_writer_reports_a_lost_block_once() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/lost_block_once.bin");
  let pool = Rc::new(BufPool::new());
  let file = open_rw(&driver, path, false);
  let class = SizeClass::K16;
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);

  block_on_mock(&driver, writer.write_all(&[FILL_A; 10])).expect("stage a small chunk");
  {
    let mut fut = pin!(writer.flush());
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the flush is in flight"
    );
  }

  // The block left with the cancelled transfer, so the first write that needs a
  // block reports the loss once. The next write starts a fresh block instead of
  // reporting the same loss forever.
  let err = block_on_mock(&driver, writer.write_all(b"lost")).expect_err("the staged block left");
  assert_eq!(err.kind(), ErrorKind::BrokenPipe);
  block_on_mock(&driver, writer.write_all(b"fresh")).expect("stage after the loss");
  block_on_mock(&driver, writer.close()).expect("flush and close the writer");

  let stored = block_on_mock(&driver, hio_fs::read(&driver, path)).expect("read the stored bytes");
  assert_eq!(stored, b"fresh", "the recovered block stores the new bytes");
}
