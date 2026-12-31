use super::*;

#[test]
fn direct_writer_zero_pads_a_short_tail() {
  let (driver, _wake) = new_driver();
  driver.set_direct_io(true);
  let path = Path::new("/w/zero_pad.bin");
  let file = open_rw(&driver, path, true);
  assert!(file.driver().cap().direct_io);

  let body = odd_payload();
  let mut writer = DirectBufWriter::new(file);
  assert_eq!(writer.sector(), io_align());
  writer.exact_len(true);
  block_on_mock(&driver, writer.write(&body[..CHUNK_A])).expect("stage the first chunk");
  assert_eq!(writer.pos(), CHUNK_A as u64);
  assert_eq!(writer.buffered_len(), CHUNK_A);
  // A flush in the middle of a sector keeps the writer usable.
  block_on_mock(&driver, writer.flush()).expect("flush the first chunk");
  block_on_mock(&driver, writer.write(&body[CHUNK_A..CHUNK_A + CHUNK_B]))
    .expect("stage the second chunk");
  block_on_mock(&driver, writer.write(&body[CHUNK_A + CHUNK_B..])).expect("stage the third chunk");
  assert_eq!(writer.pos(), body.len() as u64);
  block_on_mock(&driver, writer.close()).expect("flush and close the writer");

  let stored = block_on_mock(&driver, hio_fs::read(&driver, path)).expect("read the whole file");
  assert_eq!(stored, body, "every staged byte must reach the file");
}

#[test]
fn direct_writer_keeps_the_stored_tail_with_read_modify_write() {
  let (driver, _wake) = new_driver();
  driver.set_direct_io(true);
  let path = Path::new("/w/rmw.bin");
  let seed = vec![FILL_STORED; io_align()];
  block_on_mock(&driver, write_file(&driver, path, &seed)).expect("seed the sector");

  let file = block_on_mock(
    &driver,
    OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .direct(true)
      .open(path),
  )
  .expect("reopen without truncating");
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);
  block_on_mock(&driver, writer.write(&[FILL_A; CHUNK_A])).expect("stage the patch");
  block_on_mock(&driver, writer.close()).expect("flush and close the writer");

  let stored = block_on_mock(&driver, hio_fs::read(&driver, path)).expect("read the whole file");
  assert_eq!(
    stored.len(),
    io_align(),
    "the stored length must be unchanged"
  );
  assert_eq!(&stored[..CHUNK_A], &[FILL_A; CHUNK_A]);
  assert_eq!(
    &stored[CHUNK_A..],
    &seed[CHUNK_A..],
    "read-modify-write must keep the bytes past the patch"
  );
}

#[test]
fn direct_writer_honours_a_custom_sector() {
  let (driver, _wake) = new_driver();
  driver.set_direct_io(true);
  let path = Path::new("/w/sector.bin");
  let file = open_rw(&driver, path, true);
  // Two granules stay a power of two and satisfy the buffer and offset
  // alignment direct I/O needs on this host.
  let sector = io_align() * 2;
  let mut writer = DirectBufWriter::with_sector(file, sector).expect("two granules are accepted");
  assert_eq!(writer.sector(), sector);
  writer.exact_len(true);
  block_on_mock(&driver, writer.write(&[FILL_C; CHUNK_C])).expect("stage the payload");
  block_on_mock(&driver, writer.close()).expect("flush and close the writer");
  let stored = block_on_mock(&driver, hio_fs::read(&driver, path)).expect("read the whole file");
  assert_eq!(stored, vec![FILL_C; CHUNK_C]);
}

#[test]
fn direct_writer_rejects_a_bad_sector() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/bad_sector.bin");
  for sector in [0, 1, 2048, 4095, 6000, io_align() / 2] {
    let file = open_rw(&driver, path, false);
    let err = DirectBufWriter::with_sector(file, sector).expect_err("the sector must be rejected");
    let io_err: IoError = err.into();
    assert_eq!(io_err.kind(), ErrorKind::InvalidInput);
  }
}

#[test]
fn direct_writer_resumes_a_short_sector_write() {
  let driver = new_fault_driver();
  driver.inner.set_direct_io(true);
  let path = Path::new("/w/sector_short.bin");
  let file = open_rw_fault(&driver, path, true);
  let mut writer = DirectBufWriter::new(file);
  let sector = io_align();
  // One full sector plus a tail smaller than a sector on every host, so the
  // flush pads exactly one sector whatever the page and granule size is.
  let body = vec![FILL_C; sector + sector / 2];
  // The first sector is written as it fills; only the flushed tail is short.
  block_on_fault(&driver, writer.write(&body)).expect("stage the whole payload");
  driver.write_short.set(sector / 4);
  block_on_fault(&driver, writer.flush()).expect("flush through the short sector write");
  assert_eq!(
    driver.write_cnt.get(),
    3,
    "the unsent rest of the sector is resubmitted"
  );
  block_on_fault(&driver, writer.close()).expect("close the writer");

  let stored = block_on_fault(&driver, hio_fs::read(&driver, path)).expect("read the whole file");
  assert_eq!(
    stored.len(),
    2 * sector,
    "the padded tail sector extends the file"
  );
  assert_eq!(&stored[..body.len()], body.as_slice());
  assert_eq!(
    &stored[body.len()..],
    vec![0u8; 2 * sector - body.len()].as_slice(),
    "the padding past the payload stays zero"
  );
}
