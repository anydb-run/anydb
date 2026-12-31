use std::error::Error as StdError;

use pg_copy_wire::{
  BinaryHeader, BinaryReader, BinaryWriter, COPY_CRITICAL_FLAG_MASK, Error, PG_COPY_HEADER_LEN,
  PG_COPY_SIGNATURE,
};

type TestResult = Result<(), Box<dyn StdError>>;

fn make_sample_stream(flags: u32, ext: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  BinaryWriter::write_header_with(&mut out, flags, ext)?;
  BinaryWriter::write_row(&mut out, &[Some(b"\x00\x00\x00\x01"), Some(b"alpha"), None])?;
  BinaryWriter::write_row(&mut out, &[None, Some(b""), Some(b"\xff\x00\x7f")])?;
  BinaryWriter::write_trailer(&mut out);
  Ok(out)
}

#[test]
fn header_flags_accept_non_critical_and_reject_critical_bits() -> TestResult {
  assert_eq!(COPY_CRITICAL_FLAG_MASK, 0xFFFF_0000);
  assert_eq!(PG_COPY_HEADER_LEN, 19);

  // Lower 16 non-critical bits must pass.
  for flags in [0_u32, 0x0000_0001, 0x0000_FFFF] {
    let stream = make_sample_stream(flags, b"ext-hdr")?;
    let mut reader = BinaryReader::new();
    let header = reader
      .poll_header(&stream)?
      .ok_or("expected complete binary header")?;
    assert_eq!(header, BinaryHeader { flags, ext_len: 7 });
    assert!(reader.header_done());
    assert_eq!(reader.consumed(), PG_COPY_HEADER_LEN + 7);
    let row = reader
      .next_row(&stream, 3)?
      .ok_or("expected first binary row")?;
    assert_eq!(
      row,
      vec![
        Some(b"\x00\x00\x00\x01".as_slice()),
        Some(b"alpha".as_slice()),
        None,
      ]
    );
  }

  // Critical bits (16..=31, including legacy WITH OIDS 0x0001_0000 and bit 31) must be rejected.
  for bad_flags in [
    0x0001_0000_u32,
    0x0001_FFFF,
    0x0002_0000,
    0x8000_0000,
    0xFFFE_0000,
    0xFFFF_0000,
  ] {
    assert_eq!(
      BinaryWriter::write_header_with(&mut Vec::new(), bad_flags, &[]),
      Err(Error::UnsupportedCriticalFlags(bad_flags))
    );

    let mut raw = Vec::from(*PG_COPY_SIGNATURE);
    raw.extend_from_slice(&bad_flags.to_be_bytes());
    raw.extend_from_slice(&0_u32.to_be_bytes());
    let mut reader = BinaryReader::new();
    assert_eq!(
      reader.poll_header(&raw),
      Err(Error::UnsupportedCriticalFlags(bad_flags))
    );
    assert!(!reader.header_done());
  }

  let mut bad_sig = vec![b'X'; PG_COPY_HEADER_LEN];
  assert_eq!(
    BinaryReader::new().poll_header(&bad_sig),
    Err(Error::InvalidHeader)
  );
  bad_sig.clear();
  assert_eq!(BinaryReader::new().poll_header(&bad_sig), Ok(None));

  Ok(())
}

#[test]
fn arbitrary_byte_chunk_splitting_with_compaction() -> TestResult {
  let stream = make_sample_stream(0x0000_0001, b"abcd")?;

  // Single-byte feeding without compaction.
  let mut reader = BinaryReader::new();
  for end in 0..stream.len() {
    let slice = &stream[..end];
    if !reader.header_done() {
      let _ = reader.poll_header(slice)?;
    } else {
      let mut row = Vec::new();
      let _ = reader.next_row_into(slice, 3, &mut row)?;
    }
    assert!(!reader.is_complete());
  }

  // Feed the full stream via one-byte chunks with incremental drain compaction.
  let mut staged = Vec::new();
  let mut reader = BinaryReader::new();
  let mut decoded_rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
  for byte in stream.iter().copied() {
    staged.push(byte);
    if !reader.header_done() && reader.poll_header(&staged)?.is_none() {
      continue;
    }
    let mut scratch = Vec::new();
    while reader.next_row_into(&staged, 3, &mut scratch)? {
      decoded_rows.push(
        scratch
          .iter()
          .map(|field| field.map(<[u8]>::to_vec))
          .collect(),
      );
    }
    drop(scratch);
    let _ = reader.drain_consumed(&mut staged);
  }
  assert!(reader.is_complete());
  assert!(staged.is_empty());
  assert_eq!(
    decoded_rows,
    vec![
      vec![
        Some(b"\x00\x00\x00\x01".to_vec()),
        Some(b"alpha".to_vec()),
        None,
      ],
      vec![None, Some(Vec::new()), Some(b"\xff\x00\x7f".to_vec())],
    ]
  );

  // Two-cut arbitrary partition across every split point.
  for split_a in 0..=stream.len() {
    for split_b in split_a..=stream.len() {
      let mut buf = Vec::new();
      let mut reader = BinaryReader::new();
      let mut rows = 0_usize;
      for part in [
        &stream[..split_a],
        &stream[split_a..split_b],
        &stream[split_b..],
      ] {
        buf.extend_from_slice(part);
        if !reader.header_done() && reader.poll_header(&buf)?.is_none() {
          continue;
        }
        let mut row_buf = Vec::new();
        while reader.next_row_into(&buf, 3, &mut row_buf)? {
          rows += 1;
        }
        drop(row_buf);
        let _ = reader.drain_consumed(&mut buf);
      }
      assert!(reader.is_complete());
      assert_eq!(rows, 2);
      assert!(buf.is_empty());
    }
  }

  Ok(())
}

#[test]
fn next_row_into_reuses_buffer_without_reallocation() -> TestResult {
  let mut stream = Vec::new();
  BinaryWriter::write_header(&mut stream);
  for idx in 0_u32..16 {
    let payload = idx.to_be_bytes();
    BinaryWriter::write_row_with(
      &mut stream,
      [Some(payload.as_slice()), Some(b"fixed-width"), None],
    )?;
  }
  BinaryWriter::write_trailer(&mut stream);

  let mut reader = BinaryReader::new();
  let _ = reader.poll_header(&stream)?.ok_or("missing header")?;

  let mut row_buf = Vec::with_capacity(8);
  let initial_ptr = row_buf.as_ptr();
  let initial_cap = row_buf.capacity();

  let mut count = 0_u32;
  while reader.next_row_into(&stream, 3, &mut row_buf)? {
    assert_eq!(row_buf.as_ptr(), initial_ptr);
    assert_eq!(row_buf.capacity(), initial_cap);
    assert_eq!(row_buf.len(), 3);
    assert_eq!(row_buf[0], Some(count.to_be_bytes().as_slice()));
    assert_eq!(row_buf[1], Some(b"fixed-width".as_slice()));
    assert_eq!(row_buf[2], None);
    count += 1;
  }
  assert_eq!(count, 16);
  assert!(reader.is_complete());
  assert_eq!(reader.consumed(), stream.len());

  Ok(())
}

#[test]
fn zero_column_and_error_cases() -> TestResult {
  // Zero-column binary table.
  let mut zero_col = Vec::new();
  BinaryWriter::write_header(&mut zero_col);
  BinaryWriter::write_row(&mut zero_col, &[])?;
  BinaryWriter::write_row(&mut zero_col, &[])?;
  BinaryWriter::write_trailer(&mut zero_col);

  let mut reader = BinaryReader::new();
  let _ = reader.poll_header(&zero_col)?.ok_or("missing header")?;
  let mut row = Vec::new();
  assert!(reader.next_row_into(&zero_col, 0, &mut row)?);
  assert!(row.is_empty());
  assert!(reader.next_row_into(&zero_col, 0, &mut row)?);
  assert!(row.is_empty());
  assert!(!reader.next_row_into(&zero_col, 0, &mut row)?);
  assert!(reader.is_complete());

  // Reading rows before header returns InvalidHeader.
  let mut uninit = BinaryReader::new();
  assert_eq!(uninit.next_row(&zero_col, 0), Err(Error::InvalidHeader));

  // Column count mismatch.
  let mut mismatch = Vec::new();
  BinaryWriter::write_header(&mut mismatch);
  BinaryWriter::write_row(&mut mismatch, &[Some(b"a"), Some(b"b")])?;
  let mut reader = BinaryReader::new();
  let _ = reader.poll_header(&mismatch)?.ok_or("missing header")?;
  assert_eq!(
    reader.next_row(&mismatch, 3),
    Err(Error::ColumnCountMismatch {
      expected: 3,
      actual: 2,
    })
  );

  // Negative column count < -1 returns exact NegativeColumnCount and clears out.
  let mut neg_col = Vec::new();
  BinaryWriter::write_header(&mut neg_col);
  neg_col.extend_from_slice(&(-2_i16).to_be_bytes());
  let mut reader = BinaryReader::new();
  let _ = reader.poll_header(&neg_col)?.ok_or("missing header")?;
  let mut err_buf = vec![Some(b"stale".as_slice())];
  assert_eq!(
    reader.next_row_into(&neg_col, 1, &mut err_buf),
    Err(Error::NegativeColumnCount(-2))
  );
  assert!(err_buf.is_empty());

  // Negative field length < -1 after a valid column still clears out.
  let mut bad_len = Vec::new();
  BinaryWriter::write_header(&mut bad_len);
  bad_len.extend_from_slice(&2_i16.to_be_bytes());
  bad_len.extend_from_slice(&1_i32.to_be_bytes());
  bad_len.push(b'x');
  bad_len.extend_from_slice(&(-2_i32).to_be_bytes());
  let mut reader = BinaryReader::new();
  let _ = reader.poll_header(&bad_len)?.ok_or("missing header")?;
  assert_eq!(
    reader.next_row_into(&bad_len, 2, &mut err_buf),
    Err(Error::NegativeFieldLength(-2))
  );
  assert!(err_buf.is_empty());

  Ok(())
}
