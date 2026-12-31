use std::error::Error;

use pg_copy_wire::{
  BinaryReader, BinaryWriter, CopyField, TextCopyDecoder, TextCopyOpt, write_copy_row,
};

fn main() -> Result<(), Box<dyn Error>> {
  let mut wire = Vec::new();
  BinaryWriter::write_header(&mut wire);
  BinaryWriter::write_row(&mut wire, &[Some(b"\x00\x00\x00\x01"), Some(b"alice")])?;
  BinaryWriter::write_row(&mut wire, &[Some(b"\x00\x00\x00\x02"), None])?;
  BinaryWriter::write_trailer(&mut wire);

  let mut reader = BinaryReader::new();
  let header = reader.poll_header(&wire)?.ok_or("missing binary header")?;
  assert_eq!(header.flags, 0);

  let mut bin_row = Vec::new();
  let mut bin_rows = Vec::new();
  while reader.next_row_into(&wire, 2, &mut bin_row)? {
    bin_rows.push(
      bin_row
        .iter()
        .map(|col| col.map(<[u8]>::to_vec))
        .collect::<Vec<_>>(),
    );
  }
  assert!(reader.is_complete());
  assert_eq!(bin_rows.len(), 2);

  let csv_opt = TextCopyOpt::csv();
  let mut csv_buf = Vec::new();
  write_copy_row(&[Some(b"1"), Some(b"a, \"b\"\nc")], &csv_opt, &mut csv_buf);
  write_copy_row(&[Some(b"2"), None], &csv_opt, &mut csv_buf);

  let mut decoder = TextCopyDecoder::new(csv_opt);
  let mut fields: Vec<CopyField<'_>> = Vec::new();
  assert!(decoder.next_record_into(&csv_buf, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"1".as_slice()));
  assert_eq!(fields[1].as_deref(), Some(b"a, \"b\"\nc".as_slice()));
  assert!(decoder.next_record_into(&csv_buf, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"2".as_slice()));
  assert_eq!(fields[1], None);
  assert!(!decoder.next_record_into(&csv_buf, &mut fields)?);

  Ok(())
}
