# pg_copy_wire

Zero-runtime PostgreSQL COPY binary, text, and CSV streaming wire codec shared across SQL execution, streaming COPY, and logical replication.

## Capabilities

- Binary COPY framing via `BinaryReader` and `BinaryWriter`, enforcing `COPY_CRITICAL_FLAG_MASK = 0xFFFF_0000` (rejecting critical bits 16..=31 including legacy `WITH OIDS`), skipping header extensions, and supporting allocation-free `next_row_into` reuse.
- Streaming text and CSV framing via `TextCopyDecoder` backed by `record_boundary::Scanner`, recognizing standalone `\.` end-of-data markers, optional `HEADER` skipping, backslash/octal/hex text escapes via `pg_bytea::hex_digit`, CSV quoted fields with embedded newlines, and `FORCE_NULL` / `FORCE_NOT_NULL` overrides.
- Reusable zero-copy `CopyField<'a>` output (borrowing plain slices directly from the caller buffer) and strictly allocation-free `TextRowBuf` decoding.
- Text and CSV field/row writers (`write_text_field`, `write_csv_field`, `write_copy_row`).

## Usage

```rust
use pg_copy_wire::{
  BinaryReader, BinaryWriter, CopyField, TextCopyDecoder, TextCopyOpt, write_copy_row,
};

let mut wire = Vec::new();
BinaryWriter::write_header(&mut wire);
BinaryWriter::write_row(&mut wire, &[Some(b"\x00\x00\x00\x01"), Some(b"alice")]).ok();
BinaryWriter::write_trailer(&mut wire);

let mut reader = BinaryReader::new();
let _hdr = reader.poll_header(&wire).ok();
let mut bin_row = Vec::new();
while reader.next_row_into(&wire, 2, &mut bin_row).unwrap_or(false) {}
assert!(reader.is_complete());

let csv_opt = TextCopyOpt::csv();
let mut csv_buf = Vec::new();
write_copy_row(&[Some(b"1"), Some(b"a, \"b\"\nc")], &csv_opt, &mut csv_buf);

let mut decoder = TextCopyDecoder::new(csv_opt);
let mut fields: Vec<CopyField<'_>> = Vec::new();
assert!(decoder.next_record_into(&csv_buf, &mut fields).unwrap_or(false));
assert_eq!(fields[1].as_deref(), Some(b"a, \"b\"\nc".as_slice()));
```
