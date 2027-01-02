use std::{borrow::Cow, error::Error as StdError};

use pg_copy_wire::{
  CopyField, Error, TextCopyDecoder, TextCopyOpt, TextRowBuf, write_copy_row, write_csv_field,
  write_text_field,
};

type TestResult = Result<(), Box<dyn StdError>>;

fn collect_owned<'a>(fields: &[CopyField<'a>]) -> Vec<Option<Vec<u8>>> {
  fields
    .iter()
    .map(|f| f.as_deref().map(<[u8]>::to_vec))
    .collect()
}

#[test]
fn text_escapes_octal_hex_and_borrowed_fast_path() -> TestResult {
  let payload = concat!(
    "plain\t\\N\tline\\nbreak\r\n",
    "tab\\tcr\\rbs\\bff\\fvt\\vslash\\\\\n",
    "\\0\\7\\12\\377\t\\x5c\\x0a\n",
    "a\\\nb\tNUL\rL\n",
    "\\.\n",
    "ignored\tafter\teof\n",
  )
  .as_bytes();

  let mut decoder = TextCopyDecoder::new(TextCopyOpt::text());
  let mut fields = Vec::new();

  assert!(decoder.next_record_into(payload, &mut fields)?);
  assert!(matches!(fields[0], Some(Cow::Borrowed(b"plain"))));
  assert_eq!(fields[1], None);
  assert!(matches!(fields[2], Some(Cow::Owned(_))));
  assert_eq!(fields[2].as_deref(), Some(b"line\nbreak".as_slice()));

  assert!(decoder.next_record_into(payload, &mut fields)?);
  assert_eq!(
    fields[0].as_deref(),
    Some(b"tab\tcr\rbs\x08ff\x0cvt\x0bslash\\".as_slice())
  );

  assert!(decoder.next_record_into(payload, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"\x00\x07\x0a\xff".as_slice()));
  assert_eq!(fields[1].as_deref(), Some(b"\\\n".as_slice()));

  assert!(decoder.next_record_into(payload, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"a\nb".as_slice()));
  assert_eq!(fields[1].as_deref(), Some(b"NULL".as_slice()));

  // `\.` ends the stream and suppresses trailing data.
  assert!(!decoder.next_record_into(payload, &mut fields)?);
  assert!(decoder.ended());
  assert!(!decoder.next_record_final_into(payload, &mut fields)?);

  // Reject octal > 0o377 and malformed/single-digit `\x` escapes (`GV7_47`).
  for bad in [
    b"\\400\n".as_slice(),
    b"\\777\n".as_slice(),
    b"\\x\n".as_slice(),
    b"\\xz\n".as_slice(),
    b"\\x4g\n".as_slice(),
    b"\\x4\t1\n".as_slice(),
  ] {
    let mut bad_dec = TextCopyDecoder::new(TextCopyOpt::text());
    assert_eq!(
      bad_dec.next_record_into(bad, &mut fields),
      Err(Error::InvalidEscape),
      "{bad:?}"
    );
  }

  Ok(())
}

#[test]
fn text_custom_null_cr_and_end_marker_across_chunks() -> TestResult {
  let opt = TextCopyOpt {
    csv: false,
    delimiter: b'|',
    null_bytes: b"NULL",
    quote: b'"',
    escape: b'\\',
    header: true,
  };
  let data = b"c1|c2\r\n1|NUL\rL\r\n2|NUL\\L\r\n\\.\r\nafter|row\n";

  // Split across every possible single-byte chunk with compaction.
  let mut decoder = TextCopyDecoder::new(opt);
  let mut staged = Vec::new();
  let mut rows = Vec::new();
  for &byte in data {
    staged.push(byte);
    let mut chunk_fields = Vec::new();
    while decoder.next_record_into(&staged, &mut chunk_fields)? {
      rows.push(collect_owned(&chunk_fields));
    }
    drop(chunk_fields);
    let _ = decoder.drain_consumed(&mut staged);
  }
  let mut fields = Vec::new();
  assert!(decoder.ended());
  assert_eq!(
    rows,
    vec![
      vec![Some(b"1".to_vec()), None],
      vec![Some(b"2".to_vec()), Some(b"NULL".to_vec())],
    ]
  );

  // `\.` followed only by `\r` waits in non-final mode and terminates in final mode.
  let mut partial = TextCopyDecoder::new(TextCopyOpt::text());
  assert!(!partial.next_record_into(b"\\.\r", &mut fields)?);
  assert!(!partial.ended());
  assert!(!partial.next_record_final_into(b"\\.\r", &mut fields)?);
  assert!(partial.ended());

  // Final row without trailing newline and trailing backslash.
  let mut tail = TextCopyDecoder::new(TextCopyOpt::text());
  assert!(tail.next_record_final_into(b"k\tv\\", &mut fields)?);
  assert_eq!(
    collect_owned(&fields),
    vec![Some(b"k".to_vec()), Some(b"v\\".to_vec())]
  );
  assert!(!tail.next_record_final_into(b"k\tv\\", &mut fields)?);

  Ok(())
}

#[test]
fn csv_quotes_escapes_embedded_newlines_and_force_flags() -> TestResult {
  let opt = TextCopyOpt {
    csv: true,
    delimiter: b',',
    null_bytes: b"NULL",
    quote: b'"',
    escape: b'"',
    header: true,
  };
  let raw = concat!(
    "\"h1\nline2\",h2,h3\r\n",
    "\"a\nb\",\"x\"\"y\",NULL\r\n",
    "plain,\"NULL\",mid\rcr\n",
    "1,,\"\"\n",
  )
  .as_bytes();

  let mut decoder = TextCopyDecoder::new(opt)
    .with_force_null(&[1])
    .with_force_not_null(&[2]);
  let mut fields = Vec::new();

  assert!(decoder.next_record_into(raw, &mut fields)?);
  assert!(matches!(fields[0], Some(Cow::Borrowed(b"a\nb"))));
  assert!(matches!(fields[1], Some(Cow::Owned(_))));
  assert_eq!(fields[1].as_deref(), Some(b"x\"y".as_slice()));
  // Column 2 has FORCE_NOT_NULL, so unquoted NULL stays literal text.
  assert_eq!(fields[2].as_deref(), Some(b"NULL".as_slice()));

  assert!(decoder.next_record_into(raw, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"plain".as_slice()));
  // Column 1 has FORCE_NULL, so quoted "NULL" becomes NULL.
  assert_eq!(fields[1], None);
  // Interior CR in an unquoted field must be preserved verbatim (`GV7_94`).
  assert_eq!(fields[2].as_deref(), Some(b"mid\rcr".as_slice()));

  assert!(decoder.next_record_into(raw, &mut fields)?);
  assert_eq!(fields[0].as_deref(), Some(b"1".as_slice()));
  assert_eq!(fields[1].as_deref(), Some(b"".as_slice()));
  assert_eq!(fields[2].as_deref(), Some(b"".as_slice()));
  assert!(!decoder.next_record_into(raw, &mut fields)?);

  // Custom quote/escape (`#` and `!`).
  let custom = TextCopyOpt {
    csv: true,
    delimiter: b';',
    null_bytes: b"",
    quote: b'#',
    escape: b'!',
    header: false,
  };
  let mut custom_dec = TextCopyDecoder::new(custom);
  assert!(custom_dec.next_record_final_into(b"#a!#b!!c#;;#d#", &mut fields)?);
  assert_eq!(
    collect_owned(&fields),
    vec![Some(b"a#b!c".to_vec()), None, Some(b"d".to_vec())]
  );

  // Error cases: unterminated quote, data/multi-CR after closing quote, and unescaped quote.
  let mut err_dec = TextCopyDecoder::new(TextCopyOpt::csv());
  assert_eq!(
    err_dec.next_record_final_into(b"\"open", &mut fields),
    Err(Error::UnterminatedQuote)
  );
  let mut err_dec2 = TextCopyDecoder::new(TextCopyOpt::csv());
  assert_eq!(
    err_dec2.next_record_final_into(b"\"ok\"extra\n", &mut fields),
    Err(Error::DataAfterClosingQuote)
  );
  let mut err_dec3 = TextCopyDecoder::new(TextCopyOpt::csv());
  assert_eq!(
    err_dec3.next_record_into(b"\"a\"\r\r,b\n", &mut fields),
    Err(Error::DataAfterClosingQuote)
  );
  for bad_quote in [b"\r\"abc\"\n".as_slice(), b"a\"b\"c\n".as_slice()] {
    let mut err_dec4 = TextCopyDecoder::new(TextCopyOpt::csv());
    assert_eq!(
      err_dec4.next_record_into(bad_quote, &mut fields),
      Err(Error::UnescapedQuote),
      "{bad_quote:?}"
    );
  }

  // Sparse FORCE_NULL / FORCE_NOT_NULL indices (including u32::MAX, duplicates, unsorted).
  let sparse_opt = TextCopyOpt {
    csv: true,
    delimiter: b',',
    null_bytes: b"NULL",
    quote: b'"',
    escape: b'"',
    header: false,
  };
  let mut sparse_dec = TextCopyDecoder::new(sparse_opt)
    .with_force_null(&[u32::MAX, 1, 1, 0])
    .with_force_not_null(&[u32::MAX - 1, 2, 2]);
  assert!(sparse_dec.next_record_into(b"\"NULL\",\"NULL\",NULL\n", &mut fields)?);
  assert_eq!(
    fields,
    vec![None, None, Some(Cow::Borrowed(b"NULL".as_slice()))]
  );

  Ok(())
}

#[test]
fn csv_literal_backslash_dot_and_shortened_drain_cursor() -> TestResult {
  // CSV mode must not treat `\.` as a text end-of-data marker.
  let mut csv_hdr = TextCopyDecoder::new(TextCopyOpt {
    header: true,
    ..TextCopyOpt::csv()
  });
  let mut fields = Vec::new();
  let with_hdr = b"h1\n\\.\nnext\n";
  assert!(csv_hdr.next_record_into(with_hdr, &mut fields)?);
  assert!(!csv_hdr.ended());
  assert_eq!(fields, vec![Some(Cow::Borrowed(br"\.".as_slice()))]);
  assert!(csv_hdr.next_record_into(with_hdr, &mut fields)?);
  assert!(!csv_hdr.ended());
  assert_eq!(fields, vec![Some(Cow::Borrowed(b"next".as_slice()))]);
  assert!(!csv_hdr.next_record_into(with_hdr, &mut fields)?);

  let mut csv_plain = TextCopyDecoder::new(TextCopyOpt::csv());
  let no_hdr = b"\\.\nnext\n";
  assert!(csv_plain.next_record_into(no_hdr, &mut fields)?);
  assert!(!csv_plain.ended());
  assert_eq!(fields, vec![Some(Cow::Borrowed(br"\.".as_slice()))]);
  assert!(csv_plain.next_record_into(no_hdr, &mut fields)?);
  assert_eq!(fields, vec![Some(Cow::Borrowed(b"next".as_slice()))]);

  // Calling `drain_consumed` after the staging buffer was shortened must not underflow.
  let mut text_dec = TextCopyDecoder::new(TextCopyOpt::text());
  let mut partial = b"abc".to_vec();
  assert!(!text_dec.next_record_into(&partial, &mut fields)?);
  let mut full = b"abc\ndef\n".to_vec();
  assert!(text_dec.next_record_into(&full, &mut fields)?);
  let mut shortened = b"x".to_vec();
  assert_eq!(text_dec.drain_consumed(&mut shortened), 1);
  partial.clear();
  assert_eq!(text_dec.drain_consumed(&mut partial), 0);
  full.clear();

  Ok(())
}

#[test]
fn borrowed_and_row_buf_decode_identically() -> TestResult {
  type ParityCase<'a> = (TextCopyOpt<'a>, &'a [u32], &'a [u32], &'a [u8]);
  let cases: [ParityCase<'_>; 4] = [
    (
      TextCopyOpt::text(),
      &[],
      &[],
      b"plain\t\\N\ta\rb\tc\\nd\n\\0\\x41\t\\\\\t\n\\.\nignored\n",
    ),
    (
      TextCopyOpt {
        csv: false,
        delimiter: b'|',
        null_bytes: b"NULL",
        quote: b'"',
        escape: b'\\',
        header: true,
      },
      &[],
      &[],
      b"h1|h2\r\n1|NUL\rL\r\n2|NULL\r\n\\.\r\n",
    ),
    (
      TextCopyOpt {
        csv: true,
        delimiter: b',',
        null_bytes: b"NULL",
        quote: b'"',
        escape: b'"',
        header: true,
      },
      &[1],
      &[2],
      b"\"h\n1\",h2,h3\r\n\"a\nb\",\"NULL\",NULL\r\nplain,\"x\"\"y\",a\rb\n",
    ),
    (
      TextCopyOpt {
        csv: true,
        delimiter: b';',
        null_bytes: b"",
        quote: b'#',
        escape: b'!',
        header: false,
      },
      &[],
      &[],
      b"\\.;#a!#b!!c#;;plain\n",
    ),
  ];

  for (opt, force_null, force_not_null, input) in cases {
    let mut dec_borrow = TextCopyDecoder::new(opt)
      .with_force_null(force_null)
      .with_force_not_null(force_not_null);
    let mut dec_buf = TextCopyDecoder::new(opt)
      .with_force_null(force_null)
      .with_force_not_null(force_not_null);
    let mut fields = Vec::new();
    let mut row_buf = TextRowBuf::new();

    loop {
      let ok_borrow = dec_borrow.next_record_into(input, &mut fields)?;
      let ok_buf = dec_buf.next_record_buf_into(input, &mut row_buf)?;
      assert_eq!(ok_borrow, ok_buf);
      assert_eq!(dec_borrow.ended(), dec_buf.ended());
      if !ok_borrow {
        break;
      }
      assert_eq!(
        collect_owned(&fields),
        row_buf
          .iter()
          .map(|col| col.map(<[u8]>::to_vec))
          .collect::<Vec<_>>()
      );
    }

    let ok_borrow_fin = dec_borrow.next_record_final_into(input, &mut fields)?;
    let ok_buf_fin = dec_buf.next_record_final_buf_into(input, &mut row_buf)?;
    assert_eq!(ok_borrow_fin, ok_buf_fin);
    assert_eq!(
      collect_owned(&fields),
      row_buf
        .iter()
        .map(|col| col.map(<[u8]>::to_vec))
        .collect::<Vec<_>>()
    );
  }

  Ok(())
}

#[test]
fn csv_arbitrary_chunk_splitting_and_text_row_buf_reuse() -> TestResult {
  let raw = b"1,\"hello\nworld\",\"q\"\"q\"\r\n2,plain,\n";
  let mut staged = Vec::new();
  let mut decoder = TextCopyDecoder::new(TextCopyOpt::csv());
  let mut row_buf = TextRowBuf::new();

  let mut warm_buf = TextRowBuf::new();
  let mut warm_dec = TextCopyDecoder::new(TextCopyOpt::csv());
  assert!(warm_dec.next_record_buf_into(raw, &mut warm_buf)?);
  assert_eq!(warm_buf.len(), 3);
  assert_eq!(warm_buf.field(0), Some(b"1".as_slice()));
  assert_eq!(warm_buf.field(1), Some(b"hello\nworld".as_slice()));
  assert_eq!(warm_buf.field(2), Some(b"q\"q".as_slice()));

  assert!(warm_dec.next_record_buf_into(raw, &mut warm_buf)?);
  assert_eq!(
    warm_buf.iter().collect::<Vec<_>>(),
    vec![Some(b"2".as_slice()), Some(b"plain".as_slice()), None]
  );

  // Byte-by-byte streaming into TextRowBuf.
  let mut collected = Vec::new();
  for &byte in raw {
    staged.push(byte);
    while decoder.next_record_buf_into(&staged, &mut row_buf)? {
      collected.push(
        row_buf
          .iter()
          .map(|col| col.map(<[u8]>::to_vec))
          .collect::<Vec<_>>(),
      );
    }
    let _ = decoder.drain_consumed(&mut staged);
  }
  assert!(staged.is_empty());
  assert_eq!(
    collected,
    vec![
      vec![
        Some(b"1".to_vec()),
        Some(b"hello\nworld".to_vec()),
        Some(b"q\"q".to_vec()),
      ],
      vec![Some(b"2".to_vec()), Some(b"plain".to_vec()), None],
    ]
  );

  Ok(())
}

#[test]
fn writer_roundtrip_text_and_csv() -> TestResult {
  let text_opt = TextCopyOpt::text();
  let mut text_out = Vec::new();
  let row1: [Option<&[u8]>; 3] = [Some(b"a\\b\tc\nd\re"), None, Some(b"\x08\x0b\x0c")];
  let row2: [Option<&[u8]>; 3] = [Some(br"\N"), Some(b""), Some(b"plain")];
  write_copy_row(&row1, &text_opt, &mut text_out);
  write_copy_row(&row2, &text_opt, &mut text_out);

  let mut single = Vec::new();
  write_text_field(Some(b"a\tb\\c"), &text_opt, &mut single);
  assert_eq!(single, br"a\tb\\c");

  let mut text_dec = TextCopyDecoder::new(text_opt);
  let mut fields = Vec::new();
  assert!(text_dec.next_record_into(&text_out, &mut fields)?);
  assert_eq!(
    fields.iter().map(|f| f.as_deref()).collect::<Vec<_>>(),
    row1
  );
  assert!(text_dec.next_record_into(&text_out, &mut fields)?);
  assert_eq!(
    fields.iter().map(|f| f.as_deref()).collect::<Vec<_>>(),
    row2
  );

  let csv_opt = TextCopyOpt {
    csv: true,
    delimiter: b',',
    null_bytes: b"NULL",
    quote: b'"',
    escape: b'"',
    header: false,
  };
  let mut csv_out = Vec::new();
  let csv_row: [Option<&[u8]>; 4] = [None, Some(b"NULL"), Some(b"x,y\"z\n1\r2"), Some(b"plain")];
  write_copy_row(&csv_row, &csv_opt, &mut csv_out);
  assert_eq!(csv_out, b"NULL,\"NULL\",\"x,y\"\"z\n1\r2\",plain\n");

  let mut single_csv = Vec::new();
  write_csv_field(Some(b""), &TextCopyOpt::csv(), &mut single_csv);
  assert_eq!(single_csv, b"\"\"");

  let mut csv_dec = TextCopyDecoder::new(csv_opt);
  assert!(csv_dec.next_record_into(&csv_out, &mut fields)?);
  assert_eq!(
    fields.iter().map(|f| f.as_deref()).collect::<Vec<_>>(),
    csv_row
  );

  Ok(())
}
