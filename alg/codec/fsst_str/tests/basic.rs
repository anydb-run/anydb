use fsst_str::{Compressor, Decompressor, Error};

fn make_url_li(count: usize) -> Vec<String> {
  let tenant_li = ["acme", "globex", "initech", "umbrella", "soylent"];
  let resource_li = ["users", "orders", "invoices", "sessions", "audit_logs"];
  let action_li = ["profile", "settings", "items", "summary", "export"];
  (0..count)
    .map(|i| {
      let tenant = tenant_li[i % tenant_li.len()];
      let resource = resource_li[(i / 5) % resource_li.len()];
      let action = action_li[(i / 25) % action_li.len()];
      format!(
        "https://api.example.com/v2/tenants/{tenant}/{resource}/{id:06}/{action}?region=us-east-1",
        id = i * 17 + 1000
      )
    })
    .collect()
}

fn make_sql_key_li(count: usize) -> Vec<String> {
  let region_li = ["us-east-1", "us-west-2", "eu-west-1", "ap-northeast-1"];
  let table_li = [
    "user_events",
    "billing_ledger",
    "session_tokens",
    "api_quota",
  ];
  (0..count)
    .map(|i| {
      let region = region_li[i % region_li.len()];
      let table = table_li[(i / 4) % table_li.len()];
      format!(
        "tenant:org_{org:03}:region:{region}:schema:public:table:{table}:pk:{pk:08}",
        org = i % 32,
        pk = i * 31 + 7
      )
    })
    .collect()
}

fn make_path_li(count: usize) -> Vec<String> {
  let pkg_li = ["storage", "planner", "executor", "catalog", "transport"];
  let ext_li = ["rs", "toml", "md"];
  (0..count)
    .map(|i| {
      let pkg = pkg_li[i % pkg_li.len()];
      let ext = ext_li[(i / 5) % ext_li.len()];
      format!(
        "/srv/cluster/node_{:02}/workspace/crates/{pkg}/src/module_{:03}.{ext}",
        i % 8,
        i
      )
    })
    .collect()
}

#[test]
fn empty_sample_and_empty_string() {
  let empty: &[&[u8]] = &[];
  let comp = Compressor::train(empty);
  assert_eq!(comp.symbol_count(), 0);

  let dec = comp.decompressor();
  let mut enc = vec![1, 2, 3];
  let mut out = vec![9, 9, 9];

  comp.compress(b"", &mut enc);
  assert!(enc.is_empty());
  dec.decompress(&enc, &mut out).expect("empty decode");
  assert!(out.is_empty());

  comp.compress(b"hello\xffworld", &mut enc);
  assert_eq!(enc.len(), 22);
  dec.decompress(&enc, &mut out).expect("escaped decode");
  assert_eq!(out, b"hello\xffworld");

  #[cfg(feature = "test-support")]
  {
    let mut scalar = Vec::new();
    dec
      .decompress_scalar(&enc, &mut scalar)
      .expect("scalar decode");
    assert_eq!(scalar, out);
  }

  let raw = dec.to_bytes();
  let loaded = Decompressor::from_bytes(&raw).expect("empty table round-trip");
  assert_eq!(loaded.symbol_count(), 0);
  loaded
    .decompress(&enc, &mut out)
    .expect("loaded empty table decode");
  assert_eq!(out, b"hello\xffworld");
}

#[test]
fn raw_binary_with_heavy_escape() {
  let mut sample_li: Vec<Vec<u8>> = Vec::new();
  sample_li.push(vec![0xFF; 128]);
  for seed in 0u8..32 {
    let buf: Vec<u8> = (0..96)
      .map(|i| {
        if i % 3 == 0 {
          0xFF
        } else {
          seed.wrapping_mul(13).wrapping_add(i as u8)
        }
      })
      .collect();
    sample_li.push(buf);
  }

  let comp = Compressor::train(&sample_li);
  let dec = comp.decompressor();

  let all_ff = vec![0xFF; 200];
  let enc_ff = comp.compress_vec(&all_ff);
  assert_eq!(dec.decompress_vec(&enc_ff).expect("all 0xFF"), all_ff);

  #[cfg(feature = "test-support")]
  {
    let mut scalar = Vec::new();
    dec
      .decompress_scalar(&enc_ff, &mut scalar)
      .expect("scalar all 0xFF");
    assert_eq!(scalar, all_ff);
  }

  for len in 0..=140 {
    let data: Vec<u8> = (0..len)
      .map(|i| match i % 5 {
        0 | 1 => 0xFF,
        _ => (i as u8).wrapping_mul(37).wrapping_add(len as u8),
      })
      .collect();
    let enc = comp.compress_vec(&data);
    let simd_out = dec.decompress_vec(&enc).expect("simd binary");
    assert_eq!(simd_out, data);
    #[cfg(feature = "test-support")]
    {
      let mut scalar = Vec::new();
      dec
        .decompress_scalar(&enc, &mut scalar)
        .expect("scalar binary");
      assert_eq!(scalar, data);
    }
  }
}

#[test]
fn urls_sql_keys_and_paths_round_trip_and_ratio() {
  for (label, item_li) in [
    ("url", make_url_li(256)),
    ("sql_key", make_sql_key_li(256)),
    ("path", make_path_li(256)),
  ] {
    let comp = Compressor::train(&item_li);
    assert!(comp.symbol_count() > 0 && comp.symbol_count() <= 255);

    let table_raw = comp.decompressor().to_bytes();
    let dec = Decompressor::from_bytes(&table_raw).expect("table parse");
    assert_eq!(dec.to_bytes(), table_raw);

    let mut raw_total = 0usize;
    let mut enc_total = 0usize;
    let mut enc = Vec::new();
    let mut dec_simd = Vec::new();
    #[cfg(feature = "test-support")]
    let mut dec_scalar = Vec::new();

    for item in item_li.iter().rev() {
      comp.compress(item.as_bytes(), &mut enc);
      dec.decompress(&enc, &mut dec_simd).expect("simd");
      assert_eq!(dec_simd, item.as_bytes(), "{label} simd mismatch");
      #[cfg(feature = "test-support")]
      {
        dec
          .decompress_scalar(&enc, &mut dec_scalar)
          .expect("scalar");
        assert_eq!(dec_scalar, item.as_bytes(), "{label} scalar mismatch");
      }
      raw_total += item.len();
      enc_total += enc.len();
    }

    let ratio = enc_total as f64 / raw_total as f64;
    assert!(
      ratio < 0.6,
      "{label} ratio {ratio:.3} should be < 0.6 (raw={raw_total}, enc={enc_total})"
    );
  }
}

#[test]
fn corrupted_table_and_stream_return_error() {
  let sample_li = make_url_li(16);
  let comp = Compressor::train(&sample_li);
  let valid_table = comp.decompressor().to_bytes();

  // Truncated header / payload / length metadata.
  assert_eq!(Decompressor::from_bytes(&[]).unwrap_err(), Error::Truncated);
  assert_eq!(
    Decompressor::from_bytes(b"FSS").unwrap_err(),
    Error::Truncated
  );
  assert_eq!(
    Decompressor::from_bytes(&valid_table[..valid_table.len() - 1]).unwrap_err(),
    Error::Truncated
  );

  // Bad magic, bad version, trailing garbage.
  let mut bad_magic = valid_table.clone();
  bad_magic[0] = b'X';
  assert_eq!(
    Decompressor::from_bytes(&bad_magic).unwrap_err(),
    Error::InvalidFormat
  );

  let mut bad_ver = valid_table.clone();
  bad_ver[4] = 99;
  assert_eq!(
    Decompressor::from_bytes(&bad_ver).unwrap_err(),
    Error::InvalidFormat
  );

  let mut trailing = valid_table.clone();
  trailing.push(0);
  assert_eq!(
    Decompressor::from_bytes(&trailing).unwrap_err(),
    Error::InvalidFormat
  );

  // Invalid symbol length (0 and 9).
  let bad_len_zero = [b'F', b'S', b'S', b'T', 1, 1, 0];
  assert_eq!(
    Decompressor::from_bytes(&bad_len_zero).unwrap_err(),
    Error::InvalidTable
  );

  let bad_len_nine = [b'F', b'S', b'S', b'T', 1, 1, 9, 1, 2, 3, 4, 5, 6, 7, 8, 9];
  assert_eq!(
    Decompressor::from_bytes(&bad_len_nine).unwrap_err(),
    Error::InvalidTable
  );

  // Truncated escape at tail and on every SIMD boundary (15, 16, 31, 32, 47, 48).
  let small_table = [b'F', b'S', b'S', b'T', 1, 2, 1, 1, b'a', b'b'];
  let dec = Decompressor::from_bytes(&small_table).expect("small table");
  for len in [1usize, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64] {
    let mut stream = vec![0u8; len];
    stream[len - 1] = 0xFF;
    assert_eq!(dec.decompress_vec(&stream).unwrap_err(), Error::Truncated);
    #[cfg(feature = "test-support")]
    {
      let mut scalar = Vec::new();
      assert_eq!(
        dec.decompress_scalar(&stream, &mut scalar).unwrap_err(),
        Error::Truncated
      );
    }
  }

  // Out-of-range symbol code inside SIMD 32-byte chunk, 16-byte chunk, and tail.
  for (len, bad_pos) in [(4, 2), (16, 10), (32, 0), (32, 31), (48, 40)] {
    let mut stream = vec![0u8; len];
    stream[bad_pos] = 2; // table only has codes 0..2
    assert_eq!(
      dec.decompress_vec(&stream).unwrap_err(),
      Error::InvalidSymbolCode
    );
    #[cfg(feature = "test-support")]
    {
      let mut scalar = Vec::new();
      assert_eq!(
        dec.decompress_scalar(&stream, &mut scalar).unwrap_err(),
        Error::InvalidSymbolCode
      );
    }
  }
}

/// Reconstructs the plaintext of a stream encoded with the two-symbol test table.
fn decode_small_table(stream: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < stream.len() {
    match stream[idx] {
      0xFF => {
        out.push(stream[idx + 1]);
        idx += 2;
      }
      0 => {
        out.extend_from_slice(b"ab");
        idx += 1;
      }
      _ => {
        out.extend_from_slice(b"cde");
        idx += 1;
      }
    }
  }
  out
}

#[test]
fn simd_cross_chunk_escape_boundary_parity() {
  let small_table = [
    b'F', b'S', b'S', b'T', 1, 2, 2, 3, b'a', b'b', b'c', b'd', b'e',
  ];
  let dec = Decompressor::from_bytes(&small_table).expect("small table");

  for total_len in 0..=80 {
    for esc_pos in [0usize, 15, 16, 30, 31, 32, 47, 48, 63] {
      if esc_pos + 1 >= total_len {
        continue;
      }
      let mut stream: Vec<u8> = (0..total_len).map(|i| (i & 1) as u8).collect();
      stream[esc_pos] = 0xFF;
      stream[esc_pos + 1] = 0xAB;

      let simd_out = dec.decompress_vec(&stream).expect("simd escape");
      let expected = decode_small_table(&stream);
      assert_eq!(simd_out, expected, "len={total_len} esc_pos={esc_pos}");
      #[cfg(feature = "test-support")]
      {
        let mut scalar_out = Vec::new();
        dec
          .decompress_scalar(&stream, &mut scalar_out)
          .expect("scalar escape");
        assert_eq!(scalar_out, expected, "len={total_len} esc_pos={esc_pos}");
      }
    }
  }
}

#[test]
fn output_buffer_is_cleared_before_writing() {
  let sample_li = make_sql_key_li(32);
  let comp = Compressor::train(&sample_li);
  let dec = comp.decompressor();

  let mut enc = vec![0xAA; 50];
  let mut out = vec![0xBB; 50];
  let target = sample_li[5].as_bytes();

  comp.compress(target, &mut enc);
  dec.decompress(&enc, &mut out).expect("decode");
  assert_eq!(out, target);
}

#[test]
fn large_sample_uses_stride_budget_and_round_trips() {
  let big_li = make_url_li(1500);
  let total_len: usize = big_li.iter().map(String::len).sum();
  assert!(total_len > 64 * 1024);

  let comp = Compressor::train(&big_li);
  let dec = comp.decompressor();
  for item in big_li.iter().step_by(37) {
    let enc = comp.compress_vec(item.as_bytes());
    let out = dec.decompress_vec(&enc).expect("large round-trip");
    assert_eq!(out, item.as_bytes());
  }
}

#[test]
fn dictionary_iterator_matches_encoded_symbol_expansion() {
  let item_li = make_url_li(64);
  let comp = Compressor::train(&item_li);
  let dec = comp.decompressor();

  let comp_syms: Vec<_> = comp.symbols().collect();
  let dec_syms: Vec<_> = dec.symbols().collect();
  assert_eq!(comp_syms, dec_syms);
  assert_eq!(dec_syms.len(), dec.symbol_count());
  assert!(dec.symbol(0xFF).is_none());
  assert!(dec.symbol(dec.symbol_count() as u8).is_none());
  for (idx, sym) in dec_syms.iter().enumerate() {
    assert_eq!(sym.code() as usize, idx);
    assert!(!sym.is_empty() && sym.len() <= 8);
    assert_eq!(dec.symbol(sym.code()), Some(*sym));
  }

  // Reconstruct compressed stream purely from dictionary symbol table + 0xFF escape.
  let target = item_li[17].as_bytes();
  let enc = comp.compress_vec(target);
  let mut expanded = Vec::new();
  let mut pos = 0;
  while pos < enc.len() {
    let code = enc[pos];
    pos += 1;
    if code == 0xFF {
      expanded.push(enc[pos]);
      pos += 1;
    } else {
      expanded.extend_from_slice(dec_syms[code as usize].as_bytes());
    }
  }
  assert_eq!(expanded, target);
}

#[test]
fn multibyte_utf8_and_switched_dictionaries_round_trip() {
  let utf8_li: Vec<String> = (0..64)
    .map(|i| format!("租户-{:03}/区域=亚太/订单🔑/{i:04}/状态=已完成", i % 8))
    .collect();
  let url_li = make_url_li(64);

  let comp_utf8 = Compressor::train(&utf8_li);
  let comp_url = Compressor::train(&url_li);
  let dec_utf8 = comp_utf8.decompressor();
  let dec_url = comp_url.decompressor();

  assert_ne!(
    dec_utf8.symbols().collect::<Vec<_>>(),
    dec_url.symbols().collect::<Vec<_>>()
  );

  // Switch between two distinct dictionaries and verify UTF-8 multi-byte symbols round-trip cleanly.
  let mut enc_utf8 = Vec::new();
  let mut enc_url = Vec::new();
  let mut out = Vec::new();
  for idx in 0..16 {
    comp_utf8.compress(utf8_li[idx].as_bytes(), &mut enc_utf8);
    comp_url.compress(url_li[idx].as_bytes(), &mut enc_url);

    dec_utf8.decompress(&enc_utf8, &mut out).expect("utf8");
    assert_eq!(out, utf8_li[idx].as_bytes());
    assert_eq!(str::from_utf8(&out).unwrap(), utf8_li[idx]);

    dec_url.decompress(&enc_url, &mut out).expect("url");
    assert_eq!(out, url_li[idx].as_bytes());

    // Decoding UTF-8 compressed payload under the unrelated URL dictionary must not yield the UTF-8 plaintext.
    if let Ok(wrong) = dec_url.decompress_vec(&enc_utf8) {
      assert_ne!(wrong, utf8_li[idx].as_bytes());
    }
  }
}
