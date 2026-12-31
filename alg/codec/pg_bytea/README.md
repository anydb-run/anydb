[![crates.io](https://img.shields.io/crates/v/pg_bytea.svg)](https://crates.io/crates/pg_bytea) [![docs.rs](https://img.shields.io/docsrs/pg_bytea)](https://docs.rs/pg_bytea) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# Text encoding and decoding of binary fields

Read hexadecimal text and legacy escape text from PostgreSQL binary fields. Ordinary input borrows the original slice directly; escaped input reuses the caller's buffer. When sending binary protocol values, the raw bytes can be passed directly.

- [Usage](#usage)

## Usage

```rust
use pg_bytea::{decode, encode};

fn main() {
  let mut scratch = Vec::new();
  let text = encode(&[0, 92, 255]);
  assert_eq!(text, r"\x005cff");
  assert_eq!(decode(text.as_bytes(), &mut scratch).unwrap(), [0, 92, 255]);
  assert_eq!(decode(br"cat\000", &mut scratch).unwrap(), b"cat\0");
}
```

`write` appends lowercase hexadecimal text with a `\x` prefix to an existing buffer. `encode` returns a new string. When a prefix is not needed, use `write_hex` or `encode_hex`. Use `append_hex` to append unprefixed numbers to an existing string.

`decode` accepts a `\x` or `\X` prefix. With the prefix, each byte consists of two hexadecimal digits; spaces, tabs, carriage returns and line feeds may appear before a high digit, while the low digit must follow immediately. Without a prefix, a double backslash represents one backslash, and three-digit octal escapes can only be between `\000` and `\377`. On error, the decoder clears the scratch buffer and preserves its capacity.

Use `decode_owned` when you need to own the result independently. Use `decode_hex` when handling unprefixed hexadecimal digits separately. Arrays and import files may have already processed outer escaping, so callers should first determine the encoding layer of the field.

When outputting unprefixed hexadecimal text to a file or terminal, `write_hex_to` encodes it in batches on the stack, writing at most 512 bytes at a time and returning immediately on a write error. When parsing escapes that allow only one or two hexadecimal digits, use `hex_digit` to read a single character, in either case.

