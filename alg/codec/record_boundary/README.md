[![crates.io](https://img.shields.io/crates/v/record_boundary.svg)](https://crates.io/crates/record_boundary) [![docs.rs](https://img.shields.io/docsrs/record_boundary)](https://docs.rs/record_boundary) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# Record boundaries across chunks

Locate complete records in an arbitrarily chunked byte stream. The scanner retains field-start, quoting, and escape state without buffering input or allocating memory. Suitable for reading delimited text chunk by chunk or streaming encoded records line by line.

- [Usage](#usage)

## Usage

```rust
use record_boundary::Scanner;

fn main() {
  let mut scan = Scanner::csv(b',', b'"', b'"');
  assert_eq!(scan.feed(b"1,\"two\n"), None);
  assert_eq!(scan.feed(b"lines\"\nnext"), Some(7));
  let mut row = scan.split(b"a,b\r\nc,d");
  assert_eq!(row.next(), Some(&b"a,b\r\n"[..]));
  assert_eq!(row.next(), Some(&b"c,d"[..]));
}
```

`Scanner::csv` takes the delimiter, quote, and escape characters in that order. Only a quote at the start of a field opens quoting. When the quote and escape characters are the same, two consecutive quotes represent a literal quote. This is handled correctly even if the two bytes fall in different chunks. `Scanner::text` skips one byte after the escape character.

`feed` accepts only the portion not yet scanned. The returned length is measured from the start of the current slice and includes the terminating newline. On reaching a boundary, the state resets automatically and the remaining slice can be fed in again. Returning `None` means the current chunk has been exhausted; the state is retained for the next chunk. Call `reset` to abandon the current record.

`split` borrows records directly from the complete buffer, preserving line endings and a final segment with no newline. It only determines boundaries. Whether an unterminated quote is accepted at end of input and how field errors are reported are left to the upper-level parser.

