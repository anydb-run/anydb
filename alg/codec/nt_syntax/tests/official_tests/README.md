# Official NestedText test suite (vendored)

`tests.json` in this directory is a verbatim copy of the official NestedText test
suite, used by `nt_syntax` and `serde_nt` to verify a complete implementation of
the language.

|                   |                                                                                     |
| ----------------- | ----------------------------------------------------------------------------------- |
| Upstream          | <https://github.com/KenKundert/nestedtext_tests>                                    |
| File              | `tests.json` (generated from `tests.nt` by `./convert`)                             |
| Ref               | `master`                                                                            |
| sha256            | `ab27d0c34d54b46733e2ec7876d4ee9e94ca4bfc29014c53c0b205c9b802955b`                  |
| Cases             | 148 load tests: 68 invalid documents, 80 valid documents (5 of them load to `null`) |
| Reference harness | `tests/test_official.py` in <https://github.com/KenKundert/nestedtext>              |

Each case holds `load_in` (base64 bytes of the document), `load_err` (expected
error, or `{}` when the document is valid) and `load_out` (expected value, `null`
for empty documents). Every document is fed to the loader as raw bytes and
decoded as UTF-8 by the reference implementation, so a suite case may also fail
inside the decoder itself; those cases carry `encoding` and are handled by the
caller of this crate (the API takes `&str`).

Do not edit `tests.json` by hand: it is regenerated upstream from `tests.nt`.
To update the snapshot:

```bash
curl -sSLo nt_syntax/tests/official_tests/tests.json \
  https://raw.githubusercontent.com/KenKundert/nestedtext_tests/master/tests.json
shasum -a 256 nt_syntax/tests/official_tests/tests.json   # update the hash above
```

The tests read this file through `CARGO_MANIFEST_DIR` (no network access, no
`/tmp` dependency). Set `NT_OFFICIAL_TESTS` to point at another copy, for example
a newer upstream snapshot, to check a different revision of the suite.
