# Demo word lists

`zh.txt`, `ja.txt`, and `th.txt` are tiny hand-written samples for manual
experiments and documentation. They are not embedded into the crate and are not
loaded at runtime. The `word<TAB>frequency` layout is legacy demo data: the
current user-dictionary API ignores everything after the tab.

## Runtime custom dictionary

mcut does not expose a frequency-weighted lexicon at runtime. Custom words are
loaded as a hard-boundary overlay through a prebuilt `.mdict` dictionary:

```rust
use mcut::{OwnedUserDict, UserDict};

let text = std::fs::read_to_string("data/zh.txt").expect("read word list");
let owned = OwnedUserDict::from_text(&text)?;
let dict = UserDict::from_slice(owned.as_slice())?;
```

Format rules for `OwnedUserDict::from_text`:

- one word per line; empty lines and `#` comments are skipped
- `word<TAB>anything` is accepted, but the tab suffix is ignored (no weights)
- words may not contain whitespace and are limited to 32 characters
- duplicates are removed and entries are sorted while building the FST

Because entries are hard boundaries, use this for domain terms such as
`量子纠缠计算`, `Rust语言`, or `C++`, not for a whole frequency lexicon.

See the "Usage and Tokenization Modes" section in [`../README.md`](../README.md)
and [`../examples/seg.rs`](../examples/seg.rs) (`-d WORD`) for the complete
builder example.

To change the built-in model vocabulary itself, retrain with
[mcut_train](https://atomgit.com/i18n-site/mcut_train) (`mine`, `em-segment`,
`train`) and load the resulting `.mcut` through `Model::from_slice` plus
`Cutter::builder().with_model(...)`.
